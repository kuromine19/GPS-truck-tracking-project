"""Bài toán 1 (Batch): Heatmap khu vực / khung giờ bằng Spatial Binning (Geohash).

Mã hoá toạ độ (lat, lon) thành ô lưới Geohash bằng Apache Sedona (ST_GeoHash),
gom nhóm theo (date, geohash, hour_of_day) để tính mật độ xe, tốc độ trung bình
và tỉ lệ di chuyển chậm (tắc nghẽn).

Chạy thử:
    spark-submit /opt/jobs/batch/heatmap_geohash.py --date 2022-07-05
    spark-submit /opt/jobs/batch/heatmap_geohash.py --input s3a://gps/silver/stream_points --date 2022-07-05
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from batch_utils import add_date_args, es_bulk, filter_by_date, resolve_date_range  # noqa: E402


def parse_args():
    ap = argparse.ArgumentParser(description="Batch Heatmap khu vực / khung giờ bằng Geohash")
    ap.add_argument("--input", default="s3a://gps/silver/points",
                    help="Đường dẫn bảng Silver points (mặc định s3a://gps/silver/points)")
    ap.add_argument("--output", default="s3a://gps/gold/area_hourly_geohash",
                    help="Đường dẫn bảng Gold đầu ra")
    ap.add_argument("--format", default="delta", choices=["delta", "parquet"])
    ap.add_argument("--precision", type=int, default=6,
                    help="Độ dài mã Geohash: 5 (~4.9km), 6 (~1.2x0.6km, mặc định), 7 (~153m)")
    ap.add_argument("--stop-speed", type=float, default=3.0,
                    help="Ngưỡng vận tốc (km/h) phân biệt xe đứng yên và đang chạy")
    ap.add_argument("--slow-speed", type=float, default=15.0,
                    help="Ngưỡng vận tốc (km/h) tính điểm di chuyển chậm / ùn tắc")
    ap.add_argument("--min-points", type=int, default=1,
                    help="Số điểm tối thiểu trong một ô x giờ để giữ lại")
    ap.add_argument("--es-url", default="",
                    help="URL Elasticsearch nếu muốn đẩy thêm lên Kibana (vd http://elasticsearch:9200)")
    ap.add_argument("--es-index", default="gps-batch-heatmap")
    ap.add_argument("--es-max-docs", type=int, default=100000,
                    help="Giới hạn số bản ghi đẩy ES trong 1 lần chạy để tránh quá tải driver")
    add_date_args(ap)
    return ap.parse_args()


def time_slot_expr(hour_col):
    return (
        F.when(hour_col.between(0, 5), F.lit("00-05_Dem"))
         .when(hour_col.between(6, 8), F.lit("06-08_CaoDiemSang"))
         .when(hour_col.between(9, 11), F.lit("09-11_Sang"))
         .when(hour_col.between(12, 13), F.lit("12-13_Trua"))
         .when(hour_col.between(14, 16), F.lit("14-16_Chieu"))
         .when(hour_col.between(17, 19), F.lit("17-19_CaoDiemChieu"))
         .otherwise(F.lit("20-23_Toi"))
    )


def main():
    args = parse_args()
    if not (1 <= args.precision <= 9):
        raise SystemExit("--precision phải nằm trong [1, 9]")
    d_from, d_to = resolve_date_range(args)

    spark = SparkSession.builder.appName("batch-heatmap-geohash").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    pts = spark.read.format(args.format).load(args.input)
    pts = filter_by_date(pts, d_from, d_to, "date")
    pts = pts.where(F.col("lat").isNotNull() & F.col("lon").isNotNull() & F.col("gps_time").isNotNull())

    # 1. Spatial binning bằng Apache Sedona ST_GeoHash (chạy native JVM, không cần Python UDF)
    # Lưu ý Sedona dùng thứ tự (lon, lat) = (X, Y)
    binned = (
        pts.withColumn("geohash", F.expr(f"ST_GeoHash(ST_Point(lon, lat), {args.precision})"))
           .withColumn("hour_of_day", F.hour("gps_time"))
           .withColumn("is_moving", F.col("speed") >= F.lit(args.stop_speed))
           .withColumn("is_slow_moving",
                       (F.col("speed") >= F.lit(args.stop_speed)) & (F.col("speed") < F.lit(args.slow_speed)))
           .where(F.col("geohash").isNotNull())
    )

    # 2. Group theo (date, geohash, hour_of_day) -> tính mật độ & tốc độ
    agg = (
        binned.groupBy("date", "geohash", "hour_of_day")
              .agg(
                  F.count("*").alias("n_points"),
                  F.countDistinct("vehicle_key").alias("n_vehicles"),
                  F.countDistinct(F.when(F.col("is_moving"), F.col("vehicle_key"))).alias("n_moving_vehicles"),
                  F.sum(F.col("is_moving").cast("int")).alias("n_moving_points"),
                  F.sum(F.col("is_slow_moving").cast("int")).alias("n_slow_points"),
                  F.round(F.avg("speed"), 2).alias("avg_speed"),
                  F.round(F.avg(F.when(F.col("is_moving"), F.col("speed"))), 2).alias("avg_moving_speed"),
                  F.round(F.expr("percentile_approx(speed, 0.5)"), 2).alias("p50_speed"),
                  F.round(F.expr("percentile_approx(speed, 0.9)"), 2).alias("p90_speed"),
                  F.first("address", ignorenulls=True).alias("sample_address"),
              )
              .where(F.col("n_points") >= F.lit(args.min_points))
              .withColumn("time_slot", time_slot_expr(F.col("hour_of_day")))
              .withColumn(
                  "congestion_ratio",
                  F.when(F.col("n_moving_points") > 0,
                         F.round(F.col("n_slow_points") / F.col("n_moving_points"), 4))
                   .otherwise(F.lit(0.0)),
              )
              # Giải mã tâm ô Geohash để phục vụ vẽ bản đồ Heatmap
              .withColumn("_center", F.expr("ST_PointFromGeoHash(geohash)"))
              .withColumn("lat", F.round(F.expr("ST_Y(_center)"), 6))
              .withColumn("lon", F.round(F.expr("ST_X(_center)"), 6))
              .withColumn("precision", F.lit(args.precision))
              .drop("_center")
              .select(
                  "date", "geohash", "precision", "lat", "lon", "hour_of_day", "time_slot",
                  "n_points", "n_vehicles", "n_moving_vehicles", "n_moving_points",
                  "avg_speed", "avg_moving_speed", "p50_speed", "p90_speed",
                  "congestion_ratio", "sample_address",
              )
    )

    agg = agg.cache()
    n_rows = agg.count()

    # 3. Ghi Gold Delta (ghi đè động theo partition date -> chạy lại không trùng)
    (agg.repartition("date")
        .sortWithinPartitions("geohash", "hour_of_day")
        .write.format(args.format)
        .mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("date")
        .save(args.output))

    # 4. Đẩy lên Elasticsearch (tuỳ chọn)
    es_sent = 0
    if args.es_url:
        es_df = (
            agg.orderBy(F.col("n_vehicles").desc(), F.col("n_points").desc())
               .limit(args.es_max_docs)
               .select(
                   F.concat_ws("_", F.col("date").cast("string"), "geohash", F.col("hour_of_day").cast("string")).alias("doc_id"),
                   F.col("date").cast("string").alias("date"),
                   F.expr("unix_timestamp(timestamp(concat(date, ' ', lpad(hour_of_day, 2, '0'), ':00:00'))) * 1000").alias("slot_time"),
                   "geohash", "precision", "hour_of_day", "time_slot",
                   F.struct("lat", "lon").alias("location"),
                   "n_points", "n_vehicles", "n_moving_vehicles", "n_moving_points",
                   "avg_speed", "avg_moving_speed", "p50_speed", "p90_speed",
                   "congestion_ratio", "sample_address",
               )
        )
        docs = [r.asDict(recursive=True) for r in es_df.collect()]
        es_sent = es_bulk(args.es_url, args.es_index, docs, "doc_id")

    # 5. In tóm tắt
    stats = agg.agg(
        F.countDistinct("geohash").alias("n_cells"),
        F.max("n_vehicles").alias("max_veh"),
        F.round(F.avg("avg_moving_speed"), 2).alias("mean_move_spd"),
    ).first()

    print("=" * 64)
    print("BÀI TOÁN 1 – HEATMAP GEOHASH" + (f" ({d_from} -> {d_to})" if d_from else ""))
    print(f"  Nguồn dữ liệu           : {args.input}")
    print(f"  Độ phân giải Geohash    : precision={args.precision}")
    print(f"  Số ô Geohash duy nhất   : {stats.n_cells:,}")
    print(f"  Tổng dòng (ô × giờ)     : {n_rows:,}")
    print(f"  Mật độ cao nhất / ô×giờ : {stats.max_veh or 0:,} xe")
    print(f"  Tốc độ TB lúc chạy      : {stats.mean_move_spd} km/h")
    print(f"  Ghi Gold tại            : {args.output}")
    if args.es_url:
        print(f"  Đẩy Elasticsearch       : {es_sent:,} docs -> {args.es_index}")
    print("=" * 64)
    print("Top 10 điểm nóng mật độ xe cao nhất:")
    (agg.orderBy(F.col("n_vehicles").desc(), F.col("n_points").desc())
        .select("date", "geohash", "hour_of_day", "n_vehicles", "n_points",
                "avg_speed", "avg_moving_speed", "congestion_ratio", "sample_address")
        .show(10, truncate=45))

    agg.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
