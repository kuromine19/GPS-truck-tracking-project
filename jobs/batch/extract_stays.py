"""Bước nền cho Bài toán 2 & 3: Trích xuất các đoạn xe dừng (silver/stays) từ silver/points.

Thuật toán Gaps-and-Islands thuần Spark SQL Window:
  - Điểm được coi là dừng khi speed < stop_speed (mặc định 3 km/h).
  - Bắt đầu đoạn dừng mới nếu: vừa chuyển từ chạy sang dừng, hoặc nhảy vị trí > stop_radius_m (150m),
    hoặc mất tín hiệu > max_gap_hours (12h).
  - Gom nhóm theo (vehicle_key, seg_id), lấy tâm median (lat, lon), lọc duration >= min_stay_min (15 phút).

Chạy thử:
    spark-submit /opt/jobs/batch/extract_stays.py --date 2022-07-05
    spark-submit /opt/jobs/batch/extract_stays.py --input s3a://gps/silver/stream_points --date 2022-07-05
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from batch_utils import add_date_args, filter_by_date, resolve_date_range  # noqa: E402
from common.gps_parse import haversine_km  # noqa: E402


def parse_args():
    ap = argparse.ArgumentParser(description="Trích xuất các đoạn dừng (silver/stays) từ silver/points")
    ap.add_argument("--input", default="s3a://gps/silver/points",
                    help="Đường dẫn bảng Silver points")
    ap.add_argument("--output", default="s3a://gps/silver/stays",
                    help="Đường dẫn bảng Silver stays đầu ra")
    ap.add_argument("--format", default="delta", choices=["delta", "parquet"])
    ap.add_argument("--stop-speed", type=float, default=3.0,
                    help="Ngưỡng tốc độ (km/h) coi là đứng yên (khớp streaming = 3.0)")
    ap.add_argument("--stop-radius-m", type=float, default=150.0,
                    help="Nếu khoảng cách giữa 2 điểm dừng liên tiếp > ngưỡng này (m) thì tách thành 2 lần dừng")
    ap.add_argument("--min-stay-min", type=float, default=15.0,
                    help="Thời lượng dừng tối thiểu (phút) để ghi nhận là điểm dừng")
    ap.add_argument("--max-gap-hours", type=float, default=12.0,
                    help="Khoảng trống thời gian tối đa (giờ) trong cùng 1 lần dừng")
    ap.add_argument("--min-points", type=int, default=2,
                    help="Số điểm GPS tối thiểu tạo thành một lần dừng")
    add_date_args(ap)
    return ap.parse_args()


def main():
    args = parse_args()
    d_from, d_to = resolve_date_range(args)

    spark = SparkSession.builder.appName("batch-extract-stays").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    pts = spark.read.format(args.format).load(args.input)
    pts = filter_by_date(pts, d_from, d_to, "date")
    pts = pts.where(
        F.col("vehicle_key").isNotNull()
        & F.col("gps_time").isNotNull()
        & F.col("lat").isNotNull()
        & F.col("lon").isNotNull()
    )

    # 1. Đánh dấu điểm đứng yên và tìm ranh giới đoạn dừng theo từng xe
    w = Window.partitionBy("vehicle_key").orderBy("gps_time")
    marked = (
        pts.withColumn("is_stopped", F.col("speed") < F.lit(args.stop_speed))
           .withColumn("prev_stopped", F.lag("is_stopped").over(w))
           .withColumn("prev_lat", F.lag("lat").over(w))
           .withColumn("prev_lon", F.lag("lon").over(w))
           .withColumn("prev_time", F.lag("gps_time").over(w))
           .withColumn(
               "dist_m",
               F.when(
                   F.col("prev_lat").isNotNull(),
                   haversine_km(F.col("lat"), F.col("lon"), F.col("prev_lat"), F.col("prev_lon")) * 1000.0,
               ).otherwise(F.lit(0.0)),
           )
           .withColumn(
               "dt_s",
               F.when(
                   F.col("prev_time").isNotNull(),
                   F.col("gps_time").cast("long") - F.col("prev_time").cast("long"),
               ).otherwise(F.lit(0)),
           )
    )

    # Ranh giới đoạn dừng mới (Gaps-and-Islands)
    new_stay_cond = (
        F.col("prev_stopped").isNull()
        | (~F.col("prev_stopped"))
        | (F.col("dist_m") > F.lit(args.stop_radius_m))
        | (F.col("dt_s") > F.lit(args.max_gap_hours * 3600.0))
    )

    stopped = (
        marked.where(F.col("is_stopped"))
              .withColumn("_new_seg", F.when(new_stay_cond, F.lit(1)).otherwise(F.lit(0)))
              .withColumn("seg_id", F.sum("_new_seg").over(w))
    )

    # 2. Gom nhóm thành từng stay point, dùng median (lat, lon) để chống GPS drift
    min_stay_s = args.min_stay_min * 60.0
    stays = (
        stopped.groupBy("vehicle_key", "seg_id")
               .agg(
                   F.min("gps_time").alias("start_time"),
                   F.max("gps_time").alias("end_time"),
                   F.count("*").alias("n_points"),
                   F.expr("percentile_approx(lat, 0.5)").alias("lat"),
                   F.expr("percentile_approx(lon, 0.5)").alias("lon"),
                   F.first("address", ignorenulls=True).alias("address"),
               )
               .withColumn("duration_s", (F.col("end_time").cast("long") - F.col("start_time").cast("long")).cast("double"))
               .where((F.col("duration_s") >= F.lit(min_stay_s)) & (F.col("n_points") >= F.lit(args.min_points)))
               .withColumn("date", F.to_date("start_time"))
               .withColumn("stay_id", F.xxhash64("vehicle_key", "start_time"))
               .withColumn("geohash7", F.expr("ST_GeoHash(ST_Point(lon, lat), 7)"))
               .select(
                   "vehicle_key", "stay_id", "date", "start_time", "end_time",
                   "duration_s", F.round("lat", 6).alias("lat"), F.round("lon", 6).alias("lon"),
                   "n_points", "geohash7", "address",
               )
    )
    if d_from and d_to:
        stays = stays.where(F.col("date").between(F.lit(d_from), F.lit(d_to)))

    stays = stays.cache()
    n_stays = stays.count()

    # 3. Ghi Silver stays (ghi đè động theo ngày)
    (stays.repartition("date")
          .sortWithinPartitions("vehicle_key", "start_time")
          .write.format(args.format)
          .mode("overwrite")
          .option("partitionOverwriteMode", "dynamic")
          .partitionBy("date")
          .save(args.output))

    stats = stays.agg(
        F.countDistinct("vehicle_key").alias("n_veh"),
        F.round(F.avg("duration_s") / 60.0, 1).alias("avg_min"),
        F.round(F.expr("percentile_approx(duration_s, 0.5)") / 60.0, 1).alias("med_min"),
    ).first()

    print("=" * 64)
    print("SILVER STAYS – TRÍCH XUẤT ĐIỂM DỪNG" + (f" ({d_from} -> {d_to})" if d_from else ""))
    print(f"  Nguồn                   : {args.input}")
    print(f"  Ngưỡng dừng             : speed < {args.stop_speed} km/h, >= {args.min_stay_min} phút")
    print(f"  Tổng số lượt dừng       : {n_stays:,}")
    print(f"  Số xe có điểm dừng      : {stats.n_veh or 0:,}")
    print(f"  Thời lượng dừng TB/TV   : {stats.avg_min} / {stats.med_min} phút")
    print(f"  Ghi tại                 : {args.output}")
    print("=" * 64)

    stays.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
