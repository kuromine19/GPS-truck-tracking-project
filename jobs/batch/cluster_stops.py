"""Bài toán 2 (Batch): Phân cụm điểm dừng phổ biến (DBSCAN Haversine ưu tiên / tuỳ chọn Spark MLlib K-Means).

Đầu vào: s3a://gps/silver/stays (từ extract_stays.py).
Đầu ra:
  1. s3a://gps/gold/stop_clusters      : danh sách các cụm điểm dừng phổ biến (đã loại nhiễu).
  2. s3a://gps/silver/stays_clustered  : bảng stays đã gắn cluster_id (-1 = nhiễu), đầu vào cho PageRank.

Lý do ưu tiên DBSCAN (scikit-learn, metric='haversine', algorithm='ball_tree'):
  - Tính khoảng cách trực tiếp trên mặt cầu Trái Đất (mét thực tế), không méo như Euclid trên (lat, lon).
  - Không cần chọn trước số cụm K (phù hợp mạng lưới kho bãi trải dài cả nước).
  - Tự động loại bỏ điểm dừng đơn lẻ / nhiễu (label = -1).
  - Khi dữ liệu lớn (> pre_agg_threshold), gom nhẹ theo ô Geohash8 (~38m) kèm sample_weight để tránh OOM
    mà vẫn giữ nguyên kết quả định nghĩa core-point của DBSCAN.

Chạy thử:
    spark-submit /opt/jobs/batch/cluster_stops.py --date 2022-07-05
    spark-submit /opt/jobs/batch/cluster_stops.py --method dbscan --eps-m 300 --min-samples 5
    spark-submit /opt/jobs/batch/cluster_stops.py --method kmeans --k 50
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import numpy as np  # noqa: E402
from pyspark.sql import SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from batch_utils import add_date_args, es_bulk, filter_by_date, resolve_date_range  # noqa: E402
from common.gps_parse import haversine_km  # noqa: E402

EARTH_RADIUS_M = 6_371_000.0


def parse_args():
    ap = argparse.ArgumentParser(description="Phân cụm điểm dừng phổ biến bằng DBSCAN Haversine hoặc K-Means")
    ap.add_argument("--input", default="s3a://gps/silver/stays",
                    help="Đường dẫn bảng Silver stays")
    ap.add_argument("--clusters-output", default="s3a://gps/gold/stop_clusters",
                    help="Đường dẫn bảng Gold stop_clusters")
    ap.add_argument("--stays-output", default="s3a://gps/silver/stays_clustered",
                    help="Đường dẫn bảng stays đã gắn cluster_id (dùng cho PageRank)")
    ap.add_argument("--format", default="delta", choices=["delta", "parquet"])
    ap.add_argument("--method", default="dbscan", choices=["dbscan", "kmeans"],
                    help="Thuật toán phân cụm: dbscan (ưu tiên) hoặc kmeans (Spark MLlib để so sánh)")
    # Tham số DBSCAN
    ap.add_argument("--eps-m", type=float, default=300.0,
                    help="[DBSCAN] Bán kính lân cận tính bằng mét (mặc định 300m — cỡ một kho/bãi/KCN)")
    ap.add_argument("--min-samples", type=int, default=5,
                    help="[DBSCAN] Số lượt dừng tối thiểu trong bán kính eps để tạo thành cụm phổ biến")
    ap.add_argument("--pre-agg-threshold", type=int, default=100000,
                    help="[DBSCAN] Nếu số stays vượt ngưỡng này, gom nhẹ theo Geohash8 + sample_weight")
    # Tham số K-Means (Spark MLlib)
    ap.add_argument("--k", type=int, default=50,
                    help="[K-Means] Số cụm K (chỉ dùng khi --method kmeans)")
    ap.add_argument("--seed", type=int, default=42)
    # Lọc cụm đầu ra
    ap.add_argument("--min-vehicles", type=int, default=2,
                    help="Số xe duy nhất tối thiểu để coi là điểm dừng phổ biến (loại bãi đỗ riêng 1 xe)")
    # ES (tuỳ chọn)
    ap.add_argument("--es-url", default="",
                    help="URL Elasticsearch nếu muốn đẩy lên Kibana (vd http://elasticsearch:9200)")
    ap.add_argument("--es-index", default="gps-batch-stop-clusters")
    add_date_args(ap)
    return ap.parse_args()


def cluster_with_dbscan(spark: SparkSession, stays, args):
    from sklearn.cluster import DBSCAN

    n_stays = stays.count()
    eps_rad = args.eps_m / EARTH_RADIUS_M

    if n_stays <= args.pre_agg_threshold:
        # Chạy DBSCAN trực tiếp trên từng điểm dừng (chính xác tuyệt đối)
        pdf = stays.select("stay_id", "lat", "lon").toPandas()
        coords_rad = np.radians(pdf[["lat", "lon"]].to_numpy(dtype=np.float64))
        model = DBSCAN(eps=eps_rad, min_samples=args.min_samples, metric="haversine", algorithm="ball_tree")
        labels = model.fit_predict(coords_rad)
        pdf["cluster_id"] = labels.astype(np.int32)

        schema = T.StructType([
            T.StructField("stay_id", T.LongType(), False),
            T.StructField("cluster_id", T.IntegerType(), False),
        ])
        mapping = spark.createDataFrame(pdf[["stay_id", "cluster_id"]], schema=schema)
        clustered = stays.join(mapping, on="stay_id", how="left").fillna({"cluster_id": -1})
        mode_desc = f"DBSCAN trực tiếp ({n_stays:,} stays)"
    else:
        # Quy mô lớn: tiền tổng hợp theo ô Geohash8 (~38m x 19m) + truyền sample_weight vào DBSCAN
        with_gh8 = stays.withColumn("_gh8", F.expr("ST_GeoHash(ST_Point(lon, lat), 8)"))
        cells = (
            with_gh8.groupBy("_gh8")
                    .agg(F.avg("lat").alias("lat"), F.avg("lon").alias("lon"), F.count("*").alias("w"))
                    .toPandas()
        )
        coords_rad = np.radians(cells[["lat", "lon"]].to_numpy(dtype=np.float64))
        weights = cells["w"].to_numpy(dtype=np.float64)
        model = DBSCAN(eps=eps_rad, min_samples=args.min_samples, metric="haversine", algorithm="ball_tree")
        labels = model.fit_predict(coords_rad, sample_weight=weights)
        cells["cluster_id"] = labels.astype(np.int32)

        schema = T.StructType([
            T.StructField("_gh8", T.StringType(), False),
            T.StructField("cluster_id", T.IntegerType(), False),
        ])
        mapping = spark.createDataFrame(cells[["_gh8", "cluster_id"]], schema=schema)
        clustered = (
            with_gh8.join(F.broadcast(mapping), on="_gh8", how="left")
                    .fillna({"cluster_id": -1})
                    .drop("_gh8")
        )
        mode_desc = f"DBSCAN + pre-agg Geohash8 ({n_stays:,} stays -> {len(cells):,} cells)"

    return clustered, mode_desc


def cluster_with_kmeans(stays, args):
    from pyspark.ml.clustering import KMeans
    from pyspark.ml.feature import VectorAssembler

    # Quy đổi xấp xỉ sang km (vĩ độ VN ~16°N: cos(16°) ≈ 0.961) để 2 trục đồng đơn vị hơn trước khi chạy K-Means
    fe = stays.withColumn("_y_km", F.col("lat") * 111.32).withColumn("_x_km", F.col("lon") * 107.0)
    vec = VectorAssembler(inputCols=["_x_km", "_y_km"], outputCol="_features").transform(fe)
    km = KMeans(k=args.k, seed=args.seed, featuresCol="_features", predictionCol="cluster_id")
    model = km.fit(vec)
    clustered = model.transform(vec).drop("_x_km", "_y_km", "_features")
    return clustered, f"Spark MLlib K-Means (k={args.k})"


def classify_stop_type():
    return (
        F.when((F.col("n_vehicles") >= 10) & (F.col("avg_duration_min") >= 60), F.lit("hub_lon"))
         .when(F.col("avg_duration_min") >= 180, F.lit("bai_do_dai"))
         .when(F.col("n_vehicles") >= 5, F.lit("diem_giao_nhan"))
         .otherwise(F.lit("diem_dung_pho_bien"))
    )


def main():
    args = parse_args()
    d_from, d_to = resolve_date_range(args)

    spark = SparkSession.builder.appName(f"batch-cluster-stops-{args.method}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    stays = spark.read.format(args.format).load(args.input)
    stays = filter_by_date(stays, d_from, d_to, "date").cache()
    n_stays = stays.count()
    if n_stays == 0:
        raise SystemExit(f"Không có dữ liệu điểm dừng trong {args.input} cho khoảng ngày đã chọn.")

    # 1. Chạy thuật toán phân cụm
    if args.method == "dbscan":
        clustered, mode_desc = cluster_with_dbscan(spark, stays, args)
    else:
        clustered, mode_desc = cluster_with_kmeans(stays, args)

    clustered = clustered.cache()

    # 2. Tổng hợp thông tin từng cụm (loại nhiễu cluster_id == -1)
    valid = clustered.where(F.col("cluster_id") >= 0)

    # Tìm địa chỉ phổ biến nhất (mode) trong mỗi cụm
    addr_counts = (
        valid.where(F.col("address").isNotNull() & (F.trim("address") != ""))
             .groupBy("cluster_id", "address")
             .count()
    )
    w_addr = Window.partitionBy("cluster_id").orderBy(F.col("count").desc(), F.col("address").asc())
    top_addr = (
        addr_counts.withColumn("_rn", F.row_number().over(w_addr))
                   .where("_rn = 1")
                   .select("cluster_id", F.col("address").alias("top_address"))
    )

    centers = (
        valid.groupBy("cluster_id")
             .agg(
                 F.round(F.expr("percentile_approx(lat, 0.5)"), 6).alias("lat"),
                 F.round(F.expr("percentile_approx(lon, 0.5)"), 6).alias("lon"),
                 F.count("*").alias("n_visits"),
                 F.countDistinct("vehicle_key").alias("n_vehicles"),
                 F.round(F.avg("duration_s") / 60.0, 1).alias("avg_duration_min"),
                 F.round(F.expr("percentile_approx(duration_s, 0.5)") / 60.0, 1).alias("median_duration_min"),
                 F.round(F.sum("duration_s") / 3600.0, 2).alias("total_duration_h"),
             )
             .where(F.col("n_vehicles") >= F.lit(args.min_vehicles))
    )

    # Tính bán kính p90 (m) của mỗi cụm từ các điểm về tâm cụm
    radii = (
        valid.select("cluster_id", F.col("lat").alias("pt_lat"), F.col("lon").alias("pt_lon"))
             .join(centers.select("cluster_id", "lat", "lon"), on="cluster_id", how="inner")
             .withColumn("dist_m", haversine_km(F.col("pt_lat"), F.col("pt_lon"), F.col("lat"), F.col("lon")) * 1000.0)
             .groupBy("cluster_id")
             .agg(F.round(F.expr("percentile_approx(dist_m, 0.9)"), 1).alias("radius_p90_m"))
    )

    # Sắp xếp lại cluster_id liên tục theo độ phổ biến (0 = đông xe nhất) để dễ đọc
    raw_clusters = (
        centers.join(radii, on="cluster_id", how="left")
               .join(top_addr, on="cluster_id", how="left")
               .withColumn("stop_type", classify_stop_type())
               .withColumn("geohash6", F.expr("ST_GeoHash(ST_Point(lon, lat), 6)"))
               .withColumn("method", F.lit(args.method))
    )

    w_rank = Window.orderBy(F.col("n_vehicles").desc(), F.col("n_visits").desc(), F.col("cluster_id").asc())
    reindexed = raw_clusters.withColumn("new_cluster_id", (F.row_number().over(w_rank) - 1).cast("int"))

    id_map = reindexed.select(F.col("cluster_id").alias("_old_cid"), "new_cluster_id")

    stop_clusters = (
        reindexed.drop("cluster_id")
                 .withColumnRenamed("new_cluster_id", "cluster_id")
                 .select(
                     "cluster_id", "lat", "lon", "geohash6", "radius_p90_m", "stop_type",
                     "n_visits", "n_vehicles", "avg_duration_min", "median_duration_min",
                     "total_duration_h", "top_address", "method",
                 )
                 .cache()
    )

    # Cập nhật stays_clustered theo cluster_id mới (cụm bị lọc bởi min_vehicles -> -1)
    stays_out = (
        clustered.join(F.broadcast(id_map), clustered["cluster_id"] == id_map["_old_cid"], how="left")
                 .withColumn("cluster_id", F.coalesce(F.col("new_cluster_id"), F.lit(-1)))
                 .drop("_old_cid", "new_cluster_id")
                 .cache()
    )

    n_clusters = stop_clusters.count()
    n_clustered_stays = stays_out.where(F.col("cluster_id") >= 0).count()
    n_noise = n_stays - n_clustered_stays

    # 3. Ghi Gold stop_clusters (snapshot toàn bộ các cụm của lần chạy) và Silver stays_clustered
    (stop_clusters.coalesce(1)
                  .write.format(args.format)
                  .mode("overwrite")
                  .option("overwriteSchema", "true")
                  .save(args.clusters_output))

    (stays_out.repartition("date")
              .sortWithinPartitions("vehicle_key", "start_time")
              .write.format(args.format)
              .mode("overwrite")
              .option("partitionOverwriteMode", "dynamic")
              .partitionBy("date")
              .save(args.stays_output))

    # 4. Đẩy lên Elasticsearch (tuỳ chọn)
    es_sent = 0
    if args.es_url and n_clusters > 0:
        es_df = stop_clusters.select(
            F.col("cluster_id").cast("string").alias("cluster_id"),
            F.struct("lat", "lon").alias("location"),
            "geohash6", "radius_p90_m", "stop_type",
            "n_visits", "n_vehicles", "avg_duration_min", "median_duration_min",
            "total_duration_h", "top_address", "method",
        )
        docs = [r.asDict(recursive=True) for r in es_df.collect()]
        es_sent = es_bulk(args.es_url, args.es_index, docs, "cluster_id")

    print("=" * 64)
    print("BÀI TOÁN 2 – PHÂN CỤM ĐIỂM DỪNG PHỔ BIẾN" + (f" ({d_from} -> {d_to})" if d_from else ""))
    print(f"  Thuật toán              : {mode_desc}")
    if args.method == "dbscan":
        print(f"  Tham số DBSCAN          : eps={args.eps_m}m, min_samples={args.min_samples}, min_vehicles={args.min_vehicles}")
    print(f"  Tổng điểm dừng đầu vào  : {n_stays:,}")
    print(f"  Thuộc cụm phổ biến      : {n_clustered_stays:,} ({100.0 * n_clustered_stays / n_stays:.1f}%)")
    print(f"  Điểm nhiễu đã loại (-1) : {n_noise:,} ({100.0 * n_noise / n_stays:.1f}%)")
    print(f"  Số cụm tìm được         : {n_clusters:,}")
    print(f"  Ghi Gold clusters       : {args.clusters_output}")
    print(f"  Ghi Silver stays+cid    : {args.stays_output}")
    if args.es_url:
        print(f"  Đẩy Elasticsearch       : {es_sent:,} docs -> {args.es_index}")
    print("=" * 64)
    print("Top 15 cụm điểm dừng phổ biến nhất:")
    (stop_clusters.orderBy(F.col("n_vehicles").desc(), F.col("n_visits").desc())
                  .select("cluster_id", "stop_type", "n_vehicles", "n_visits",
                          "avg_duration_min", "radius_p90_m", "lat", "lon", "top_address")
                  .show(15, truncate=40))

    stays.unpersist()
    clustered.unpersist()
    stop_clusters.unpersist()
    stays_out.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
