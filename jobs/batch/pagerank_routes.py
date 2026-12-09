"""Bài toán 3 (Batch): PageRank xác định điểm dừng / giao lộ và tuyến đường quan trọng bằng Spark GraphFrames.

Hỗ trợ 2 góc nhìn đồ thị (--node-type):
  1. cluster (mặc định):
       - Node = cụm điểm dừng phổ biến từ Bài toán 2 (gold/stop_clusters).
       - Edge = lượt di chuyển liên tiếp của cùng 1 xe từ cụm A -> cụm B (silver/stays_clustered).
       - Phù hợp phát hiện đầu mối logistics, kho bãi trung tâm, trục vận tải liên kho.
  2. geohash:
       - Node = ô lưới Geohash (precision 5 ~4.9km hoặc 6 ~1.2km) từ silver/points.
       - Edge = xe di chuyển liên tiếp từ ô A -> ô B (khi đang chạy hoặc chuyển ô).
       - Phù hợp phát hiện giao lộ / nút cổ chai / hành lang tuyến đường huyết mạch.

Weighted PageRank bằng GraphFrames (chạy trên Spark GraphX):
  - Trọng số cạnh (weight) = số xe duy nhất đi qua (--weight-by vehicles, mặc định) hoặc tổng lượt đi (trips).
  - Vì GraphFrames PageRank chia xác suất đều trên từng cạnh ra khỏi đỉnh, ta nhân bản cạnh theo trọng số
    (parallel edges) trước khi chạy g.pageRank(...) -> thu được đúng Weighted PageRank trên GraphX!

Chạy thử:
    spark-submit /opt/jobs/batch/pagerank_routes.py --node-type cluster --date 2022-07-05
    spark-submit /opt/jobs/batch/pagerank_routes.py --node-type geohash --input s3a://gps/silver/stream_points --date 2022-07-05
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from batch_utils import (add_date_args, ensure_graphframes_on_path, es_bulk,  # noqa: E402
                         filter_by_date, resolve_date_range)
from common.gps_parse import haversine_km  # noqa: E402


def parse_args():
    ap = argparse.ArgumentParser(description="PageRank tuyến đường / điểm dừng quan trọng bằng Spark GraphFrames")
    ap.add_argument("--node-type", default="cluster", choices=["cluster", "geohash"],
                    help="Loại node đồ thị: cluster (cụm điểm dừng từ BT2) hoặc geohash (ô lưới / giao lộ)")
    # Đầu vào cho mode cluster
    ap.add_argument("--stays-input", default="s3a://gps/silver/stays_clustered",
                    help="[cluster] Bảng stays đã gắn cluster_id")
    ap.add_argument("--clusters-input", default="s3a://gps/gold/stop_clusters",
                    help="[cluster] Bảng thông tin cụm stop_clusters")
    ap.add_argument("--max-trip-hours", type=float, default=24.0,
                    help="[cluster] Khoảng thời gian tối đa (giờ) giữa 2 lần dừng liên tiếp để nối thành 1 cạnh")
    # Đầu vào cho mode geohash
    ap.add_argument("--input", default="s3a://gps/silver/points",
                    help="[geohash] Bảng Silver points")
    ap.add_argument("--precision", type=int, default=5,
                    help="[geohash] Độ dài Geohash làm node giao lộ/khu vực (5 ~4.9km, 6 ~1.2km)")
    ap.add_argument("--max-step-min", type=float, default=30.0,
                    help="[geohash] Khoảng cách thời gian tối đa (phút) giữa 2 điểm chuyển ô để nối cạnh")
    # Đầu ra & tham số đồ thị
    ap.add_argument("--nodes-output", default="s3a://gps/gold/pagerank_nodes")
    ap.add_argument("--edges-output", default="s3a://gps/gold/pagerank_edges")
    ap.add_argument("--format", default="delta", choices=["delta", "parquet"])
    ap.add_argument("--weight-by", default="vehicles", choices=["vehicles", "trips"],
                    help="Trọng số cạnh: vehicles (số xe duy nhất đi qua, mặc định) hoặc trips (tổng lượt)")
    ap.add_argument("--min-edge-weight", type=int, default=1,
                    help="Lọc bỏ các cạnh có trọng số nhỏ hơn ngưỡng này")
    ap.add_argument("--max-weight-cap", type=int, default=200,
                    help="Giới hạn số cạnh song song tối đa cho 1 cặp (src, dst) khi tính Weighted PageRank")
    ap.add_argument("--reset-prob", type=float, default=0.15,
                    help="Xác suất nhảy ngẫu nhiên (1 - damping factor, mặc định 0.15 => d = 0.85)")
    ap.add_argument("--max-iter", type=int, default=20,
                    help="Số vòng lặp PageRank tối đa")
    ap.add_argument("--checkpoint-dir", default="s3a://gps/_checkpoints/batch_graphframes",
                    help="Thư mục checkpoint phân tán cho GraphFrames (S3A/MinIO)")
    # ES (tuỳ chọn)
    ap.add_argument("--es-url", default="",
                    help="URL Elasticsearch nếu muốn đẩy lên Kibana (vd http://elasticsearch:9200)")
    ap.add_argument("--es-nodes-index", default="gps-batch-pagerank-nodes")
    ap.add_argument("--es-edges-index", default="gps-batch-pagerank-edges")
    add_date_args(ap)
    return ap.parse_args()


def build_cluster_graph(spark: SparkSession, args, d_from, d_to):
    stays = spark.read.format(args.format).load(args.stays_input)
    stays = filter_by_date(stays, d_from, d_to, "date")
    stays = stays.where(F.col("cluster_id") >= 0)

    clusters = spark.read.format(args.format).load(args.clusters_input)
    vertices = clusters.select(
        F.col("cluster_id").cast("string").alias("id"),
        F.col("lat").cast("double").alias("lat"),
        F.col("lon").cast("double").alias("lon"),
        F.col("stop_type").alias("label"),
        F.col("top_address").alias("top_address"),
    )

    # Nối 2 lần dừng liên tiếp của cùng 1 xe thành cạnh di chuyển src -> dst
    w = Window.partitionBy("vehicle_key").orderBy("start_time")
    transitions = (
        stays.withColumn("dst_cid", F.lead("cluster_id").over(w))
             .withColumn("dst_start", F.lead("start_time").over(w))
             .withColumn("dst_lat", F.lead("lat").over(w))
             .withColumn("dst_lon", F.lead("lon").over(w))
             .where(F.col("dst_cid").isNotNull() & (F.col("cluster_id") != F.col("dst_cid")))
             .withColumn("trip_s", (F.col("dst_start").cast("long") - F.col("end_time").cast("long")).cast("double"))
             .where((F.col("trip_s") >= 0) & (F.col("trip_s") <= F.lit(args.max_trip_hours * 3600.0)))
             .withColumn("dist_km", haversine_km(F.col("lat"), F.col("lon"), F.col("dst_lat"), F.col("dst_lon")))
             .select(
                 F.col("cluster_id").cast("string").alias("src"),
                 F.col("dst_cid").cast("string").alias("dst"),
                 "vehicle_key", "trip_s", "dist_km",
             )
    )

    edges_agg = (
        transitions.groupBy("src", "dst")
                   .agg(
                       F.count("*").alias("n_trips"),
                       F.countDistinct("vehicle_key").alias("n_vehicles"),
                       F.round(F.avg("trip_s") / 60.0, 1).alias("avg_duration_min"),
                       F.round(F.avg("dist_km"), 2).alias("avg_dist_km"),
                   )
    )
    return vertices, edges_agg


def build_geohash_graph(spark: SparkSession, args, d_from, d_to):
    pts = spark.read.format(args.format).load(args.input)
    pts = filter_by_date(pts, d_from, d_to, "date")
    pts = (
        pts.where(F.col("vehicle_key").isNotNull() & F.col("gps_time").isNotNull()
                  & F.col("lat").isNotNull() & F.col("lon").isNotNull())
           .withColumn("gh", F.expr(f"ST_GeoHash(ST_Point(lon, lat), {args.precision})"))
           .where(F.col("gh").isNotNull())
    )

    # Giữ lại các điểm chuyển ô (nén các điểm liên tiếp nằm cùng 1 ô Geohash)
    w = Window.partitionBy("vehicle_key").orderBy("gps_time")
    transitions = (
        pts.withColumn("next_gh", F.lead("gh").over(w))
           .withColumn("next_time", F.lead("gps_time").over(w))
           .withColumn("next_lat", F.lead("lat").over(w))
           .withColumn("next_lon", F.lead("lon").over(w))
           .where(F.col("next_gh").isNotNull() & (F.col("gh") != F.col("next_gh")))
           .withColumn("dt_s", (F.col("next_time").cast("long") - F.col("gps_time").cast("long")).cast("double"))
           .where((F.col("dt_s") > 0) & (F.col("dt_s") <= F.lit(args.max_step_min * 60.0)))
           .withColumn("dist_km", haversine_km(F.col("lat"), F.col("lon"), F.col("next_lat"), F.col("next_lon")))
           .select(
               F.col("gh").alias("src"),
               F.col("next_gh").alias("dst"),
               "vehicle_key",
               F.col("dt_s").alias("trip_s"),
               "dist_km",
           )
    )

    edges_agg = (
        transitions.groupBy("src", "dst")
                   .agg(
                       F.count("*").alias("n_trips"),
                       F.countDistinct("vehicle_key").alias("n_vehicles"),
                       F.round(F.avg("trip_s") / 60.0, 2).alias("avg_duration_min"),
                       F.round(F.avg("dist_km"), 2).alias("avg_dist_km"),
                   )
    )

    # Địa chỉ tiêu biểu mỗi ô Geohash
    addr_counts = (
        pts.where(F.col("address").isNotNull() & (F.trim("address") != ""))
           .groupBy("gh", "address")
           .count()
    )
    w_addr = Window.partitionBy("gh").orderBy(F.col("count").desc(), F.col("address").asc())
    top_addr = (
        addr_counts.withColumn("_rn", F.row_number().over(w_addr))
                   .where("_rn = 1")
                   .select(F.col("gh").alias("id"), F.col("address").alias("top_address"))
    )

    active_ids = (
        edges_agg.select(F.col("src").alias("id"))
                 .union(edges_agg.select(F.col("dst").alias("id")))
                 .distinct()
    )
    vertices = (
        active_ids.withColumn("_pt", F.expr("ST_PointFromGeoHash(id)"))
                  .withColumn("lat", F.round(F.expr("ST_Y(_pt)"), 6))
                  .withColumn("lon", F.round(F.expr("ST_X(_pt)"), 6))
                  .withColumn("label", F.lit(f"geohash_{args.precision}"))
                  .drop("_pt")
                  .join(top_addr, on="id", how="left")
    )
    return vertices, edges_agg


def main():
    args = parse_args()
    d_from, d_to = resolve_date_range(args)
    ensure_graphframes_on_path()
    from graphframes import GraphFrame

    spark = SparkSession.builder.appName(f"batch-pagerank-{args.node_type}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    # Checkpoint dir trên S3A/MinIO để an toàn khi chạy nhiều worker Spark
    spark.sparkContext.setCheckpointDir(args.checkpoint_dir)

    # 1. Xây dựng tập đỉnh (vertices) và tập cạnh có trọng số (edges_agg)
    if args.node_type == "cluster":
        vertices, edges_agg = build_cluster_graph(spark, args, d_from, d_to)
    else:
        vertices, edges_agg = build_geohash_graph(spark, args, d_from, d_to)

    weight_col = "n_vehicles" if args.weight_by == "vehicles" else "n_trips"
    edges_agg = (
        edges_agg.withColumn("weight", F.col(weight_col).cast("int"))
                 .where(F.col("weight") >= F.lit(args.min_edge_weight))
                 .cache()
    )
    n_edges = edges_agg.count()
    if n_edges == 0:
        raise SystemExit(
            f"Không tìm thấy cạnh di chuyển nào (node_type={args.node_type}, min_edge_weight={args.min_edge_weight}). "
            "Hãy thử mở rộng khoảng ngày hoặc dùng --node-type geohash."
        )

    # Chỉ giữ các đỉnh có tham gia vào đồ thị để PageRank tập trung vào mạng lưới kết nối
    active_ids = (
        edges_agg.select(F.col("src").alias("id"))
                 .union(edges_agg.select(F.col("dst").alias("id")))
                 .distinct()
    )
    vertices = vertices.join(active_ids, on="id", how="inner").cache()
    n_nodes = vertices.count()

    # 2. Nhân bản cạnh theo weight (parallel edges) để GraphFrames/GraphX chạy đúng Weighted PageRank
    # Xác suất chuyển từ u -> v bằng w(u,v) / sum_k w(u,k)
    weighted_edges = (
        edges_agg.select(
            "src", "dst",
            F.explode(F.sequence(F.lit(1), F.least(F.col("weight"), F.lit(args.max_weight_cap)))).alias("_rep"),
        ).select("src", "dst")
    )

    g = GraphFrame(vertices.select("id"), weighted_edges)
    pr_result = g.pageRank(resetProbability=args.reset_prob, maxIter=args.max_iter)

    # Tính bậc vào/ra (số láng giềng duy nhất và tổng trọng số đi vào/đi ra)
    in_deg = edges_agg.groupBy(F.col("dst").alias("id")).agg(
        F.count("*").alias("in_degree"),
        F.sum("weight").alias("weighted_in_degree"),
    )
    out_deg = edges_agg.groupBy(F.col("src").alias("id")).agg(
        F.count("*").alias("out_degree"),
        F.sum("weight").alias("weighted_out_degree"),
    )

    pr_raw = pr_result.vertices.cache()
    total_pr = pr_raw.agg(F.sum("pagerank")).first()[0] or 1.0

    w_rank = Window.orderBy(F.col("pagerank").desc(), F.col("weighted_in_degree").desc(), F.col("id").asc())
    nodes_out = (
        pr_raw.join(vertices, on="id", how="inner")
              .join(in_deg, on="id", how="left")
              .join(out_deg, on="id", how="left")
              .fillna({"in_degree": 0, "out_degree": 0, "weighted_in_degree": 0, "weighted_out_degree": 0})
              .withColumn("pagerank", F.round("pagerank", 6))
              .withColumn("pagerank_norm", F.round(F.col("pagerank") / F.lit(total_pr), 6))
              .withColumn("rank", F.row_number().over(w_rank))
              .withColumn("node_type", F.lit(args.node_type))
              .select(
                  F.col("id").alias("node_id"), "node_type", "rank",
                  "pagerank", "pagerank_norm",
                  "in_degree", "out_degree", "weighted_in_degree", "weighted_out_degree",
                  "lat", "lon", "label", "top_address",
              )
              .cache()
    )

    # Làm giàu bảng cạnh với toạ độ & địa chỉ của src/dst + điểm PageRank 2 đầu
    v_src = vertices.select(
        F.col("id").alias("src"),
        F.col("lat").alias("src_lat"),
        F.col("lon").alias("src_lon"),
        F.col("top_address").alias("src_address"),
    )
    v_dst = vertices.select(
        F.col("id").alias("dst"),
        F.col("lat").alias("dst_lat"),
        F.col("lon").alias("dst_lon"),
        F.col("top_address").alias("dst_address"),
    )
    edges_out = (
        edges_agg.join(v_src, on="src", how="left")
                 .join(v_dst, on="dst", how="left")
                 .withColumn("node_type", F.lit(args.node_type))
                 .select(
                     "src", "dst", "node_type", "weight", "n_trips", "n_vehicles",
                     "avg_duration_min", "avg_dist_km",
                     "src_lat", "src_lon", "dst_lat", "dst_lon", "src_address", "dst_address",
                 )
                 .cache()
    )

    # 3. Ghi Gold Delta (phân vùng theo node_type để có thể lưu song song cả cluster và geohash!)
    (nodes_out.coalesce(1)
              .write.format(args.format)
              .mode("overwrite")
              .option("partitionOverwriteMode", "dynamic")
              .partitionBy("node_type")
              .save(args.nodes_output))

    (edges_out.coalesce(1)
              .write.format(args.format)
              .mode("overwrite")
              .option("partitionOverwriteMode", "dynamic")
              .partitionBy("node_type")
              .save(args.edges_output))

    # 4. Đẩy lên Elasticsearch (tuỳ chọn)
    es_nodes_sent = es_edges_sent = 0
    if args.es_url:
        node_docs = [r.asDict(recursive=True) for r in nodes_out.select(
            F.concat_ws("_", "node_type", "node_id").alias("doc_id"),
            "node_id", "node_type", "rank", "pagerank", "pagerank_norm",
            "in_degree", "out_degree", "weighted_in_degree", "weighted_out_degree",
            F.struct("lat", "lon").alias("location"), "label", "top_address",
        ).collect()]
        es_nodes_sent = es_bulk(args.es_url, args.es_nodes_index, node_docs, "doc_id")

        edge_docs = [r.asDict(recursive=True) for r in edges_out.orderBy(F.col("weight").desc()).limit(20000).select(
            F.concat_ws("_", "node_type", "src", "dst").alias("doc_id"),
            "src", "dst", "node_type", "weight", "n_trips", "n_vehicles",
            "avg_duration_min", "avg_dist_km",
            F.struct(F.col("src_lat").alias("lat"), F.col("src_lon").alias("lon")).alias("src_location"),
            F.struct(F.col("dst_lat").alias("lat"), F.col("dst_lon").alias("lon")).alias("dst_location"),
            "src_address", "dst_address",
        ).collect()]
        es_edges_sent = es_bulk(args.es_url, args.es_edges_index, edge_docs, "doc_id")

    print("=" * 64)
    print(f"BÀI TOÁN 3 – PAGERANK ({args.node_type.upper()})" + (f" ({d_from} -> {d_to})" if d_from else ""))
    print(f"  Trọng số cạnh           : {args.weight_by} (min={args.min_edge_weight})")
    print(f"  Tham số PageRank        : resetProb={args.reset_prob} (d={1-args.reset_prob:.2f}), maxIter={args.max_iter}")
    print(f"  Quy mô đồ thị           : {n_nodes:,} đỉnh, {n_edges:,} cạnh có hướng")
    print(f"  Ghi Gold nodes          : {args.nodes_output}")
    print(f"  Ghi Gold edges          : {args.edges_output}")
    if args.es_url:
        print(f"  Đẩy Elasticsearch       : {es_nodes_sent:,} nodes, {es_edges_sent:,} edges")
    print("=" * 64)
    print("Top 15 điểm dừng / giao lộ quan trọng nhất theo PageRank:")
    (nodes_out.orderBy("rank")
              .select("rank", "node_id", "pagerank", "pagerank_norm",
                      "in_degree", "weighted_in_degree", "out_degree", "weighted_out_degree", "top_address")
              .show(15, truncate=38))
    print("Top 10 tuyến đường (cạnh) đông xe nhất:")
    (edges_out.orderBy(F.col("weight").desc(), F.col("n_trips").desc())
              .select("src", "dst", "weight", "n_trips", "n_vehicles",
                      "avg_dist_km", "avg_duration_min", "src_address", "dst_address")
              .show(10, truncate=28))

    pr_raw.unpersist()
    vertices.unpersist()
    edges_agg.unpersist()
    nodes_out.unpersist()
    edges_out.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
