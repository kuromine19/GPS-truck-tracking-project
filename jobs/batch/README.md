# Batch Analytics – Heatmap Geohash, Phân cụm Điểm dừng & PageRank Tuyến đường

Thư mục này chứa toàn bộ các job Spark Batch chạy trên dữ liệu tầng Silver (`s3a://gps/silver/points` hoặc `s3a://gps/silver/stream_points`) và ghi kết quả tầng Gold trên MinIO (Delta Lake) + đẩy tuỳ chọn lên Elasticsearch/Kibana.

## Kiến trúc luồng xử lý

```
s3a://gps/silver/points (hoặc silver/stream_points)
  ├──► heatmap_geohash.py   ──► gold/area_hourly_geohash  ──► ES: gps-batch-heatmap
  ├──► pagerank_routes.py (--node-type geohash)
  │                         ──► gold/pagerank_{nodes,edges} (node_type=geohash)
  └──► extract_stays.py     ──► silver/stays
         └──► cluster_stops.py (DBSCAN Haversine / K-Means)
                ├──► gold/stop_clusters                   ──► ES: gps-batch-stop-clusters
                └──► silver/stays_clustered
                       └──► pagerank_routes.py (--node-type cluster)
                              └──► gold/pagerank_{nodes,edges} (node_type=cluster)
                                                          ──► ES: gps-batch-pagerank-{nodes,edges}
```

## Danh sách file

| File | Vai trò | Công nghệ chính |
|---|---|---|
| `heatmap_geohash.py` | **Bài toán 1:** Heatmap khu vực / khung giờ | Spark SQL + Apache Sedona `ST_GeoHash` |
| `extract_stays.py` | Bước nền: tách các đoạn xe đứng yên (`silver/stays`) | Spark SQL Window (Gaps-and-Islands) |
| `cluster_stops.py` | **Bài toán 2:** Phân cụm điểm dừng phổ biến | scikit-learn `DBSCAN` (Haversine BallTree) + Spark MLlib `KMeans` |
| `pagerank_routes.py` | **Bài toán 3:** PageRank điểm dừng / giao lộ quan trọng | Spark GraphFrames (GraphX PageRank có trọng số) |
| `es_batch_setup.py` | Tạo index Elasticsearch (`geo_point`) + Kibana data view (kèm nhãn hiển thị, định dạng số/phần trăm, mô tả trường) | REST API ES/Kibana |
| `kibana_batch_dashboards.py` | Tạo/cập nhật 3 Dashboard Kibana cho Bài toán 1, 2 và 3 (kèm hướng dẫn đọc & chú giải khoa học) | Kibana Saved Objects API |
| `batch_utils.py` | Tiện ích dùng chung (lọc ngày, nạp GraphFrames, ES bulk) | PySpark / stdlib |

## Cách chạy nhanh (trong thư mục `infra/`)

```bash
# 1. Tạo index Elasticsearch & Kibana data views (1 lần)
make batch-es-setup

# 2. Chạy toàn bộ pipeline trên bảng silver/points (sau khi chạy to_silver.py)
make batch-all DATE=2022-07-05

# Hoặc chạy ngay trên dữ liệu silver/stream_points đang có sẵn trên MinIO:
make batch-all DATE=2022-07-05 BATCH_INPUT=s3a://gps/silver/stream_points
```

Hoặc chạy từng job riêng lẻ với `spark-submit` trong container `spark-client`:

```bash
# Bài toán 1: Heatmap Geohash (precision=6 ~ 1.2km x 0.6km)
docker exec gps-spark-client-1 spark-submit /opt/jobs/batch/heatmap_geohash.py \
    --input s3a://gps/silver/stream_points --date 2022-07-05 --precision 6 --es-url http://elasticsearch:9200

# Bước nền: Trích xuất điểm dừng (>= 15 phút, speed < 3 km/h)
docker exec gps-spark-client-1 spark-submit /opt/jobs/batch/extract_stays.py \
    --input s3a://gps/silver/stream_points --date 2022-07-05

# Bài toán 2: Phân cụm DBSCAN (ưu tiên) hoặc K-Means (để so sánh)
docker exec gps-spark-client-1 spark-submit /opt/jobs/batch/cluster_stops.py \
    --date 2022-07-05 --method dbscan --eps-m 300 --min-samples 5 --es-url http://elasticsearch:9200

# Bài toán 3: PageRank trên đồ thị cụm điểm dừng (node = cụm dừng)
docker exec gps-spark-client-1 spark-submit /opt/jobs/batch/pagerank_routes.py \
    --node-type cluster --date 2022-07-05 --es-url http://elasticsearch:9200

# Bài toán 3 (góc nhìn tuyến đường / giao lộ): node = ô Geohash5 (~4.9km)
docker exec gps-spark-client-1 spark-submit /opt/jobs/batch/pagerank_routes.py \
    --node-type geohash --input s3a://gps/silver/stream_points --date 2022-07-05 --precision 5 --es-url http://elasticsearch:9200
```

## Lưu ý về GraphFrames JAR

- File `infra/docker/download_jars.sh` đã được bổ sung `graphframes-0.8.3-spark3.5-s_2.12.jar` cho các lần `make build` mới.
- Nếu chạy trên container cũ chưa build lại, tải JAR này vào `$SPARK_HOME/jars/` của cả `spark-client` và `spark-worker` (hoặc truyền `--packages graphframes:graphframes:0.8.3-spark3.5-s_2.12` khi `spark-submit`).
