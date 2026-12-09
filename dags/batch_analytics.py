"""DAG Airflow điều phối pipeline Batch Analytics:
  1. Bài toán 1: Heatmap khu vực / khung giờ (Geohash)
  2. Bước nền + Bài toán 2: Trích xuất điểm dừng (silver/stays) -> Phân cụm DBSCAN (gold/stop_clusters)
  3. Bài toán 3: PageRank cụm điểm dừng và PageRank giao lộ/ô Geohash (Spark GraphFrames)

Trigger thủ công trên Airflow UI (có thể truyền conf: {"date": "2022-07-05", "input": "s3a://gps/silver/points"}).
"""
from datetime import datetime

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

SPARK_CONF = {"spark.driver.host": "airflow-scheduler"}

with DAG(
    dag_id="batch_gps_analytics",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    params={
        "date": "2022-07-05",
        "input": "s3a://gps/silver/points",
        "es_url": "http://elasticsearch:9200",
    },
    tags=["batch", "gold"],
) as dag:
    heatmap_geohash = SparkSubmitOperator(
        task_id="heatmap_geohash",
        conn_id="spark_default",
        application="/opt/jobs/batch/heatmap_geohash.py",
        application_args=[
            "--input", "{{ params.input }}",
            "--date", "{{ params.date }}",
            "--precision", "6",
            "--es-url", "{{ params.es_url }}",
        ],
        conf=SPARK_CONF,
        name="batch-heatmap-geohash",
    )

    extract_stays = SparkSubmitOperator(
        task_id="extract_stays",
        conn_id="spark_default",
        application="/opt/jobs/batch/extract_stays.py",
        application_args=[
            "--input", "{{ params.input }}",
            "--date", "{{ params.date }}",
        ],
        conf=SPARK_CONF,
        name="batch-extract-stays",
    )

    cluster_stops = SparkSubmitOperator(
        task_id="cluster_stops_dbscan",
        conn_id="spark_default",
        application="/opt/jobs/batch/cluster_stops.py",
        application_args=[
            "--date", "{{ params.date }}",
            "--method", "dbscan",
            "--eps-m", "300",
            "--min-samples", "5",
            "--es-url", "{{ params.es_url }}",
        ],
        conf=SPARK_CONF,
        name="batch-cluster-stops",
    )

    pagerank_clusters = SparkSubmitOperator(
        task_id="pagerank_stop_clusters",
        conn_id="spark_default",
        application="/opt/jobs/batch/pagerank_routes.py",
        application_args=[
            "--node-type", "cluster",
            "--date", "{{ params.date }}",
            "--es-url", "{{ params.es_url }}",
        ],
        conf=SPARK_CONF,
        name="batch-pagerank-clusters",
    )

    pagerank_geohash = SparkSubmitOperator(
        task_id="pagerank_geohash_routes",
        conn_id="spark_default",
        application="/opt/jobs/batch/pagerank_routes.py",
        application_args=[
            "--node-type", "geohash",
            "--input", "{{ params.input }}",
            "--date", "{{ params.date }}",
            "--precision", "5",
            "--es-url", "{{ params.es_url }}",
        ],
        conf=SPARK_CONF,
        name="batch-pagerank-geohash",
    )

    extract_stays >> cluster_stops >> pagerank_clusters
    [heatmap_geohash, pagerank_geohash]
