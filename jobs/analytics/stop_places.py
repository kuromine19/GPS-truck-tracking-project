"""Silver -> các lần dừng -> điểm dừng quen (theo từng xe) và điểm dừng chung (nhiều xe cùng dừng).

    spark-submit /opt/jobs/analytics/stop_places.py --date-from 2022-06-15 --date-to 2022-07-07

Đầu ra (streaming đọc ở --ref-root để phân loại "dừng đỗ bất thường"):
  gold/stops                  mỗi dòng 1 lần dừng (cùng quy tắc với stream_process.py)
  ref/stop_places_vehicle     DBSCAN theo từng xe: (vehicle_key, place_id, lat, lon, radius_m, n_stops,
                              n_days, p50/p95_duration_min)
  ref/stop_places_public      ô H3 có nhiều xe khác nhau cùng dừng (kho, cây xăng, bãi xe...):
                              (h3_cell, h3_res, lat, lon, n_vehicles, n_stops, p95_duration_min)

Khi đánh giá, dựng bảng tham chiếu trên các ngày TRƯỚC ngày phát lại để không lẫn dữ liệu kiểm tra.
"""
import argparse
from datetime import date

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

STOP_SCHEMA = T.StructType([
    T.StructField("vehicle_key", T.LongType()),
    T.StructField("start_ms", T.LongType()),
    T.StructField("end_ms", T.LongType()),
    T.StructField("duration_min", T.DoubleType()),
    T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()),
    T.StructField("n_points", T.IntegerType()),
])

PLACE_SCHEMA = T.StructType([
    T.StructField("vehicle_key", T.LongType()),
    T.StructField("place_id", T.IntegerType()),
    T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()),
    T.StructField("radius_m", T.DoubleType()),
    T.StructField("n_stops", T.IntegerType()),
    T.StructField("n_days", T.IntegerType()),
    T.StructField("p50_duration_min", T.DoubleType()),
    T.StructField("p95_duration_min", T.DoubleType()),
])

EARTH_KM = 6371.0


def parse_args():
    ap = argparse.ArgumentParser(description="Silver -> stops -> stop_places")
    ap.add_argument("--input", default="s3a://gps/silver/points")
    ap.add_argument("--lake", default="s3a://gps")
    ap.add_argument("--date-from", required=True)
    ap.add_argument("--date-to", required=True, help="tính cả ngày này")
    # quy tắc dừng: để mặc định giống stream_process.py
    ap.add_argument("--stop-speed", type=float, default=3)
    ap.add_argument("--stop-radius-m", type=float, default=150)
    ap.add_argument("--stop-min", type=float, default=15)
    ap.add_argument("--max-silence-h", type=float, default=12, help="im lặng lâu hơn thì cắt lần dừng")
    # DBSCAN theo xe
    ap.add_argument("--eps-m", type=float, default=150, help="bán kính lân cận DBSCAN (m)")
    ap.add_argument("--min-stops", type=int, default=3, help="số lần dừng tối thiểu để thành điểm quen")
    ap.add_argument("--min-days", type=int, default=2, help="... và phải xuất hiện ở ít nhất số ngày này")
    ap.add_argument("--max-radius-m", type=float, default=500)
    # điểm dừng chung
    ap.add_argument("--h3-res", type=int, default=9, help="res 9 ~ cạnh 175 m")
    ap.add_argument("--min-vehicles", type=int, default=5, help="số xe khác nhau tối thiểu ở 1 ô")
    return ap.parse_args()


def make_stop_finder(a):
    import math

    stop_v, r_km = a.stop_speed, a.stop_radius_m / 1000
    min_ms, silence_ms = a.stop_min * 60000, a.max_silence_h * 3600000

    def hav_km(lat1, lon1, lat2, lon2):
        p1, p2 = math.radians(lat1), math.radians(lat2)
        dp, dl = p2 - p1, math.radians(lon2 - lon1)
        h = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
        return 2 * EARTH_KM * math.asin(min(1.0, math.sqrt(h)))

    def find(pdf: pd.DataFrame) -> pd.DataFrame:
        key = int(pdf["vehicle_key"].iloc[0])
        pdf = pdf.sort_values("gps_ms")
        out = []
        st = None  # [start, last, lat0, lon0, n, sum_lat, sum_lon]

        def close():
            if st and st[1] - st[0] >= min_ms:
                out.append((key, st[0], st[1], (st[1] - st[0]) / 60000.0, st[5] / st[4], st[6] / st[4], st[4]))

        last_t = None
        for t, lat, lon, v in zip(pdf["gps_ms"].to_numpy(), pdf["lat"].to_numpy(),
                                  pdf["lon"].to_numpy(), pdf["speed"].fillna(0).to_numpy()):
            t = int(t)
            if last_t is not None and t <= last_t:
                continue
            if v < stop_v:
                if st and (hav_km(st[2], st[3], lat, lon) > r_km or t - st[1] > silence_ms):
                    close()
                    st = None
                if st is None:
                    st = [t, t, lat, lon, 0, 0.0, 0.0]
                st[1] = t
                st[4] += 1
                st[5] += lat
                st[6] += lon
            else:
                close()
                st = None
            last_t = t
        close()
        return pd.DataFrame(out, columns=STOP_SCHEMA.fieldNames())

    return find


def make_clusterer(a):
    def cluster(pdf: pd.DataFrame) -> pd.DataFrame:
        import numpy as np
        from sklearn.cluster import DBSCAN

        key = int(pdf["vehicle_key"].iloc[0])
        if len(pdf) < a.min_stops:
            return pd.DataFrame([], columns=PLACE_SCHEMA.fieldNames())
        rad = np.radians(pdf[["lat", "lon"]].to_numpy())
        labels = DBSCAN(eps=a.eps_m / 1000 / EARTH_KM, min_samples=a.min_stops,
                        metric="haversine", algorithm="ball_tree").fit_predict(rad)
        pdf = pdf.assign(label=labels)
        out = []
        for lab, g in pdf[pdf["label"] >= 0].groupby("label"):
            n_days = g["day"].nunique()
            if n_days < a.min_days:
                continue
            clat, clon = g["lat"].mean(), g["lon"].mean()
            # bán kính = điểm xa nhất so với tâm, kẹp trong [stop_radius, max_radius]
            p1, p2 = np.radians(clat), np.radians(g["lat"].to_numpy())
            dp, dl = p2 - p1, np.radians(g["lon"].to_numpy() - clon)
            h = np.sin(dp / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(dl / 2) ** 2
            far_m = float((2 * EARTH_KM * np.arcsin(np.sqrt(np.minimum(1.0, h)))).max() * 1000)
            out.append((key, int(lab), float(clat), float(clon),
                        min(max(far_m, a.stop_radius_m), a.max_radius_m),
                        len(g), int(n_days), float(g["duration_min"].quantile(0.5)),
                        float(g["duration_min"].quantile(0.95))))
        return pd.DataFrame(out, columns=PLACE_SCHEMA.fieldNames())

    return cluster


def write_ref(df, path):
    # bảng tham chiếu: thay toàn bộ mỗi lần chạy
    (df.write.format("delta").mode("overwrite").option("partitionOverwriteMode", "static")
       .option("overwriteSchema", "true").save(path))


def main():
    a = parse_args()
    d_from, d_to = date.fromisoformat(a.date_from), date.fromisoformat(a.date_to)
    spark = SparkSession.builder.appName("analytics-stop-places").getOrCreate()

    pts = (spark.read.format("delta").load(a.input)
           .where(F.col("date").between(F.lit(d_from), F.lit(d_to)))
           .select("vehicle_key", "lat", "lon", "speed",
                   (F.col("gps_time").cast("double") * 1000).cast("long").alias("gps_ms")))

    # 1. các lần dừng
    stops = (pts.groupBy("vehicle_key").applyInPandas(make_stop_finder(a), STOP_SCHEMA)
             .withColumn("start_time", F.timestamp_millis("start_ms"))
             .withColumn("end_time", F.timestamp_millis("end_ms"))
             .withColumn("date", F.to_date("start_time"))
             .drop("start_ms", "end_ms"))
    # dynamic overwrite (spark-defaults): chỉ thay các ngày đang chạy
    (stops.write.format("delta").mode("overwrite")
          .partitionBy("date").save(f"{a.lake}/gold/stops"))
    stops = spark.read.format("delta").load(f"{a.lake}/gold/stops") \
        .where(F.col("date").between(F.lit(d_from), F.lit(d_to)))

    # 2. điểm quen theo từng xe
    places = (stops.select("vehicle_key", "lat", "lon", "duration_min", F.col("date").cast("string").alias("day"))
              .groupBy("vehicle_key").applyInPandas(make_clusterer(a), PLACE_SCHEMA))
    write_ref(places, f"{a.lake}/ref/stop_places_vehicle")

    # 3. điểm dừng chung theo ô H3
    res = a.h3_res

    @F.pandas_udf("string")
    def to_cell(lat: pd.Series, lon: pd.Series) -> pd.Series:
        import h3
        return pd.Series([h3.latlng_to_cell(x, y, res) for x, y in zip(lat, lon)])

    @F.pandas_udf("struct<lat:double,lon:double>")
    def cell_center(cell: pd.Series) -> pd.DataFrame:
        import h3
        ll = [h3.cell_to_latlng(c) for c in cell]
        return pd.DataFrame({"lat": [x[0] for x in ll], "lon": [x[1] for x in ll]})

    public = (stops.withColumn("h3_cell", to_cell("lat", "lon"))
              .groupBy("h3_cell")
              .agg(F.countDistinct("vehicle_key").alias("n_vehicles"), F.count("*").alias("n_stops"),
                   F.percentile_approx("duration_min", 0.95).alias("p95_duration_min"))
              .where(F.col("n_vehicles") >= a.min_vehicles)
              .withColumn("c", cell_center("h3_cell"))
              .select("h3_cell", F.lit(res).alias("h3_res"), "c.lat", "c.lon", "n_vehicles", "n_stops",
                      F.col("p95_duration_min").cast("double")))
    write_ref(public, f"{a.lake}/ref/stop_places_public")

    # báo cáo
    places = spark.read.format("delta").load(f"{a.lake}/ref/stop_places_vehicle")
    public = spark.read.format("delta").load(f"{a.lake}/ref/stop_places_public")
    n_stops = stops.count()
    n_veh = stops.select("vehicle_key").distinct().count()
    in_veh = (stops.alias("s").join(places.alias("p"), "vehicle_key")
              .where(F.expr("2 * 6371000 * asin(sqrt(pow(sin(radians(p.lat - s.lat) / 2), 2) + "
                            "cos(radians(s.lat)) * cos(radians(p.lat)) * "
                            "pow(sin(radians(p.lon - s.lon) / 2), 2))) <= p.radius_m"))
              .select("s.vehicle_key", "s.start_time").distinct().count())
    print("=" * 60)
    print(f"STOP PLACES ({d_from} -> {d_to})")
    print(f"  Lần dừng ≥ {a.stop_min:g} phút      : {n_stops:,} (của {n_veh:,} xe)")
    print(f"  Điểm quen theo xe          : {places.count():,} "
          f"(của {places.select('vehicle_key').distinct().count():,} xe)")
    print(f"  Ô H3 điểm dừng chung       : {public.count():,} (res {res}, ≥ {a.min_vehicles} xe)")
    if n_stops:
        print(f"  Lần dừng rơi vào điểm quen : {in_veh:,} ({in_veh / n_stops:.1%})")
    print("=" * 60)
    spark.stop()


if __name__ == "__main__":
    main()
