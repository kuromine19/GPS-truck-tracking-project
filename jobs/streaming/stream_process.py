"""Spark Structured Streaming: Kafka gps-raw -> làm sạch, phát hiện sự kiện, tổng hợp.

Queries: points (bronze/silver), events (speeding, stop, continuous_driving), traffic (ô lưới x 5 phút).
    spark-submit /opt/jobs/streaming/stream_process.py
"""
import argparse
import json
import os
import sys
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pandas as pd  # noqa: E402
from pyspark import StorageLevel  # noqa: E402
from pyspark.errors import AnalysisException  # noqa: E402
from pyspark.sql import SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402
from pyspark.sql.streaming.state import GroupStateTimeout  # noqa: E402

from common.gps_parse import fix_clock, flatten_point, reject_reason  # noqa: E402

# 1 message = 1 điểm
MESSAGE_SCHEMA = T.StructType([
    T.StructField("GPSTime", T.StringType()),
    T.StructField("CreatedTime", T.StringType()),
    T.StructField("Lat", T.DoubleType()),
    T.StructField("Lng", T.DoubleType()),
    T.StructField("SpeedMax", T.DoubleType()),
    T.StructField("Heading", T.DoubleType()),
    T.StructField("KM", T.DoubleType()),
    T.StructField("Status", T.LongType()),
    T.StructField("Note", T.StringType()),
    T.StructField("CreatedBy", T.StringType()),
])

SILVER_COLS = ["vehicle_key", "date", "gps_time", "recv_time", "lat", "lon", "speed", "odometer",
               "status", "heading", "clock_fixed", "provider", "address"]


def parse_args():
    ap = argparse.ArgumentParser(description="Kafka gps-raw -> làm sạch, phát hiện sự kiện, tổng hợp")
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
    ap.add_argument("--topic", default="gps-raw")
    ap.add_argument("--alerts-topic", default="gps-alerts")
    ap.add_argument("--deadletter-topic", default="gps-deadletter")
    ap.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"])
    ap.add_argument("--max-offsets", type=int, default=100000, help="số message tối đa mỗi micro-batch")
    ap.add_argument("--trigger", default="10 seconds")
    ap.add_argument("--queries", default="points,events,traffic")
    ap.add_argument("--lake", default="s3a://gps")
    ap.add_argument("--checkpoint-root", default="s3a://gps/_checkpoints/streaming")
    ap.add_argument("--es-url", default=os.environ.get("ES_URL", "http://elasticsearch:9200"),
                    help="để trống để không ghi Elasticsearch")
    ap.add_argument("--watermark", default="10 minutes", help="độ trễ tối đa chấp nhận theo gps_time")
    ap.add_argument("--max-speed", type=float, default=200)
    ap.add_argument("--max-future-min", type=float, default=5)
    ap.add_argument("--max-late-hours", type=float, default=72)
    ap.add_argument("--speed-limit", type=float, default=80,
                    help="giới hạn mặc định khi điểm không khớp ô nào trong --speed-limit-ref")
    ap.add_argument("--speed-limit-ref", default="s3a://gps/ref/h3_speed_limit",
                    help="bảng Delta (h3_cell, speed_limit). Để trống hoặc chưa có thì dùng --speed-limit")
    ap.add_argument("--speed-tolerance", type=float, default=5)
    ap.add_argument("--speeding-min-s", type=float, default=30)
    ap.add_argument("--speeding-exit-n", type=int, default=2,
                    help="số điểm liên tiếp <= speed-limit thì mới kết thúc đợt vượt tốc (chống nhiễu)")
    ap.add_argument("--speed-check-kmh", type=float, default=40,
                    help="vận tốc báo về cao hơn vận tốc tính từ quãng đường quá mức này -> nghi nhiễu (0 = tắt)")
    ap.add_argument("--speed-check-ratio", type=float, default=2.0,
                    help="... và cao hơn quá số lần này thì mới coi là nhiễu")
    ap.add_argument("--speed-check-max-gap-s", type=float, default=30,
                    help="chỉ kiểm tra nhiễu khi 2 điểm cách nhau không quá mức này")
    ap.add_argument("--max-gap-s", type=float, default=120, help="2 điểm cách nhau quá mức này thì cắt chuỗi")
    ap.add_argument("--stop-speed", type=float, default=3)
    ap.add_argument("--stop-radius-m", type=float, default=150)
    ap.add_argument("--stop-min", type=float, default=15)
    ap.add_argument("--long-stop-min", type=float, default=120)
    ap.add_argument("--ref-root", default="s3a://gps/ref",
                    help="thư mục chứa stop_places_vehicle / stop_places_public. Để trống = không dùng")
    ap.add_argument("--night-hours", default="22-5", help="khung giờ đêm (giờ VN), dạng từ-đến")
    ap.add_argument("--max-drive-h", type=float, default=4)
    ap.add_argument("--rest-min", type=float, default=15)
    ap.add_argument("--grid-deg", type=float, default=0.05, help="kích thước ô lưới (độ) cho traffic")
    ap.add_argument("--track-every-s", type=float, default=30,
                    help="vệt đường đi (index gps-tracks): mỗi xe giữ 1 điểm / số giây này (0 = không ghi)")
    ap.add_argument("--track-vehicles", default="",
                    help="chỉ ghi vệt cho các vehicle_key này (cách nhau dấu phẩy). Để trống = mọi xe")
    return ap.parse_args()


# ---- ES
def es_bulk(es_url, index, docs, id_field):
    # lỗi ES chỉ log, không dừng stream
    if not es_url or not docs:
        return 0
    ok = 0
    for i in range(0, len(docs), 5000):
        lines = []
        for d in docs[i:i + 5000]:
            lines.append(json.dumps({"index": {"_index": index, "_id": str(d[id_field])}}))
            lines.append(json.dumps(d, ensure_ascii=False, default=str))
        req = urllib.request.Request(f"{es_url}/_bulk", data=("\n".join(lines) + "\n").encode(),
                                     headers={"Content-Type": "application/x-ndjson"}, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                res = json.loads(r.read())
            ok += sum(1 for it in res["items"] if it["index"].get("status", 500) < 300)
        except (urllib.error.URLError, OSError, ValueError) as e:
            print(f"[ES] bỏ qua ghi {index}: {e}", flush=True)
            return ok
    return ok


def to_ms(c):
    return (F.col(c).cast("double") * 1000).cast("long")


# ---- đọc & clean
def read_kafka(spark, a):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", a.bootstrap)
            .option("subscribe", a.topic)
            .option("startingOffsets", a.starting_offsets)
            .option("maxOffsetsPerTrigger", a.max_offsets)
            .option("failOnDataLoss", "false")
            # tăng timeout, máy yếu hay bị timeout
            .option("kafka.default.api.timeout.ms", "180000")
            .option("kafka.request.timeout.ms", "120000")
            .load())


def parse_messages(df):
    return (df.select(
        F.col("key").cast("string").alias("key_s"),
        F.col("value").cast("string").alias("value_s"),
        "topic", "partition", "offset", F.col("timestamp").alias("kafka_ts"))
        .withColumn("vehicle_key", F.col("key_s").cast("long"))
        .withColumn("p", F.from_json("value_s", MESSAGE_SCHEMA)))


def clean(df, a):
    pts = df.select("vehicle_key", *flatten_point("p"))
    clock_fixed, gps_time = fix_clock(a.max_future_min)
    pts = pts.select("*", clock_fixed, gps_time)
    return (pts.withColumn("reject_reason", reject_reason(a.max_speed, a.max_late_hours))
               .withColumn("date", F.to_date("gps_time")).drop("device_time"))


def valid_points(spark, a):
    raw = parse_messages(read_kafka(spark, a))
    good = raw.where(F.col("vehicle_key").isNotNull() & F.col("p").isNotNull())
    return clean(good, a).where(F.col("reject_reason").isNull())


# ---- points
def track_points(valid, a):
    """Điểm cho vệt đường đi trên dashboard tracking: lấy mẫu mỗi xe 1 điểm / --track-every-s giây.
    Bản ES basic không có geo_line nên Kibana vẽ vệt bằng chuỗi điểm này."""
    tr = valid
    keys = [int(v) for v in a.track_vehicles.split(",") if v.strip()]
    if keys:
        tr = tr.where(F.col("vehicle_key").isin(keys))
    w = Window.partitionBy("vehicle_key", "_b").orderBy("gps_time")
    return (tr.withColumn("_b", F.floor(F.col("gps_time").cast("double") / a.track_every_s))
              .withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
              .select(F.concat_ws("-", F.col("vehicle_key").cast("string"),
                                  to_ms("gps_time").cast("string")).alias("doc_id"),
                      F.col("vehicle_key").cast("string").alias("vehicle_key"),
                      to_ms("gps_time").alias("gps_time"), "speed", "heading",
                      F.struct("lat", "lon").alias("location")))


def start_points(spark, a):
    lake = a.lake

    def handle(batch, batch_id):
        batch = batch.persist(StorageLevel.MEMORY_AND_DISK)
        txn = {"txnAppId": "stream-points", "txnVersion": batch_id}  # idempotent

        # bronze raw
        (batch.select("key_s", "value_s", "topic", "partition", "offset", "kafka_ts",
                      F.to_date("kafka_ts").alias("date"))
              .write.format("delta").mode("append").options(**txn).partitionBy("date")
              .save(f"{lake}/bronze/stream_raw"))

        # message lỗi -> deadletter
        bad = batch.where(F.col("vehicle_key").isNull() | F.col("p").isNull())
        if not bad.isEmpty():
            (bad.select(F.col("key_s").alias("key"), F.to_json(F.struct(
                    F.col("value_s").alias("value"), F.lit("unparseable").alias("error"),
                    "partition", "offset")).alias("value"))
                .write.format("kafka").option("kafka.bootstrap.servers", a.bootstrap)
                .option("topic", a.deadletter_topic).save())

        # silver + quarantine
        pts = clean(batch.where(F.col("vehicle_key").isNotNull() & F.col("p").isNotNull()), a) \
            .persist(StorageLevel.MEMORY_AND_DISK)
        valid = pts.where(F.col("reject_reason").isNull())
        # dedup trong batch
        w = Window.partitionBy("vehicle_key", "gps_time").orderBy(F.col("recv_time").asc_nulls_last())
        valid = valid.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
        (valid.select(*SILVER_COLS).write.format("delta").mode("append").options(**txn)
              .partitionBy("date").save(f"{lake}/silver/stream_points"))
        (pts.where(F.col("reject_reason").isNotNull())
            .select("vehicle_key", "gps_time", "recv_time", "lat", "lon", "speed", "reject_reason",
                    F.coalesce("date", F.to_date("recv_time")).alias("date"))
            .write.format("delta").mode("append").options(**txn)
            .save(f"{lake}/quarantine/stream_rejected"))

        # vị trí mới nhất -> ES
        if a.es_url:
            wl = Window.partitionBy("vehicle_key").orderBy(F.col("gps_time").desc())
            last = (valid.withColumn("_rn", F.row_number().over(wl)).where("_rn = 1")
                    .select(F.col("vehicle_key").cast("string").alias("vehicle_key"),
                            to_ms("gps_time").alias("gps_time"), to_ms("recv_time").alias("recv_time"),
                            "speed", "heading", "provider",
                            F.struct("lat", "lon").alias("location"),
                            (F.col("speed") >= a.stop_speed).alias("moving")))
            es_bulk(a.es_url, "gps-positions", [r.asDict(recursive=True) for r in last.collect()],
                    "vehicle_key")
            if a.track_every_s > 0:
                es_bulk(a.es_url, "gps-tracks", [r.asDict(recursive=True) for r in track_points(valid, a).collect()],
                        "doc_id")
        pts.unpersist()
        batch.unpersist()

    return (parse_messages(read_kafka(spark, a)).writeStream
            .queryName("points")
            .foreachBatch(handle)
            .option("checkpointLocation", f"{a.checkpoint_root}/points")
            .trigger(processingTime=a.trigger)
            .start())


# ---- events
EVENT_SCHEMA = T.StructType([
    T.StructField("vehicle_key", T.LongType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("phase", T.StringType()),
    T.StructField("severity", T.StringType()),
    T.StructField("start_ms", T.LongType()),
    T.StructField("end_ms", T.LongType()),
    T.StructField("duration_s", T.DoubleType()),
    T.StructField("max_speed", T.DoubleType()),
    T.StructField("speed_limit", T.DoubleType()),
    T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()),
    T.StructField("n_points", T.IntegerType()),
    T.StructField("reason", T.StringType()),
])

STATE_FIELDS = [
    ("last_ms", T.LongType()), ("last_lat", T.DoubleType()), ("last_lon", T.DoubleType()),
    # speeding
    ("sp_start", T.LongType()), ("sp_last", T.LongType()), ("sp_max", T.DoubleType()),
    ("sp_ex", T.DoubleType()), ("sp_lim", T.DoubleType()),
    ("sp_lat", T.DoubleType()), ("sp_lon", T.DoubleType()), ("sp_n", T.IntegerType()),
    ("sp_alerted", T.BooleanType()), ("sp_below", T.IntegerType()), ("sp_noise", T.IntegerType()),
    # stop
    ("st_start", T.LongType()), ("st_last", T.LongType()), ("st_lat", T.DoubleType()),
    ("st_lon", T.DoubleType()), ("st_n", T.IntegerType()), ("st_alerted", T.BooleanType()),
    ("st_long_alerted", T.BooleanType()), ("st_kind", T.IntegerType()), ("st_thr", T.LongType()),
    # driving
    ("dr_start", T.LongType()), ("dr_last_move", T.LongType()), ("dr_lat", T.DoubleType()),
    ("dr_lon", T.DoubleType()), ("dr_n", T.IntegerType()), ("dr_alerted", T.BooleanType()),
    ("dr_max", T.DoubleType()),
    ("timed_out_once", T.BooleanType()),
]
STATE_SCHEMA = T.StructType([T.StructField(n, t) for n, t in STATE_FIELDS])
EMPTY_STATE = {n: (False if isinstance(t, T.BooleanType) else 0.0 if isinstance(t, T.DoubleType) else 0)
               for n, t in STATE_FIELDS}

# loại nơi dừng: -1 chưa có bảng tham chiếu, 0 nơi lạ, 1 điểm quen của xe, 2 điểm dừng chung
PLACE_NAMES = {-1: "no_reference", 0: "unknown_place", 1: "vehicle_place", 2: "public_place"}
LOCAL_UTC_OFFSET_S = 7 * 3600  # khớp spark.sql.session.timeZone = Asia/Ho_Chi_Minh


def make_detector(a, places=None):
    """places = {"veh": {vehicle_key: [(lat, lon, radius_km, p95_ms)]}, "pub": {h3_cell: p95_ms}, "res": int}
    hoặc None (chưa có bảng ref/stop_places_*)."""
    import math

    tol = a.speed_tolerance
    sp_min_ms = a.speeding_min_s * 1000
    sp_exit_n = a.speeding_exit_n
    chk_kmh, chk_ratio = a.speed_check_kmh, a.speed_check_ratio
    chk_gap_ms = a.speed_check_max_gap_s * 1000
    gap_ms = a.max_gap_s * 1000
    stop_v = a.stop_speed
    stop_r_km = a.stop_radius_m / 1000
    stop_min_ms = a.stop_min * 60000
    long_stop_ms = a.long_stop_min * 60000
    night_from, night_to = (int(x) for x in a.night_hours.split("-"))
    drive_ms = a.max_drive_h * 3600000
    rest_ms = a.rest_min * 60000
    short_timeout_ms = max(gap_ms, rest_ms) * 2
    long_timeout_ms = 12 * 3600000  # giữ stop tối đa 12h
    veh_places = places["veh"] if places else {}
    pub_places = places["pub"] if places else {}
    pub_res = places["res"] if places else 0

    def hav_km(lat1, lon1, lat2, lon2):
        p1, p2 = math.radians(lat1), math.radians(lat2)
        dp, dl = p2 - p1, math.radians(lon2 - lon1)
        h = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
        return 2 * 6371.0 * math.asin(min(1.0, math.sqrt(h)))

    def ev(key, etype, phase, sev, start, end, vmax, lim, lat, lon, n, reason=None):
        return (key, etype, phase, sev, int(start), int(end), (end - start) / 1000.0,
                float(vmax), None if lim is None else float(lim), float(lat), float(lon), int(n), reason)

    # ---- speeding
    def sp_severity(ex):
        # theo mức vượt so với giới hạn của đoạn đường (km/h)
        return "high" if ex >= 20 else ("medium" if ex >= 10 else "low")

    def is_noise(s, v, t, lat, lon, gap):
        # vận tốc báo về cao vọt so với vận tốc tính từ quãng đường -> nghi nhiễu.
        # Chỉ bắt chiều "cao hơn" vì SpeedMax có thể là vận tốc lớn nhất trong khoảng báo cáo.
        if chk_kmh <= 0 or not s["last_ms"] or gap <= 0 or gap > chk_gap_ms:
            return False
        v_calc = hav_km(s["last_lat"], s["last_lon"], lat, lon) / (gap / 3600000.0)
        return v - v_calc > chk_kmh and v > chk_ratio * v_calc

    def close_speeding(s, key, out):
        if s["sp_start"] and s["sp_alerted"]:
            out.append(ev(key, "speeding", "closed", sp_severity(s["sp_ex"]), s["sp_start"], s["sp_last"],
                          s["sp_max"], s["sp_lim"], s["sp_lat"], s["sp_lon"], s["sp_n"],
                          f"noise_skipped={s['sp_noise']}" if s["sp_noise"] else None))
        s.update(sp_start=0, sp_last=0, sp_max=0.0, sp_ex=0.0, sp_lim=0.0, sp_n=0, sp_alerted=False,
                 sp_below=0, sp_noise=0)

    def step_speeding(s, key, out, t, lat, lon, v, lim, gap):
        if gap > gap_ms:
            close_speeding(s, key, out)
        # hysteresis: vào đợt khi > lim + tol, ở lại khi > lim,
        # chỉ kết thúc sau sp_exit_n điểm liên tiếp <= lim (1 điểm nhiễu không cắt đợt)
        if v > lim + tol or (s["sp_start"] and v > lim):
            if is_noise(s, v, t, lat, lon, gap):
                if s["sp_start"]:  # chỉ đếm khi đang trong đợt, tránh dồn sang đợt sau
                    s["sp_noise"] += 1  # bỏ qua: không kéo dài, không cắt đợt
                return
            ex = v - lim
            if not s["sp_start"]:
                s.update(sp_start=t, sp_lat=lat, sp_lon=lon, sp_max=v, sp_ex=ex, sp_lim=lim, sp_n=0)
            if ex > s["sp_ex"]:
                s.update(sp_ex=ex, sp_lim=lim)
            s.update(sp_last=t, sp_max=max(s["sp_max"], v), sp_n=s["sp_n"] + 1, sp_below=0)
            if not s["sp_alerted"] and s["sp_n"] >= 2 and t - s["sp_start"] >= sp_min_ms:
                s["sp_alerted"] = True
                out.append(ev(key, "speeding", "alert", sp_severity(s["sp_ex"]), s["sp_start"], t,
                              s["sp_max"], s["sp_lim"], s["sp_lat"], s["sp_lon"], s["sp_n"]))
        elif s["sp_start"]:
            s["sp_below"] += 1
            if s["sp_below"] >= sp_exit_n:
                close_speeding(s, key, out)

    # ---- stop
    def classify_place(key, lat, lon):
        """-> (loại nơi dừng, ngưỡng thời gian để nâng cấp thành 'long')."""
        if places is None:
            return -1, long_stop_ms
        best = None
        for plat, plon, r_km, p95 in veh_places.get(key, ()):
            if hav_km(plat, plon, lat, lon) <= r_km:
                best = p95 if best is None else max(best, p95)
        if best is not None:
            return 1, max(long_stop_ms, best)  # ở điểm quen: chỉ báo khi lâu hơn thường lệ
        if pub_places:
            import h3
            c = h3.latlng_to_cell(lat, lon, pub_res)
            p95s = [pub_places[x] for x in h3.grid_disk(c, 1) if x in pub_places]
            if p95s:
                return 2, max(long_stop_ms, max(p95s))
        return 0, long_stop_ms

    def is_night(ms):
        h = ((ms // 1000 + LOCAL_UTC_OFFSET_S) // 3600) % 24
        return (h >= night_from or h < night_to) if night_from > night_to else night_from <= h < night_to

    def stop_reason(s, extra=None):
        r = [PLACE_NAMES[s["st_kind"]]]
        if s["st_kind"] == 0 and is_night(s["st_start"]):
            r.append("night")
        if extra:
            r.append(extra)
        return ",".join(r)

    def stop_severity(s, dur):
        if dur >= s["st_thr"]:
            return "long"
        return "anomalous" if s["st_kind"] == 0 else "normal"

    def close_stop(s, key, out):
        dur = s["st_last"] - s["st_start"]
        if s["st_start"] and dur >= stop_min_ms:
            if not s["st_alerted"]:
                kind, thr = classify_place(key, s["st_lat"], s["st_lon"])
                s.update(st_kind=kind, st_thr=thr)
            out.append(ev(key, "stop", "closed", stop_severity(s, dur), s["st_start"], s["st_last"], 0.0, None,
                          s["st_lat"], s["st_lon"], s["st_n"], stop_reason(s)))
        s.update(st_start=0, st_last=0, st_n=0, st_alerted=False, st_long_alerted=False, st_kind=0, st_thr=0)

    def step_stop(s, key, out, t, lat, lon, v):
        if v >= stop_v:
            close_stop(s, key, out)
            return
        if s["st_start"] and hav_km(s["st_lat"], s["st_lon"], lat, lon) > stop_r_km:
            close_stop(s, key, out)
        if not s["st_start"]:
            s.update(st_start=t, st_lat=lat, st_lon=lon, st_n=0)
        s.update(st_last=t, st_n=s["st_n"] + 1)
        dur = t - s["st_start"]
        if not s["st_alerted"] and dur >= stop_min_ms:
            kind, thr = classify_place(key, s["st_lat"], s["st_lon"])
            s.update(st_alerted=True, st_kind=kind, st_thr=thr)
            sev = stop_severity(s, dur)
            s["st_long_alerted"] = sev == "long"
            out.append(ev(key, "stop", "alert", sev, s["st_start"], t, 0.0, None,
                          s["st_lat"], s["st_lon"], s["st_n"], stop_reason(s)))
        elif s["st_alerted"] and not s["st_long_alerted"] and dur >= s["st_thr"]:
            # nâng cấp ngay khi đang đỗ, không chờ tới lúc xe chạy
            s["st_long_alerted"] = True
            extra = "over_usual_duration" if s["st_thr"] > long_stop_ms else "over_long_stop"
            out.append(ev(key, "stop", "escalate", "long", s["st_start"], t, 0.0, None,
                          s["st_lat"], s["st_lon"], s["st_n"], stop_reason(s, extra)))

    # ---- driving
    def close_driving(s, key, out):
        if s["dr_start"] and s["dr_alerted"]:
            out.append(ev(key, "continuous_driving", "closed", "violation", s["dr_start"], s["dr_last_move"],
                          s["dr_max"], None, s["dr_lat"], s["dr_lon"], s["dr_n"]))
        s.update(dr_start=0, dr_last_move=0, dr_n=0, dr_alerted=False, dr_max=0.0)

    def step_driving(s, key, out, t, lat, lon, v, gap):
        if v >= stop_v:
            if s["dr_start"] and gap >= rest_ms:  # mất tín hiệu lâu = nghỉ
                close_driving(s, key, out)
            if not s["dr_start"]:
                s.update(dr_start=t, dr_lat=lat, dr_lon=lon, dr_n=0, dr_max=0.0)
            s.update(dr_last_move=t, dr_n=s["dr_n"] + 1, dr_max=max(s["dr_max"], v))
            if not s["dr_alerted"] and t - s["dr_start"] >= drive_ms:
                s["dr_alerted"] = True
                out.append(ev(key, "continuous_driving", "alert", "violation", s["dr_start"], t,
                              s["dr_max"], None, lat, lon, s["dr_n"]))
        elif s["dr_start"] and t - s["dr_last_move"] >= rest_ms:
            close_driving(s, key, out)

    def detect(key_tuple, pdf_iter, state):
        key = int(key_tuple[0])
        s = dict(EMPTY_STATE)
        if state.exists:
            s.update(zip([n for n, _ in STATE_FIELDS], state.get))
        out = []

        if state.hasTimedOut:
            close_speeding(s, key, out)
            close_driving(s, key, out)
            if s["st_start"] and not s["timed_out_once"]:
                # đang đỗ thì chờ thêm
                s["timed_out_once"] = True
                state.update(tuple(s[n] for n, _ in STATE_FIELDS))
                state.setTimeoutTimestamp(max(s["last_ms"] + long_timeout_ms,
                                              state.getCurrentWatermarkMs() + 1))
            else:
                close_stop(s, key, out)
                state.remove()
            yield pd.DataFrame(out, columns=EVENT_SCHEMA.fieldNames())
            return

        pdf = pd.concat(list(pdf_iter), ignore_index=True).sort_values("gps_ms")
        for t, lat, lon, v, lim in zip(pdf["gps_ms"].to_numpy(), pdf["lat"].to_numpy(),
                                       pdf["lon"].to_numpy(), pdf["speed"].fillna(0).to_numpy(),
                                       pdf["limit"].to_numpy()):
            t = int(t)
            if s["last_ms"] and t <= s["last_ms"]:
                continue  # trùng / muộn
            gap = t - s["last_ms"] if s["last_ms"] else 0
            s["timed_out_once"] = False

            step_speeding(s, key, out, t, lat, lon, v, float(lim), gap)
            step_stop(s, key, out, t, lat, lon, v)
            step_driving(s, key, out, t, lat, lon, v, gap)

            s.update(last_ms=t, last_lat=lat, last_lon=lon)

        state.update(tuple(s[n] for n, _ in STATE_FIELDS))
        state.setTimeoutTimestamp(max(s["last_ms"] + short_timeout_ms, state.getCurrentWatermarkMs() + 1))
        yield pd.DataFrame(out, columns=EVENT_SCHEMA.fieldNames())

    return detect


def load_stop_places(spark, a):
    """Đọc ref/stop_places_* (do jobs/analytics/stop_places.py tạo) về driver. Không có thì trả None."""
    if not a.ref_root:
        return None
    try:
        veh_rows = (spark.read.format("delta").load(f"{a.ref_root}/stop_places_vehicle")
                    .select("vehicle_key", "lat", "lon", "radius_m", "p95_duration_min").collect())
        pub_rows = (spark.read.format("delta").load(f"{a.ref_root}/stop_places_public")
                    .select("h3_cell", "h3_res", "p95_duration_min").collect())
    except AnalysisException as e:
        print(f"[events] chưa có bảng điểm dừng tham chiếu ({str(e).splitlines()[0]}), "
              "mọi lần dừng sẽ có reason=no_reference", flush=True)
        return None
    veh = {}
    for r in veh_rows:
        veh.setdefault(int(r["vehicle_key"]), []).append(
            (r["lat"], r["lon"], r["radius_m"] / 1000.0, int(r["p95_duration_min"] * 60000)))
    pub = {r["h3_cell"]: int(r["p95_duration_min"] * 60000) for r in pub_rows}
    res = int(pub_rows[0]["h3_res"]) if pub_rows else 9
    print(f"[events] điểm dừng tham chiếu: {len(veh_rows):,} điểm quen của {len(veh):,} xe, "
          f"{len(pub):,} ô H3 điểm dừng chung", flush=True)
    return {"veh": veh, "pub": pub, "res": res}


def with_speed_limit(spark, pts, a):
    """Gắn cột limit cho từng điểm: tra ref/h3_speed_limit theo ô H3, không có thì dùng --speed-limit."""
    default = F.lit(float(a.speed_limit))
    if not a.speed_limit_ref:
        return pts.withColumn("limit", default)
    try:
        ref = spark.read.format("delta").load(a.speed_limit_ref)
        first = ref.select("h3_cell").first()
    except AnalysisException as e:
        print(f"[events] chưa có bảng giới hạn tốc độ ({str(e).splitlines()[0]}), "
              f"dùng chung {a.speed_limit} km/h", flush=True)
        return pts.withColumn("limit", default)
    if first is None:
        return pts.withColumn("limit", default)

    import h3
    # join bằng bigint (gọn hơn chuỗi); chấp nhận bảng ghi h3_cell dạng chuỗi hoặc số nguyên
    cell_col = F.col("h3_cell")
    if isinstance(ref.schema["h3_cell"].dataType, T.StringType):
        cell_col = F.conv(cell_col, 16, 10).cast("long")
    first_cell = first[0] if isinstance(first[0], str) else h3.int_to_str(first[0])
    res = h3.get_resolution(first_cell)
    # cache: bảng tĩnh được join ở mọi micro-batch, không đọc lại MinIO mỗi lần
    ref = (ref.select(cell_col.alias("h3_cell"), F.col("speed_limit").cast("double").alias("limit_ref"))
              .dropDuplicates(["h3_cell"]).cache())
    n_cells = ref.count()

    @F.pandas_udf("long")
    def to_cell(lat: pd.Series, lon: pd.Series) -> pd.Series:
        import h3 as _h3
        return pd.Series([_h3.str_to_int(_h3.latlng_to_cell(x, y, res)) for x, y in zip(lat, lon)])

    print(f"[events] giới hạn tốc độ theo {n_cells:,} ô H3 (res {res}) từ {a.speed_limit_ref}", flush=True)
    return (pts.withColumn("h3_cell", to_cell("lat", "lon"))
               .join(ref, "h3_cell", "left")
               .withColumn("limit", F.coalesce("limit_ref", default))
               .drop("h3_cell", "limit_ref"))


def start_events(spark, a):
    lake = a.lake
    pts = (valid_points(spark, a)
           .select("vehicle_key", "gps_time", "lat", "lon", "speed",
                   to_ms("gps_time").alias("gps_ms"))
           .withWatermark("gps_time", a.watermark))
    pts = with_speed_limit(spark, pts, a)
    # bảng tham chiếu đọc 1 lần lúc khởi động; cập nhật bảng thì phải chạy lại stream
    detector = make_detector(a, load_stop_places(spark, a))
    events = (pts.groupBy("vehicle_key")
              .applyInPandasWithState(detector, EVENT_SCHEMA, STATE_SCHEMA, "append",
                                      GroupStateTimeout.EventTimeTimeout)
              .withColumn("start_time", F.timestamp_millis("start_ms"))
              .withColumn("end_time", F.timestamp_millis("end_ms"))
              .withColumn("event_id", F.concat_ws("-", F.col("vehicle_key").cast("string"),
                                                  "event_type", F.col("start_ms").cast("string")))
              .withColumn("date", F.to_date("start_time")))

    def handle(batch, batch_id):
        batch = batch.persist(StorageLevel.MEMORY_AND_DISK)
        if batch.isEmpty():
            batch.unpersist()
            return
        (batch.drop("start_ms", "end_ms").withColumn("detected_at", F.current_timestamp())
              .write.format("delta").mode("append").option("mergeSchema", "true")  # cột reason mới
              .option("txnAppId", "stream-events").option("txnVersion", batch_id)
              .partitionBy("date").save(f"{lake}/gold/stream_events"))
        (batch.select(F.col("vehicle_key").cast("string").alias("key"),
                      F.to_json(F.struct("event_id", "vehicle_key", "event_type", "phase", "severity",
                                         "start_time", "end_time", "duration_s", "max_speed",
                                         "speed_limit", "lat", "lon", "reason")).alias("value"))
              .write.format("kafka").option("kafka.bootstrap.servers", a.bootstrap)
              .option("topic", a.alerts_topic).save())
        if a.es_url:
            docs = [r.asDict(recursive=True) for r in batch.select(
                F.concat_ws("-", "event_id", "phase").alias("doc_id"), "event_id",
                F.col("vehicle_key").cast("string").alias("vehicle_key"), "event_type", "phase", "severity",
                F.col("start_ms").alias("start_time"), F.col("end_ms").alias("end_time"),
                "duration_s", "max_speed", "speed_limit", "n_points", "reason",
                F.struct("lat", "lon").alias("location"),
                F.hour("start_time").alias("hour_of_day")).collect()]
            es_bulk(a.es_url, "gps-events", docs, "doc_id")
        print(f"[events] batch {batch_id}: {batch.count()} sự kiện", flush=True)
        batch.unpersist()

    return (events.writeStream.queryName("events")
            .foreachBatch(handle)
            .option("checkpointLocation", f"{a.checkpoint_root}/events")
            .trigger(processingTime=a.trigger)
            .start())


# ---- traffic
def start_traffic(spark, a):
    lake, g = a.lake, a.grid_deg
    pts = (valid_points(spark, a)
           .withWatermark("gps_time", a.watermark)
           .dropDuplicatesWithinWatermark(["vehicle_key", "gps_time"])
           .withColumn("cell_lat", (F.floor(F.col("lat") / g) + 0.5) * g)
           .withColumn("cell_lon", (F.floor(F.col("lon") / g) + 0.5) * g))
    agg = (pts.groupBy(F.window("gps_time", "5 minutes"), "cell_lat", "cell_lon")
              .agg(F.count("*").alias("n_points"),
                   F.approx_count_distinct("vehicle_key").alias("n_vehicles"),
                   F.avg("speed").alias("avg_speed"),
                   F.sum((F.col("speed") >= a.stop_speed).cast("int")).alias("n_moving_points"))
              .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                      F.format_string("%.3f_%.3f", "cell_lat", "cell_lon").alias("cell_id"),
                      F.round("cell_lat", 4).alias("lat"), F.round("cell_lon", 4).alias("lon"),
                      "n_points", "n_vehicles", "avg_speed", "n_moving_points"))

    def handle(batch, batch_id):
        batch = batch.persist(StorageLevel.MEMORY_AND_DISK)
        if batch.isEmpty():
            batch.unpersist()
            return
        (batch.withColumn("date", F.to_date("window_start"))
              .write.format("delta").mode("append")
              .option("txnAppId", "stream-traffic").option("txnVersion", batch_id)
              .partitionBy("date").save(f"{lake}/gold/stream_area_5m"))
        if a.es_url:
            docs = [r.asDict(recursive=True) for r in batch.select(
                F.concat_ws("-", "cell_id", to_ms("window_start").cast("string")).alias("doc_id"),
                "cell_id", to_ms("window_start").alias("window_start"),
                to_ms("window_end").alias("window_end"), F.struct("lat", "lon").alias("location"),
                "n_points", "n_vehicles", F.round("avg_speed", 1).alias("avg_speed"),
                "n_moving_points").collect()]
            es_bulk(a.es_url, "gps-traffic", docs, "doc_id")
        batch.unpersist()

    return (agg.writeStream.queryName("traffic").outputMode("append")
            .foreachBatch(handle)
            .option("checkpointLocation", f"{a.checkpoint_root}/traffic")
            .trigger(processingTime=a.trigger)
            .start())


def main():
    a = parse_args()
    a.es_url = a.es_url.rstrip("/") if a.es_url else ""
    spark = (SparkSession.builder.appName("gps-streaming")
             # không đổi sau lần chạy đầu (gắn checkpoint)
             .config("spark.sql.shuffle.partitions", "6")
             .config("spark.sql.streaming.stateStore.providerClass",
                     "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
             .config("spark.sql.streaming.metricsEnabled", "true")
             .config("spark.task.maxFailures", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    starters = {"points": start_points, "events": start_events, "traffic": start_traffic}
    wanted = [q.strip() for q in a.queries.split(",") if q.strip()]
    for q in wanted:
        if q not in starters:
            raise SystemExit(f"Truy vấn không hợp lệ: {q} (chọn trong {', '.join(starters)})")
        starters[q](spark, a)
        print(f"Đã bật truy vấn: {q}", flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
