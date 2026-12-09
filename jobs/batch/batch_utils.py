"""Tiện ích dùng chung cho các job Spark Batch (lọc ngày, ghi Delta, đẩy Elasticsearch, nạp GraphFrames)."""
import glob
import json
import os
import sys
import urllib.error
import urllib.request
from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def add_date_args(ap):
    ap.add_argument("--date", help="YYYY-MM-DD: xử lý 1 ngày (bỏ trống cả 3 tham số ngày = toàn bộ)")
    ap.add_argument("--date-from", help="YYYY-MM-DD: ngày đầu của khoảng")
    ap.add_argument("--date-to", help="YYYY-MM-DD: ngày cuối của khoảng (tính cả ngày này)")
    return ap


def resolve_date_range(args):
    if args.date:
        d = date.fromisoformat(args.date)
        return d, d
    if args.date_from or args.date_to:
        if not (args.date_from and args.date_to):
            raise SystemExit("Cần truyền cả --date-from và --date-to")
        d_from = date.fromisoformat(args.date_from)
        d_to = date.fromisoformat(args.date_to)
        if d_from > d_to:
            raise SystemExit("--date-from phải <= --date-to")
        return d_from, d_to
    return None, None


def filter_by_date(df: DataFrame, d_from, d_to, col: str = "date") -> DataFrame:
    if d_from and d_to:
        return df.where(F.col(col).between(F.lit(d_from), F.lit(d_to)))
    return df


def ensure_graphframes_on_path():
    """Đưa file graphframes*.jar trong $SPARK_HOME/jars vào sys.path để import graphframes."""
    try:
        import graphframes  # noqa: F401
        return
    except ImportError:
        pass
    spark_home = os.environ.get("SPARK_HOME", "")
    candidates = []
    if spark_home:
        candidates.extend(glob.glob(os.path.join(spark_home, "jars", "graphframes*.jar")))
    candidates.extend(glob.glob("/opt/spark*/jars/graphframes*.jar"))
    for jar in candidates:
        if jar not in sys.path:
            sys.path.insert(0, jar)
    try:
        import graphframes  # noqa: F401
    except ImportError as e:
        raise SystemExit(
            "Không tìm thấy thư viện GraphFrames. Hãy chạy lại download_jars.sh hoặc truyền "
            "--packages graphframes:graphframes:0.8.3-spark3.5-s_2.12 khi spark-submit."
        ) from e


def es_bulk(es_url: str, index: str, docs: list, id_field: str, chunk_size: int = 2000) -> int:
    """Đẩy danh sách dict vào Elasticsearch qua _bulk API. Lỗi ES chỉ log, không làm fail job batch."""
    if not es_url or not docs:
        return 0
    es_url = es_url.rstrip("/")
    ok = 0
    for i in range(0, len(docs), chunk_size):
        lines = []
        for d in docs[i:i + chunk_size]:
            lines.append(json.dumps({"index": {"_index": index, "_id": str(d[id_field])}}))
            lines.append(json.dumps(d, ensure_ascii=False, default=str))
        payload = ("\n".join(lines) + "\n").encode("utf-8")
        req = urllib.request.Request(
            f"{es_url}/_bulk",
            data=payload,
            headers={"Content-Type": "application/x-ndjson"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                res = json.loads(r.read())
            ok += sum(1 for it in res.get("items", []) if it.get("index", {}).get("status", 500) < 300)
        except (urllib.error.URLError, OSError, ValueError) as e:
            print(f"[ES] bỏ qua ghi {index} (batch {i}): {e}", flush=True)
            return ok
    return ok
