"""OSM .pbf -> Parquet (đường + vùng đô thị) cho osm_speed_limit.py. Chạy bằng python3, không cần Spark.

    python3 /opt/jobs/ref/osm_extract.py --pbf /data/osm/vietnam-latest.osm.pbf --out /data/osm

Đầu ra:
  roads.parquet   1 dòng = 1 way có thẻ highway: road_id, highway, oneway, lanes, maxspeed (thô),
                  maxspeed_kmh, maxspeed_hgv (thô), maxspeed_hgv_kmh, maxspeed_zone, lats, lons
  urban.parquet   1 dòng = 1 way khép kín landuse=residential/commercial/retail: area_id, landuse, lats, lons
                  (chỉ way khép kín, bỏ multipolygon relation để chạy 1 lượt và ít RAM)
"""
import argparse
import os
import re
import time

import osmium
import pyarrow as pa
import pyarrow.parquet as pq

ROAD_CLASSES = {
    "motorway", "motorway_link", "trunk", "trunk_link", "primary", "primary_link",
    "secondary", "secondary_link", "tertiary", "tertiary_link", "unclassified",
    "residential", "living_street", "service",
}
URBAN_LANDUSE = {"residential", "commercial", "retail"}

ROAD_SCHEMA = pa.schema([
    ("road_id", pa.int64()), ("highway", pa.string()), ("oneway", pa.bool_()), ("lanes", pa.int32()),
    ("maxspeed", pa.string()), ("maxspeed_kmh", pa.float64()),
    ("maxspeed_hgv", pa.string()), ("maxspeed_hgv_kmh", pa.float64()), ("maxspeed_zone", pa.string()),
    ("lats", pa.list_(pa.float64())), ("lons", pa.list_(pa.float64())),
])
URBAN_SCHEMA = pa.schema([
    ("area_id", pa.int64()), ("landuse", pa.string()),
    ("lats", pa.list_(pa.float64())), ("lons", pa.list_(pa.float64())),
])

NUM = re.compile(r"\d+(?:\.\d+)?")
ZONE = re.compile(r"^VN:(urban|rural|motorway)", re.I)


def parse_speed(s):
    """'50' / '50 mph' / '60;80' / 'VN:urban' / 'none' -> km/h hoặc None.
    Nhiều giá trị thì lấy lớn nhất (thà bỏ sót còn hơn báo nhầm)."""
    if not s:
        return None
    vals = [float(x) for x in NUM.findall(s)]
    if not vals:
        return None
    v = max(vals) * (1.609 if "mph" in s.lower() else 1.0)
    return v if 5 <= v <= 130 else None


def parse_lanes(s):
    if not s:
        return None
    m = NUM.search(s)
    return int(float(m.group())) if m else None


class Buffer:
    def __init__(self, path, schema, flush_every=100_000):
        self.writer = pq.ParquetWriter(path, schema, compression="zstd")
        self.schema, self.rows, self.flush_every, self.n = schema, [], flush_every, 0

    def add(self, row):
        self.rows.append(row)
        if len(self.rows) >= self.flush_every:
            self.flush()

    def flush(self):
        if self.rows:
            cols = list(zip(*self.rows))
            self.writer.write_table(pa.table(
                {f.name: pa.array(c, type=f.type) for f, c in zip(self.schema, cols)}, schema=self.schema))
            self.n += len(self.rows)
            self.rows = []

    def close(self):
        self.flush()
        self.writer.close()


class Handler(osmium.SimpleHandler):
    def __init__(self, roads, urban):
        super().__init__()
        self.roads, self.urban, self.bad = roads, urban, 0

    def way(self, w):
        tags = w.tags
        hw, lu = tags.get("highway"), tags.get("landuse")
        if hw not in ROAD_CLASSES and lu not in URBAN_LANDUSE:
            return
        try:
            lats = [n.lat for n in w.nodes]
            lons = [n.lon for n in w.nodes]
        except osmium.InvalidLocationError:
            self.bad += 1
            return
        if len(lats) < 2:
            return
        if hw in ROAD_CLASSES:
            ms = tags.get("maxspeed") or tags.get("maxspeed:forward") or tags.get("maxspeed:backward")
            hgv = tags.get("maxspeed:hgv") or tags.get("maxspeed:hgv:forward")
            zone = ZONE.match(ms or "")
            self.roads.add((
                w.id, hw, tags.get("oneway") in ("yes", "1", "-1", "true") or hw == "motorway",
                parse_lanes(tags.get("lanes")), ms, parse_speed(ms), hgv, parse_speed(hgv),
                zone.group(1).lower() if zone else None, lats, lons))
        if lu in URBAN_LANDUSE and w.is_closed() and len(lats) >= 4:
            self.urban.add((w.id, lu, lats, lons))


def main():
    ap = argparse.ArgumentParser(description="OSM pbf -> roads.parquet, urban.parquet")
    ap.add_argument("--pbf", default="/data/osm/vietnam-latest.osm.pbf")
    ap.add_argument("--out", default="/data/osm")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)

    t0 = time.time()
    roads = Buffer(os.path.join(a.out, "roads.parquet"), ROAD_SCHEMA)
    urban = Buffer(os.path.join(a.out, "urban.parquet"), URBAN_SCHEMA)
    h = Handler(roads, urban)
    # locations=True: giữ toạ độ node để dựng hình học của way; flex_mem tự chọn chỉ mục hợp kích thước file
    h.apply_file(a.pbf, locations=True, idx="flex_mem")
    roads.close()
    urban.close()
    print("=" * 60)
    print(f"OSM EXTRACT ({a.pbf})")
    print(f"  Đường (way highway)        : {roads.n:,}")
    print(f"  Vùng đô thị (way landuse)  : {urban.n:,}")
    print(f"  Way thiếu toạ độ node, bỏ  : {h.bad:,}")
    print(f"  Thời gian                  : {time.time() - t0:,.0f} s")
    print("=" * 60)


if __name__ == "__main__":
    main()
