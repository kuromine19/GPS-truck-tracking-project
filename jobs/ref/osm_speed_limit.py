"""roads.parquet + urban.parquet (từ osm_extract.py) -> ref/roads, ref/h3_speed_limit.

    spark-submit /opt/jobs/ref/osm_speed_limit.py
    spark-submit /opt/jobs/ref/osm_speed_limit.py --check-date 2022-07-05   # thêm báo cáo độ phủ trên Silver

Giới hạn cho từng đoạn, ưu tiên:
  1. maxspeed:hgv của OSM                         -> limit_source = osm_hgv
  2. maxspeed của OSM, không vượt mức tối đa của loại xe -> osm
  3. mặc định theo loại đường / khu đông dân cư     -> default
"Khu đông dân cư", ưu tiên: thẻ maxspeed=VN:urban / VN:rural -> đường residential / living_street
-> ô H3 res 9 giao với landuse=residential/commercial/retail.

MỨC MẶC ĐỊNH LẤY THEO THÔNG TƯ 38/2024/TT-BGTVT. CẦN ĐỐI CHIẾU LẠI VĂN BẢN TRƯỚC KHI ĐƯA VÀO BÁO CÁO.
"""
import argparse
import math

import pandas as pd
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

# km/h. urban/rural x dual (đường đôi, một chiều >= 2 làn) / single (hai chiều, một chiều 1 làn)
DEFAULTS = {
    # ô tô tải > 3,5 tấn (trừ xi téc, chuyên dùng)
    "truck": {"urban_dual": 60, "urban_single": 50, "rural_dual": 80, "rural_single": 70},
    # xi téc, ô tô kéo rơ moóc / sơ mi rơ moóc
    "trailer": {"urban_dual": 60, "urban_single": 50, "rural_dual": 70, "rural_single": 60},
    # xe con, tải <= 3,5 tấn
    "car": {"urban_dual": 60, "urban_single": 50, "rural_dual": 90, "rural_single": 80},
}
MAJOR = ["motorway", "trunk", "primary"]
LINKS = ["motorway_link", "trunk_link", "primary_link", "secondary_link", "tertiary_link"]
URBAN_CLASSES = ["residential", "living_street"]  # luôn tính là trong khu đông dân cư


def parse_args():
    ap = argparse.ArgumentParser(description="OSM -> ref/roads, ref/h3_speed_limit")
    ap.add_argument("--osm-dir", default="/data/osm", help="thư mục chứa roads.parquet, urban.parquet "
                                                           "(phải mount chung cho mọi container Spark)")
    ap.add_argument("--lake", default="s3a://gps")
    ap.add_argument("--vehicle-class", default="truck", choices=sorted(DEFAULTS))
    ap.add_argument("--motorway-limit", type=float, default=90,
                    help="cao tốc: giới hạn mặc định và mức trần cho loại xe này (theo biển báo, thường 80-100)")
    ap.add_argument("--link-limit", type=float, default=60, help="nhánh nối (ramp)")
    ap.add_argument("--h3-res", type=int, default=10, help="res 10 ~ cạnh 75 m")
    ap.add_argument("--urban-res", type=int, default=9)
    ap.add_argument("--step-m", type=float, default=25, help="bước lấy mẫu dọc đường (< nửa cạnh ô)")
    ap.add_argument("--classes", default="", help="chỉ lấy các loại highway này, phân tách bằng dấu phẩy")
    ap.add_argument("--bbox", default="", help="lat_min,lon_min,lat_max,lon_max (tuỳ chọn, để thu nhỏ bảng)")
    ap.add_argument("--check-date", default="", help="YYYY-MM-DD: đo độ phủ trên silver/points ngày này")
    return ap.parse_args()


def make_densify(step_m, res, urban_res):
    def densify(it):
        import h3
        for pdf in it:
            out_id, out_cell, out_parent = [], [], []
            for rid, lats, lons in zip(pdf["road_id"], pdf["lats"], pdf["lons"]):
                cells = set()
                for i in range(len(lats) - 1):
                    la1, lo1, la2, lo2 = lats[i], lons[i], lats[i + 1], lons[i + 1]
                    # khoảng cách xấp xỉ phẳng, đủ chính xác cho đoạn ngắn
                    dx = math.radians(lo2 - lo1) * math.cos(math.radians((la1 + la2) / 2)) * 6371000
                    dy = math.radians(la2 - la1) * 6371000
                    n = max(1, int(math.ceil(math.hypot(dx, dy) / step_m)))
                    for k in range(n + 1):
                        f = k / n
                        cells.add(h3.latlng_to_cell(la1 + f * (la2 - la1), lo1 + f * (lo2 - lo1), res))
                for c in cells:
                    out_id.append(rid)
                    out_cell.append(h3.str_to_int(c))
                    out_parent.append(h3.str_to_int(h3.cell_to_parent(c, urban_res)))
            yield pd.DataFrame({"road_id": out_id, "h3_cell": out_cell, "cell_u": out_parent})
    return densify


def make_polyfill(res):
    def polyfill(it):
        import h3
        for pdf in it:
            out = []
            for lats, lons in zip(pdf["lats"], pdf["lons"]):
                ring = list(zip(lats, lons))
                try:
                    cells = h3.polygon_to_cells(h3.LatLngPoly(ring), res)
                except Exception:  # noqa: BLE001 - polygon lỗi hình học thì bỏ qua
                    cells = []
                if not cells:  # vùng nhỏ hơn 1 ô: lấy ô chứa tâm
                    cells = [h3.latlng_to_cell(sum(lats) / len(lats), sum(lons) / len(lons), res)]
                out.extend(h3.str_to_int(c) for c in cells)
            yield pd.DataFrame({"cell_u": out})
    return polyfill


def limit_cols(a, urban_col):
    """-> (speed_limit, limit_source, urban) cho mỗi đoạn. urban_col: ô/đoạn giao vùng landuse đô thị."""
    d = DEFAULTS[a.vehicle_class]
    hw = F.col("highway")
    lanes = F.coalesce(F.col("lanes"), F.lit(0))
    # đường đôi: way một chiều (OSM vẽ mỗi chiều 1 way) có >= 2 làn hoặc là đường lớn; hoặc 2 chiều >= 4 làn
    dual = (F.col("oneway") & ((lanes >= 2) | hw.isin(MAJOR))) | (lanes >= 4)
    # khu đông dân cư, ưu tiên: thẻ maxspeed=VN:urban/rural -> loại đường residential/living_street
    # (theo định nghĩa OSM là đường trong khu dân cư; landuse ở VN vẽ rất thiếu) -> vùng landuse
    urban = (F.when(F.col("maxspeed_zone") == "urban", True)
              .when(F.col("maxspeed_zone").isin("rural", "motorway"), False)
              .when(hw.isin(URBAN_CLASSES), True)
              .otherwise(urban_col))
    default = (F.when(hw == "motorway", F.lit(a.motorway_limit))
                .when(hw.isin(LINKS), F.lit(a.link_limit))
                .when(urban & dual, F.lit(d["urban_dual"]))
                .when(urban, F.lit(d["urban_single"]))
                .when(dual, F.lit(d["rural_dual"]))
                .otherwise(F.lit(d["rural_single"])))
    # maxspeed thường ghi cho xe con -> không cho vượt mức tối đa của loại xe
    cap = F.when(hw == "motorway", F.lit(a.motorway_limit)).otherwise(F.lit(d["rural_dual"]))
    limit = (F.when(F.col("maxspeed_hgv_kmh").isNotNull(), F.col("maxspeed_hgv_kmh"))
              .when(F.col("maxspeed_kmh").isNotNull(), F.least(F.col("maxspeed_kmh"), cap))
              .otherwise(default).cast("double"))
    source = (F.when(F.col("maxspeed_hgv_kmh").isNotNull(), "osm_hgv")
               .when(F.col("maxspeed_kmh").isNotNull(), "osm")
               .otherwise("default"))
    return limit, source, urban


def main():
    a = parse_args()
    spark = SparkSession.builder.appName("ref-osm-speed-limit").getOrCreate()

    roads = spark.read.parquet(f"file://{a.osm_dir}/roads.parquet")
    urban_areas = spark.read.parquet(f"file://{a.osm_dir}/urban.parquet")
    if a.classes:
        roads = roads.where(F.col("highway").isin([c.strip() for c in a.classes.split(",")]))
    if a.bbox:
        la0, lo0, la1, lo1 = (float(x) for x in a.bbox.split(","))
        inside = lambda df: df.where(  # noqa: E731
            F.exists("lats", lambda x: x.between(la0, la1)) & F.exists("lons", lambda x: x.between(lo0, lo1)))
        roads, urban_areas = inside(roads), inside(urban_areas)
    roads = roads.repartition(64, "road_id").cache()

    # 1. ô đô thị (res 9)
    urban_cells = (urban_areas.select("lats", "lons")
                   .mapInPandas(make_polyfill(a.urban_res), "cell_u long").distinct()
                   .withColumn("urban", F.lit(True)))

    # 2. rải đường lên ô H3
    road_cells = (roads.select("road_id", "lats", "lons")
                  .mapInPandas(make_densify(a.step_m, a.h3_res, a.urban_res),
                               "road_id long, h3_cell long, cell_u long")
                  .join(F.broadcast(urban_cells), "cell_u", "left")
                  .withColumn("urban", F.coalesce("urban", F.lit(False)))
                  .join(roads.drop("lats", "lons"), "road_id")
                  .cache())

    # 3. ô -> giới hạn: nhiều đường qua 1 ô thì lấy giới hạn LỚN NHẤT (tránh báo nhầm khi đi đường lớn
    #    chạy cạnh đường nhỏ)
    limit, source, urban = limit_cols(a, F.col("urban"))
    w = Window.partitionBy("h3_cell").orderBy(F.col("speed_limit").desc(), F.col("road_id"))
    cells = (road_cells.withColumn("speed_limit", limit).withColumn("limit_source", source)
             .withColumn("urban", urban)
             .withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
             .select("h3_cell", F.lit(a.h3_res).alias("h3_res"), "speed_limit", "road_id", "highway",
                     "limit_source", "urban"))
    write_ref(cells, f"{a.lake}/ref/h3_speed_limit")

    # 4. ref/roads (theo frame): khu đông dân cư nếu >= 50% số ô của đoạn nằm trong vùng đô thị
    urban_share = road_cells.groupBy("road_id").agg(F.avg(F.col("urban").cast("double")).alias("urban_share"))
    limit_r, source_r, _ = limit_cols(a, F.col("urban_share") >= 0.5)
    road_tbl = (roads.join(urban_share, "road_id", "left")
                .withColumn("urban_share", F.coalesce("urban_share", F.lit(0.0)))
                .withColumn("speed_limit", limit_r).withColumn("limit_source", source_r)
                .withColumn("geometry_wkt", F.concat(F.lit("LINESTRING("), F.array_join(
                    F.transform(F.arrays_zip("lons", "lats"),
                                lambda p: F.concat_ws(" ", p["lons"].cast("string"), p["lats"].cast("string"))),
                    ", "), F.lit(")")))
                .withColumn("bearing", bearing_col())
                .select("road_id", "highway", "maxspeed", "maxspeed_hgv", "speed_limit", "limit_source",
                        "geometry_wkt", "bearing", "oneway", "lanes", "urban_share"))
    write_ref(road_tbl, f"{a.lake}/ref/roads")

    report(spark, a)
    spark.stop()


def bearing_col():
    # hướng từ điểm đầu tới điểm cuối, 0 = Bắc, theo chiều kim đồng hồ
    la1, lo1 = F.radians(F.element_at("lats", 1)), F.radians(F.element_at("lons", 1))
    la2, lo2 = F.radians(F.element_at("lats", -1)), F.radians(F.element_at("lons", -1))
    y = F.sin(lo2 - lo1) * F.cos(la2)
    x = F.cos(la1) * F.sin(la2) - F.sin(la1) * F.cos(la2) * F.cos(lo2 - lo1)
    return F.round((F.degrees(F.atan2(y, x)) + 360) % 360, 1)


def write_ref(df, path):
    (df.write.format("delta").mode("overwrite").option("partitionOverwriteMode", "static")
       .option("overwriteSchema", "true").save(path))


def report(spark, a):
    cells = spark.read.format("delta").load(f"{a.lake}/ref/h3_speed_limit")
    roads = spark.read.format("delta").load(f"{a.lake}/ref/roads")
    print("=" * 60)
    print(f"OSM SPEED LIMIT (xe: {a.vehicle_class}, H3 res {a.h3_res})")
    print(f"  Đoạn đường                 : {roads.count():,}")
    print(f"  Ô H3                       : {cells.count():,}")
    for r in cells.groupBy("limit_source").count().orderBy("limit_source").collect():
        print(f"  Ô theo nguồn {r['limit_source']:<13}: {r['count']:,}")
    for r in cells.groupBy("urban").count().orderBy("urban").collect():
        print(f"  Ô {'trong' if r['urban'] else 'ngoài'} khu đông dân cư   : {r['count']:,}")
    for r in cells.groupBy("speed_limit").count().orderBy("speed_limit").collect():
        print(f"  Ô giới hạn {r['speed_limit']:>5.0f} km/h      : {r['count']:,}")

    if a.check_date:
        res = a.h3_res

        @F.pandas_udf("long")
        def to_cell(lat: pd.Series, lon: pd.Series) -> pd.Series:
            import h3
            return pd.Series([h3.str_to_int(h3.latlng_to_cell(x, y, res)) for x, y in zip(lat, lon)])

        pts = (spark.read.format("delta").load(f"{a.lake}/silver/points")
               .where((F.col("date") == a.check_date) & (F.col("speed") >= 3))
               .select("lat", "lon", "speed")
               .withColumn("h3_cell", to_cell("lat", "lon"))
               .join(cells.select("h3_cell", "speed_limit"), "h3_cell", "left")
               .agg(F.count("*").alias("n"), F.count("speed_limit").alias("hit"),
                    F.sum((F.col("speed") > 85).cast("int")).alias("over_flat"),
                    F.sum((F.col("speed") > F.coalesce("speed_limit", F.lit(80.0)) + 5).cast("int"))
                     .alias("over_ref"))
               .first())
        n = pts["n"] or 1
        print(f"  --- Silver {a.check_date}, điểm đang chạy (speed >= 3): {pts['n']:,}")
        print(f"  Khớp được ô đường          : {pts['hit']:,} ({pts['hit'] / n:.1%})")
        print(f"  Vượt (ngưỡng chung 80+5)   : {pts['over_flat']:,} ({pts['over_flat'] / n:.2%})")
        print(f"  Vượt (giới hạn theo ô + 5) : {pts['over_ref']:,} ({pts['over_ref'] / n:.2%})")
    print("=" * 60)


if __name__ == "__main__":
    main()
