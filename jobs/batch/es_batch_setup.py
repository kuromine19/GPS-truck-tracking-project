"""Tạo index Elasticsearch + data view Kibana (kèm nhãn hiển thị thân thiện, định dạng số/phần trăm và mô tả trường) cho phần Batch.

    python3 /opt/jobs/batch/es_batch_setup.py
    python3 /opt/jobs/batch/es_batch_setup.py --recreate   # XOÁ index cũ rồi tạo lại
"""
import argparse
import json
import os
import urllib.error
import urllib.request

DATE = {"type": "date", "format": "epoch_millis||strict_date_optional_time"}
KW = {"type": "keyword"}
FLT = {"type": "float"}
INT = {"type": "integer"}
GEO = {"type": "geo_point"}

INDICES = {
    "gps-batch-heatmap": {
        "doc_id": KW, "date": KW, "slot_time": DATE,
        "geohash": KW, "precision": INT, "hour_of_day": INT, "time_slot": KW,
        "location": GEO,
        "n_points": INT, "n_vehicles": INT, "n_moving_vehicles": INT, "n_moving_points": INT,
        "avg_speed": FLT, "avg_moving_speed": FLT, "p50_speed": FLT, "p90_speed": FLT,
        "congestion_ratio": FLT, "sample_address": {"type": "text", "fields": {"raw": KW}},
    },
    "gps-batch-stop-clusters": {
        "cluster_id": KW, "location": GEO, "geohash6": KW, "radius_p90_m": FLT,
        "stop_type": KW, "n_visits": INT, "n_vehicles": INT,
        "avg_duration_min": FLT, "median_duration_min": FLT, "total_duration_h": FLT,
        "top_address": {"type": "text", "fields": {"raw": KW}}, "method": KW,
    },
    "gps-batch-pagerank-nodes": {
        "doc_id": KW, "node_id": KW, "node_type": KW, "rank": INT,
        "pagerank": FLT, "pagerank_norm": FLT,
        "in_degree": INT, "out_degree": INT, "weighted_in_degree": INT, "weighted_out_degree": INT,
        "location": GEO, "label": KW,
        "top_address": {"type": "text", "fields": {"raw": KW}},
    },
    "gps-batch-pagerank-edges": {
        "doc_id": KW, "src": KW, "dst": KW, "node_type": KW,
        "weight": INT, "n_trips": INT, "n_vehicles": INT,
        "avg_duration_min": FLT, "avg_dist_km": FLT,
        "src_location": GEO, "dst_location": GEO,
        "src_address": {"type": "text", "fields": {"raw": KW}},
        "dst_address": {"type": "text", "fields": {"raw": KW}},
    },
}

TIME_FIELD = {"gps-batch-heatmap": "slot_time"}

# Bảng ánh xạ nhãn hiển thị chuẩn hoá (không thay đổi dữ liệu gốc trong ES)
STOP_TYPE_LOOKUP = {
    "id": "static_lookup",
    "params": {
        "lookupEntries": [
            {"key": "hub_lon", "value": "Mật độ cao & dừng lâu (≥10 xe, TB ≥60p)"},
            {"key": "bai_do_dai", "value": "Dừng kéo dài (TB ≥180p, <10 xe)"},
            {"key": "diem_giao_nhan", "value": "Nhiều xe dừng ngắn/TB (≥5 xe)"},
            {"key": "diem_dung_pho_bien", "value": "Cụm dừng quy mô nhỏ (2–4 xe)"},
        ],
        "unknownKeyValue": "Khác",
    },
}

NODE_LABEL_LOOKUP = {
    "id": "static_lookup",
    "params": {
        "lookupEntries": [
            {"key": "hub_lon", "value": "Cụm mật độ cao & dừng lâu"},
            {"key": "bai_do_dai", "value": "Cụm dừng kéo dài"},
            {"key": "diem_giao_nhan", "value": "Cụm nhiều xe dừng ngắn/TB"},
            {"key": "diem_dung_pho_bien", "value": "Cụm dừng quy mô nhỏ"},
            {"key": "geohash_5", "value": "Ô lưới Geohash5 (~4,9 km)"},
            {"key": "geohash_6", "value": "Ô lưới Geohash6 (~1,2 km)"},
        ],
        "unknownKeyValue": "Khác",
    },
}

NODE_TYPE_LOOKUP = {
    "id": "static_lookup",
    "params": {
        "lookupEntries": [
            {"key": "cluster", "value": "Cụm điểm dừng (BT2)"},
            {"key": "geohash", "value": "Ô lưới Geohash5 (~4,9 km)"},
        ],
        "unknownKeyValue": "Khác",
    },
}

TIME_SLOT_LOOKUP = {
    "id": "static_lookup",
    "params": {
        "lookupEntries": [
            {"key": "00-05_Dem", "value": "00h–05h (Đêm)"},
            {"key": "06-08_CaoDiemSang", "value": "06h–08h (Sáng sớm)"},
            {"key": "09-11_Sang", "value": "09h–11h (Buổi sáng)"},
            {"key": "12-13_Trua", "value": "12h–13h (Buổi trưa)"},
            {"key": "14-16_Chieu", "value": "14h–16h (Buổi chiều)"},
            {"key": "17-19_CaoDiemChieu", "value": "17h–19h (Chiều tối)"},
            {"key": "20-23_Toi", "value": "20h–23h (Buổi tối)"},
        ],
        "unknownKeyValue": "Khác",
    },
}

METHOD_LOOKUP = {
    "id": "static_lookup",
    "params": {
        "lookupEntries": [
            {"key": "dbscan", "value": "DBSCAN (Haversine)"},
            {"key": "kmeans", "value": "K-Means (Spark MLlib)"},
        ],
        "unknownKeyValue": "Khác",
    },
}

INT_FMT = {"id": "number", "params": {"pattern": "0,0"}}
DEC1_FMT = {"id": "number", "params": {"pattern": "0,0.0"}}
DEC2_FMT = {"id": "number", "params": {"pattern": "0,0.00"}}
PR_FMT = {"id": "number", "params": {"pattern": "0.000"}}
PCT1_FMT = {"id": "percent", "params": {"pattern": "0.0%"}}
PCT2_FMT = {"id": "percent", "params": {"pattern": "0.00%"}}

DATA_VIEW_META = {
    "gps-batch-heatmap": {
        "formats": {
            "hour_of_day": INT_FMT,
            "precision": INT_FMT,
            "n_points": INT_FMT,
            "n_vehicles": INT_FMT,
            "n_moving_vehicles": INT_FMT,
            "n_moving_points": INT_FMT,
            "avg_speed": DEC1_FMT,
            "avg_moving_speed": DEC1_FMT,
            "p50_speed": DEC1_FMT,
            "p90_speed": DEC1_FMT,
            "congestion_ratio": PCT1_FMT,
            "time_slot": TIME_SLOT_LOOKUP,
        },
        "attrs": {
            "date": {"customLabel": "Ngày (giờ VN)", "description": "Ngày ghi nhận theo múi giờ Việt Nam (Asia/Ho_Chi_Minh)."},
            "slot_time": {"customLabel": "Mốc thời gian (1 giờ)", "description": "Thời điểm đầu mỗi khung 1 giờ (HH:00) theo giờ Việt Nam."},
            "hour_of_day": {"customLabel": "Giờ trong ngày (0–23)", "description": "Giờ trong ngày theo giờ Việt Nam (0 = 00h00–00h59, ..., 23 = 23h00–23h59)."},
            "time_slot": {"customLabel": "Khung giờ", "description": "Nhóm khung giờ trong ngày gộp từ hour_of_day."},
            "geohash": {"customLabel": "Mã ô Geohash6", "description": "Mã ô lưới không gian Geohash độ dài 6 (Apache Sedona ST_GeoHash, kích thước ~1,22 km × 0,61 km)."},
            "precision": {"customLabel": "Độ chính xác Geohash", "description": "Độ dài ký tự mã Geohash (6 ≈ 1,22 km × 0,61 km)."},
            "location": {"customLabel": "Tọa độ tâm ô (lat, lon)", "description": "Tọa độ tâm ô Geohash giải mã từ ST_PointFromGeoHash(geohash)."},
            "n_points": {"customLabel": "Số bản ghi GPS", "description": "Tổng số điểm GPS ghi nhận trong ô và khung giờ (một xe có thể phát nhiều điểm trong 1 giờ)."},
            "n_vehicles": {"customLabel": "Số xe duy nhất", "description": "Số phương tiện duy nhất (countDistinct vehicle_key) xuất hiện trong ô và khung giờ (gồm cả xe dừng và xe chạy)."},
            "n_moving_vehicles": {"customLabel": "Số xe đang chạy", "description": "Số phương tiện duy nhất có ít nhất 1 điểm đạt tốc độ ≥ 3 km/h trong ô và khung giờ."},
            "n_moving_points": {"customLabel": "Số bản ghi đang chạy", "description": "Số bản ghi GPS có tốc độ ≥ 3 km/h trong ô và khung giờ."},
            "avg_speed": {"customLabel": "Tốc độ TB toàn bộ (km/h)", "description": "Trung bình cộng tốc độ của mọi bản ghi GPS trong ô và khung giờ (bao gồm cả xe dừng có speed = 0)."},
            "avg_moving_speed": {"customLabel": "Tốc độ TB khi chạy (km/h)", "description": "Trung bình cộng tốc độ chỉ tính các điểm có speed ≥ 3 km/h. Giá trị trống (null) khi toàn bộ xe trong ô đứng yên suốt khung giờ."},
            "p50_speed": {"customLabel": "Tốc độ trung vị p50 (km/h)", "description": "Phân vị 50% tốc độ của các bản ghi GPS trong ô và khung giờ."},
            "p90_speed": {"customLabel": "Tốc độ p90 (km/h)", "description": "Phân vị 90% tốc độ của các bản ghi GPS trong ô và khung giờ."},
            "congestion_ratio": {"customLabel": "Tỉ lệ di chuyển chậm (<15 km/h)", "description": "Tỉ lệ số điểm có 3 ≤ speed < 15 km/h trên tổng số điểm đang chạy (speed ≥ 3 km/h). Chỉ phản ánh tốc độ thấp, không tự đồng nghĩa ùn tắc giao thông."},
            "sample_address": {"customLabel": "Địa chỉ đại diện (từ GPS)", "description": "Địa chỉ đầu tiên không rỗng trích từ trường Note.Address của thiết bị GPS trong ô; trống khi thiết bị không gửi địa chỉ."},
            "sample_address.raw": {"customLabel": "Địa chỉ đại diện (từ GPS)", "description": "Chuỗi địa chỉ nguyên gốc dạng keyword để tổng hợp/lọc."},
        },
    },
    "gps-batch-stop-clusters": {
        "formats": {
            "n_vehicles": INT_FMT,
            "n_visits": INT_FMT,
            "avg_duration_min": DEC1_FMT,
            "median_duration_min": DEC1_FMT,
            "total_duration_h": DEC1_FMT,
            "radius_p90_m": DEC1_FMT,
            "stop_type": STOP_TYPE_LOOKUP,
            "method": METHOD_LOOKUP,
        },
        "attrs": {
            "cluster_id": {"customLabel": "Mã cụm dừng", "description": "Mã định danh cụm (0, 1, 2, ...) xếp theo số xe duy nhất giảm dần. Điểm nhiễu (cluster_id = -1) đã được loại khỏi bảng này."},
            "location": {"customLabel": "Tọa độ tâm cụm (lat, lon)", "description": "Tâm cụm tính bằng trung vị (median) vĩ độ và kinh độ của các lượt dừng thuộc cụm."},
            "geohash6": {"customLabel": "Ô Geohash6 chứa tâm", "description": "Mã ô Geohash độ dài 6 chứa tọa độ tâm cụm (~1,22 km × 0,61 km)."},
            "radius_p90_m": {"customLabel": "Bán kính p90 (m)", "description": "Phân vị 90% khoảng cách Haversine (mét) từ các lượt dừng trong cụm đến tâm cụm."},
            "stop_type": {"customLabel": "Nhóm quy mô cụm", "description": "Phân nhóm định lượng dựa trên số xe duy nhất và thời lượng dừng TB; không khẳng định chức năng thực tế của địa điểm."},
            "n_visits": {"customLabel": "Tổng lượt dừng", "description": "Tổng số đoạn dừng (speed < 3 km/h, kéo dài ≥ 15 phút) rơi vào cụm."},
            "n_vehicles": {"customLabel": "Số xe duy nhất", "description": "Số phương tiện duy nhất đã dừng tại cụm (đã lọc cụm có ≥ 2 xe)."},
            "avg_duration_min": {"customLabel": "Dừng TB (phút)", "description": "Thời lượng dừng trung bình mỗi lượt trong cụm (đơn vị: phút)."},
            "median_duration_min": {"customLabel": "Dừng trung vị (phút)", "description": "Thời lượng dừng trung vị mỗi lượt trong cụm (đơn vị: phút), ít bị kéo lệch bởi vài lượt dừng quá dài."},
            "total_duration_h": {"customLabel": "Tổng thời gian dừng (giờ)", "description": "Tổng cộng dồn thời gian dừng của mọi lượt trong cụm (đơn vị: giờ)."},
            "top_address": {"customLabel": "Địa chỉ phổ biến nhất (từ GPS)", "description": "Chuỗi địa chỉ Note.Address xuất hiện nhiều nhất trong cụm (chỉ để tham khảo vị trí; trống khi dữ liệu GPS không có địa chỉ)."},
            "top_address.raw": {"customLabel": "Địa chỉ phổ biến nhất (từ GPS)", "description": "Chuỗi địa chỉ nguyên gốc dạng keyword."},
            "method": {"customLabel": "Thuật toán phân cụm", "description": "Thuật toán sử dụng: DBSCAN với khoảng cách Haversine (eps = 300 m, min_samples = 5)."},
        },
    },
    "gps-batch-pagerank-nodes": {
        "formats": {
            "rank": INT_FMT,
            "pagerank": PR_FMT,
            "pagerank_norm": PCT2_FMT,
            "in_degree": INT_FMT,
            "out_degree": INT_FMT,
            "weighted_in_degree": INT_FMT,
            "weighted_out_degree": INT_FMT,
            "node_type": NODE_TYPE_LOOKUP,
            "label": NODE_LABEL_LOOKUP,
        },
        "attrs": {
            "node_id": {"customLabel": "Mã điểm (Node)", "description": "Mã định danh đỉnh đồ thị: là mã cụm dừng (0, 1, ...) ở chế độ cluster, hoặc mã ô Geohash5 ở chế độ geohash."},
            "node_type": {"customLabel": "Loại đồ thị", "description": "Phân biệt đồ thị cụm điểm dừng (cluster) và đồ thị chuyển ô Geohash5 (geohash)."},
            "rank": {"customLabel": "Hạng PageRank", "description": "Thứ hạng tầm quan trọng theo PageRank giảm dần trong từng loại đồ thị (1 = cao nhất)."},
            "pagerank": {"customLabel": "Điểm PageRank", "description": "Điểm PageRank tính bằng Spark GraphFrames/GraphX (resetProbability = 0,15, maxIter = 20, có trọng số theo số xe). Điểm cao phản ánh vai trò kết nối cấu trúc trong mạng, không đồng nghĩa lưu lượng cao nhất hay ùn tắc."},
            "pagerank_norm": {"customLabel": "Tỉ trọng PageRank (%)", "description": "Tỉ lệ điểm PageRank của nút trên tổng điểm toàn đồ thị (tổng mọi nút = 100%)."},
            "in_degree": {"customLabel": "Bậc vào (điểm nối tới)", "description": "Số điểm khác nhau có ít nhất 1 cạnh hướng vào nút này."},
            "out_degree": {"customLabel": "Bậc ra (điểm đi tới)", "description": "Số điểm khác nhau mà nút này có cạnh hướng ra."},
            "weighted_in_degree": {"customLabel": "Tổng xe đi vào", "description": "Tổng trọng số (số xe duy nhất trên từng cạnh) của các cạnh đi vào nút này."},
            "weighted_out_degree": {"customLabel": "Tổng xe đi ra", "description": "Tổng trọng số (số xe duy nhất trên từng cạnh) của các cạnh đi ra từ nút này."},
            "location": {"customLabel": "Tọa độ tâm điểm (lat, lon)", "description": "Tọa độ tâm cụm dừng hoặc tâm ô Geohash5."},
            "label": {"customLabel": "Nhãn nguồn", "description": "Nhóm quy mô cụm (chế độ cluster) hoặc độ phân giải ô lưới (chế độ geohash)."},
            "top_address": {"customLabel": "Địa chỉ đại diện (từ GPS)", "description": "Địa chỉ phổ biến nhất từ trường Note.Address (trống nếu GPS không có địa chỉ)."},
            "top_address.raw": {"customLabel": "Địa chỉ đại diện (từ GPS)", "description": "Chuỗi địa chỉ nguyên gốc dạng keyword."},
        },
    },
    "gps-batch-pagerank-edges": {
        "formats": {
            "weight": INT_FMT,
            "n_trips": INT_FMT,
            "n_vehicles": INT_FMT,
            "avg_duration_min": DEC1_FMT,
            "avg_dist_km": DEC1_FMT,
            "node_type": NODE_TYPE_LOOKUP,
        },
        "attrs": {
            "src": {"customLabel": "Điểm đi (Source)", "description": "Mã nút xuất phát của cạnh có hướng."},
            "dst": {"customLabel": "Điểm đến (Target)", "description": "Mã nút đích của cạnh có hướng."},
            "node_type": {"customLabel": "Loại đồ thị", "description": "Phân biệt cạnh nối 2 cụm dừng (cluster) và cạnh chuyển 2 ô Geohash5 (geohash)."},
            "weight": {"customLabel": "Trọng số (số xe)", "description": "Trọng số cạnh đưa vào Weighted PageRank = số xe duy nhất di chuyển theo chiều Điểm đi → Điểm đến."},
            "n_trips": {"customLabel": "Tổng lượt di chuyển", "description": "Tổng số lần xe di chuyển liên tiếp từ Điểm đi đến Điểm đến (1 xe có thể đi nhiều lượt)."},
            "n_vehicles": {"customLabel": "Số xe duy nhất", "description": "Số phương tiện duy nhất đi qua cạnh theo chiều Điểm đi → Điểm đến."},
            "avg_duration_min": {"customLabel": "Thời gian TB (phút)", "description": "Thời gian trung bình giữa lúc rời Điểm đi và tới Điểm đến (đơn vị: phút)."},
            "avg_dist_km": {"customLabel": "Cự ly TB (km)", "description": "Khoảng cách đường chim bay Haversine trung bình giữa tọa độ Điểm đi và Điểm đến (đơn vị: km)."},
            "src_address": {"customLabel": "Địa chỉ điểm đi (từ GPS)", "description": "Địa chỉ đại diện của nút xuất phát (trống nếu thiếu dữ liệu GPS)."},
            "src_address.raw": {"customLabel": "Địa chỉ điểm đi (từ GPS)", "description": "Chuỗi địa chỉ điểm đi dạng keyword."},
            "dst_address": {"customLabel": "Địa chỉ điểm đến (từ GPS)", "description": "Địa chỉ đại diện của nút đích (trống nếu thiếu dữ liệu GPS)."},
            "dst_address.raw": {"customLabel": "Địa chỉ điểm đến (từ GPS)", "description": "Chuỗi địa chỉ điểm đến dạng keyword."},
            "src_location": {"customLabel": "Tọa độ điểm đi", "description": "Tọa độ (vĩ độ, kinh độ) của nút xuất phát."},
            "dst_location": {"customLabel": "Tọa độ điểm đến", "description": "Tọa độ (vĩ độ, kinh độ) của nút đích."},
        },
    },
}


def call(method, url, body=None, headers=None):
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json", **(headers or {})},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read().decode("utf-8")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8")


def configure_data_view_metadata(kibana_url, idx, meta):
    """Cập nhật fieldFormatMap (định dạng số/phần trăm/lookup) và fieldAttrs (nhãn + mô tả) cho Data View."""
    headers = {"kbn-xsrf": "true"}
    st, body = call("GET", f"{kibana_url}/api/saved_objects/index-pattern/{idx}", headers=headers)
    if st >= 300:
        raise SystemExit(f"[Kibana] Không đọc được index-pattern {idx}: {st} {body[:250]}")
    so = json.loads(body)
    attrs = so["attributes"]
    attrs["fieldFormatMap"] = json.dumps(meta["formats"], ensure_ascii=False)
    attrs["fieldAttrs"] = json.dumps(meta["attrs"], ensure_ascii=False)
    st2, body2 = call(
        "PUT",
        f"{kibana_url}/api/saved_objects/index-pattern/{idx}",
        {"attributes": attrs},
        headers=headers,
    )
    if st2 >= 300:
        raise SystemExit(f"[Kibana] Lỗi cập nhật metadata data view {idx}: {st2} {body2[:250]}")
    print(f"[Kibana] cập nhật nhãn & định dạng {idx}: {len(meta['attrs'])} nhãn trường, {len(meta['formats'])} định dạng")


def main():
    ap = argparse.ArgumentParser(description="Tạo ES index + Kibana data view cho Batch Gold")
    ap.add_argument("--es-url", default=os.environ.get("ES_URL", "http://elasticsearch:9200"))
    ap.add_argument("--kibana-url", default=os.environ.get("KIBANA_URL", "http://kibana:5601"))
    ap.add_argument("--recreate", action="store_true", help="Xoá index cũ rồi tạo lại")
    ap.add_argument("--metadata-only", action="store_true", help="Chỉ cập nhật nhãn hiển thị & định dạng trên Kibana Data View")
    a = ap.parse_args()

    if not a.metadata_only:
        for idx, props in INDICES.items():
            if a.recreate:
                call("DELETE", f"{a.es_url}/{idx}")
            st, body = call("PUT", f"{a.es_url}/{idx}", {
                "settings": {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "5s"},
                "mappings": {"properties": props},
            })
            if st < 300:
                print(f"[ES] tạo index {idx}")
            elif "resource_already_exists_exception" in body:
                print(f"[ES] index {idx} đã có")
            else:
                raise SystemExit(f"[ES] lỗi tạo {idx}: {st} {body[:300]}")

        for idx in INDICES:
            dv = {"id": idx, "title": idx, "name": idx}
            if idx in TIME_FIELD:
                dv["timeFieldName"] = TIME_FIELD[idx]
            st, body = call(
                "POST",
                f"{a.kibana_url}/api/data_views/data_view",
                {"data_view": dv, "override": True},
                headers={"kbn-xsrf": "true"},
            )
            print(f"[Kibana] data view {idx}: {'ok' if st < 300 else f'lỗi {st} {body[:200]}'}")

    for idx, meta in DATA_VIEW_META.items():
        configure_data_view_metadata(a.kibana_url, idx, meta)


if __name__ == "__main__":
    main()
