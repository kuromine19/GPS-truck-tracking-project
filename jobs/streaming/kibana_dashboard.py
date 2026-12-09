"""Dashboard Kibana: "GPS – Cảnh báo vượt tốc độ" (Safety), "GPS – Cảnh báo dừng đỗ bất thường" (Compliance)
và "GPS – Theo dõi xe (tracking)" (bản đồ 1 xe: vệt đường đi, vị trí hiện tại, điểm cảnh báo).

    python3 /opt/jobs/streaming/kibana_dashboard.py                 # import thẳng vào Kibana
    python3 /opt/jobs/streaming/kibana_dashboard.py --out /data/kibana_alerts.ndjson   # chỉ ghi file

Cần chạy es_setup.py trước (data view gps-events, gps-positions, gps-tracks). Chạy lại nhiều lần được: id cố định, ghi đè.
Dùng visualization dạng aggregation (legacy) thay vì Lens: định dạng ổn định khi import, vẫn sửa được trên UI.
File .ndjson cũng import tay được: Stack Management -> Saved objects -> Import.
"""
import argparse
import json
import os
import urllib.error
import urllib.request
import uuid

DATA_VIEW = "gps-events"
POSITIONS = "gps-positions"   # vị trí mới nhất mỗi xe
TRACKS = "gps-tracks"         # vệt đường đi (stream_process.py --track-every-s)
INDEX_REF = "kibanaSavedObjectMeta.searchSourceJSON.index"

# KQL cho từng nhóm sự kiện (mỗi sự kiện có nhiều bản ghi: alert / escalate / closed -> lọc đúng phase để không đếm trùng)
Q_SPEEDING = "event_type:speeding and phase:alert"
Q_STOP = "event_type:stop and (phase:alert or phase:escalate)"
Q_STOP_ALERT = "event_type:stop and phase:alert"
Q_STOP_ABNORMAL = "event_type:stop and ((phase:alert and severity:anomalous) or phase:escalate)"
# 3 lớp bản đồ dừng đỗ (reason do stream_process.stop_reason ghi: <nơi>[,night][,over_...])
Q_STOP_LONG = "event_type:stop and (phase:escalate or (phase:alert and severity:long))"
Q_STOP_UNKNOWN = "event_type:stop and phase:alert and reason:unknown_place"
Q_STOP_NIGHT = "event_type:stop and phase:alert and reason:\"unknown_place,night\""

SPEED_COLORS = {"low": "#D6BF57", "medium": "#DA8B45", "high": "#CC5642"}
STOP_COLORS = {"normal": "#54B399", "anomalous": "#DA8B45", "long": "#CC5642"}


# ---- dựng saved object
def search_source(query, with_index=True):
    s = {"query": {"query": query, "language": "kuery"}, "filter": []}
    if with_index:
        s["indexRefName"] = INDEX_REF
    return json.dumps(s, ensure_ascii=False)


def vis(vid, title, vis_type, aggs, params, query="", colors=None, description="", data_view=DATA_VIEW):
    with_index = vis_type != "markdown"
    return {
        "type": "visualization", "id": vid,
        "attributes": {
            "title": title, "description": description, "version": 1,
            "visState": json.dumps({"title": title, "type": vis_type, "aggs": aggs, "params": params},
                                   ensure_ascii=False),
            "uiStateJSON": json.dumps({"vis": {"colors": colors}} if colors else {}),
            "kibanaSavedObjectMeta": {"searchSourceJSON": search_source(query, with_index)},
        },
        "references": [{"name": INDEX_REF, "type": "index-pattern", "id": data_view}] if with_index else [],
    }


def count(aid="1", label=None):
    return {"id": aid, "enabled": True, "type": "count", "schema": "metric",
            "params": {"customLabel": label} if label else {}}


def metric_agg(aid, op, field, label, schema="metric"):
    return {"id": aid, "enabled": True, "type": op, "schema": schema,
            "params": {"field": field, "customLabel": label}}


def terms(aid, field, schema, size=10, order_by="1", order="desc", label=None):
    p = {"field": field, "size": size, "order": order, "orderBy": order_by,
         "otherBucket": False, "missingBucket": False}
    if label:
        p["customLabel"] = label
    return {"id": aid, "enabled": True, "type": "terms", "schema": schema, "params": p}


def date_hist(aid="2", field="start_time"):
    return {"id": aid, "enabled": True, "type": "date_histogram", "schema": "segment",
            "params": {"field": field, "useNormalizedEsInterval": True, "interval": "auto",
                       "drop_partials": False, "min_doc_count": 1, "extended_bounds": {}}}


def markdown(vid, title, text):
    return vis(vid, title, "markdown", [], {"fontSize": 12, "openLinksInNewTab": False, "markdown": text})


def metric_params():
    return {"addTooltip": True, "addLegend": False, "type": "metric",
            "metric": {"percentageMode": False, "useRanges": False, "colorSchema": "Green to Red",
                       "metricColorMode": "None", "colorsRange": [{"from": 0, "to": 10000}],
                       "labels": {"show": True}, "invertColors": False,
                       "style": {"bgFill": "#000", "bgColor": False, "labelColor": False, "subText": "",
                                 "fontSize": 36}}}


def bar_params(y_label, stacked=True):
    return {
        "type": "histogram", "grid": {"categoryLines": False},
        "categoryAxes": [{"id": "CategoryAxis-1", "type": "category", "position": "bottom", "show": True,
                          "style": {}, "scale": {"type": "linear"},
                          "labels": {"show": True, "filter": True, "truncate": 100}, "title": {}}],
        "valueAxes": [{"id": "ValueAxis-1", "name": "LeftAxis-1", "type": "value", "position": "left",
                       "show": True, "style": {}, "scale": {"type": "linear", "mode": "normal"},
                       "labels": {"show": True, "rotate": 0, "filter": False, "truncate": 100},
                       "title": {"text": y_label}}],
        "seriesParams": [{"show": True, "type": "histogram", "mode": "stacked" if stacked else "normal",
                          "data": {"label": y_label, "id": "1"}, "valueAxis": "ValueAxis-1",
                          "drawLinesBetweenPoints": True, "lineWidth": 2, "showCircles": True}],
        "addTooltip": True, "addLegend": True, "legendPosition": "right", "times": [],
        "addTimeMarker": False, "labels": {"show": False},
        "thresholdLine": {"show": False, "value": 10, "width": 1, "style": "full", "color": "#E7664C"},
    }


def table_params():
    return {"perPage": 10, "showPartialRows": False, "showMetricsAtAllLevels": False,
            "showTotal": False, "totalFunc": "sum", "percentageCol": ""}


def saved_search(sid, title, query, columns, data_view=DATA_VIEW, sort_field="start_time"):
    return {
        "type": "search", "id": sid,
        "attributes": {"title": title, "description": "", "columns": columns,
                       "sort": [[sort_field, "desc"]], "version": 1,
                       "kibanaSavedObjectMeta": {"searchSourceJSON": search_source(query)}},
        "references": [{"name": INDEX_REF, "type": "index-pattern", "id": data_view}],
    }


def map_obj(mid, title, layers, time_from, time_to):
    """Bản đồ Kibana Maps: nền EMS + các lớp dữ liệu (1 lớp hoặc list). Ghi theo định dạng 7.x (indexPatternId trong
    sourceDescriptor); Kibana tự chuyển lên định dạng hiện tại và tách tham chiếu data view khi import."""
    layers = layers if isinstance(layers, list) else [layers]
    base = {"id": "base", "type": "VECTOR_TILE", "label": None, "visible": True, "alpha": 1,
            "minZoom": 0, "maxZoom": 24, "sourceDescriptor": {"type": "EMS_TMS", "isAutoSelect": True},
            "style": {"type": "VECTOR_TILE"}}
    return {
        "type": "map", "id": mid,
        "attributes": {
            "title": title, "description": "",
            "layerListJSON": json.dumps([base] + layers, ensure_ascii=False),
            "mapStateJSON": json.dumps({
                "zoom": 5.5, "center": {"lon": 106.0, "lat": 16.0},
                "timeFilters": {"from": time_from, "to": time_to},
                "refreshConfig": {"isPaused": True, "interval": 0},
                "query": {"query": "", "language": "kuery"}, "filters": [],
                "settings": {"autoFitToDataBounds": True},
            }),
            "uiStateJSON": json.dumps({"isLayerTOCOpen": True, "openTOCDetails": [l["id"] for l in layers]}),
        },
        "references": [],
    }


def grid_source(sid, request_type, resolution, metrics):
    return {"type": "ES_GEO_GRID", "id": sid, "indexPatternId": DATA_VIEW, "geoField": "location",
            "requestType": request_type, "resolution": resolution, "metrics": metrics,
            "applyGlobalQuery": True, "applyGlobalTime": True}


def speeding_maps(time_from, time_to):
    layer_query = {"query": Q_SPEEDING, "language": "kuery"}
    heat = {
        "id": "speeding-heat", "type": "HEATMAP", "label": "Mật độ cảnh báo vượt tốc",
        "visible": True, "alpha": 0.8, "minZoom": 0, "maxZoom": 24, "query": layer_query,
        "sourceDescriptor": grid_source("src-speeding-heat", "heatmap", "MOST_FINE", [{"type": "count"}]),
        "style": {"type": "HEATMAP", "colorRampName": "theclassic"},
    }
    grid = {
        "id": "speeding-grid", "type": "VECTOR", "label": "Số cảnh báo vượt tốc theo ô",
        "visible": True, "alpha": 0.75, "minZoom": 0, "maxZoom": 24, "query": layer_query,
        "sourceDescriptor": grid_source("src-speeding-grid", "grid", "FINE", [
            {"type": "count", "label": "Số cảnh báo"},
            {"type": "max", "field": "max_speed", "label": "Vận tốc lớn nhất (km/h)"},
            # ô lớn (thu nhỏ bản đồ) có thể gồm nhiều đường -> lấy giới hạn thấp nhất
            {"type": "min", "field": "speed_limit", "label": "Giới hạn tốc độ (km/h)"},
        ]),
        "style": {"type": "VECTOR", "properties": {
            "fillColor": {"type": "DYNAMIC", "options": {
                "color": "Yellow to Red", "field": {"name": "doc_count", "origin": "source"},
                "fieldMetaOptions": {"isEnabled": True, "sigma": 3}}},
            "lineColor": {"type": "STATIC", "options": {"color": "#FFFFFF"}},
            "lineWidth": {"type": "STATIC", "options": {"size": 0.5}},
        }},
    }
    return [
        map_obj("gps-alerts-sp-map-heat", "Vượt tốc – bản đồ nhiệt", heat, time_from, time_to),
        map_obj("gps-alerts-sp-map-grid", "Vượt tốc – số cảnh báo theo ô lưới", grid, time_from, time_to),
    ]


# ---- dashboard tracking 1 xe: vệt đường đi + vị trí hiện tại + điểm cảnh báo
def doc_layer(lid, label, data_view, query, tooltip, fill, size, sort_field, line="#FFFFFF", line_w=1,
              alpha=1.0, label_field=None):
    """Lớp điểm từng bản ghi (ES_SEARCH). fill = mã màu, hoặc dict style DYNAMIC."""
    props = {
        "fillColor": fill if isinstance(fill, dict) else {"type": "STATIC", "options": {"color": fill}},
        "lineColor": {"type": "STATIC", "options": {"color": line}},
        "lineWidth": {"type": "STATIC", "options": {"size": line_w}},
        "iconSize": {"type": "STATIC", "options": {"size": size}},
        "symbolizeAs": {"options": {"value": "circle"}},
    }
    if label_field:
        props["labelText"] = {"type": "DYNAMIC", "options": {"field": {"name": label_field, "origin": "source"}}}
    return {
        "id": lid, "type": "VECTOR", "label": label, "visible": True, "alpha": alpha,
        "minZoom": 0, "maxZoom": 24, "query": {"query": query, "language": "kuery"},
        "sourceDescriptor": {
            "type": "ES_SEARCH", "id": f"src-{lid}", "indexPatternId": data_view, "geoField": "location",
            "geoFieldType": "geo_point", "filterByMapBounds": True, "scalingType": "LIMIT",
            "tooltipProperties": tooltip, "sortField": sort_field, "sortOrder": "desc",
            "topHitsSplitField": "", "topHitsSize": 1, "applyGlobalQuery": True, "applyGlobalTime": True,
        },
        "style": {"type": "VECTOR", "properties": props},
    }


def stop_map(time_from, time_to):
    """Vị trí dừng đỗ bất thường, 3 lớp (dưới -> trên): đỏ to = đỗ quá lâu, cam = nơi lạ ban ngày, tím = nơi lạ
    ban đêm. Dừng vừa ở nơi lạ vừa quá lâu -> chấm cam/tím có viền đỏ. Lớp cam/tím chỉ có dữ liệu khi stream đọc
    được bảng điểm dừng tham chiếu (make stop-places); chưa có thì mọi lần dừng là reason=no_reference."""
    tooltip = ["vehicle_key", "start_time", "severity", "reason", "phase", "duration_s"]
    layers = [
        doc_layer("stop-long", "Đỗ quá lâu", DATA_VIEW, Q_STOP_LONG, tooltip, STOP_COLORS["long"], 9,
                  "start_time", alpha=0.85),
        doc_layer("stop-unknown", "Dừng ở nơi lạ (ban ngày)", DATA_VIEW, Q_STOP_UNKNOWN, tooltip,
                  STOP_COLORS["anomalous"], 6, "start_time"),
        doc_layer("stop-night", "Dừng ở nơi lạ ban đêm", DATA_VIEW, Q_STOP_NIGHT, tooltip, "#9170B8", 6,
                  "start_time"),
    ]
    return map_obj("gps-alerts-st-map", "Dừng đỗ – vị trí dừng bất thường", layers, time_from, time_to)


def tracking_objects(time_from, time_to):
    # thứ tự lớp: dưới -> trên
    layers = [
        # vệt: điểm nhỏ, màu theo thời gian (nhạt = cũ, đậm = mới)
        doc_layer("track-trail", "Vệt đường đi", TRACKS, "", ["gps_time", "speed"],
                  {"type": "DYNAMIC", "options": {"color": "Greens", "field": {"name": "gps_time", "origin": "source"},
                                                  "fieldMetaOptions": {"isEnabled": False, "sigma": 3}}},
                  3, "gps_time", line_w=0, alpha=0.9),
        doc_layer("track-stop", "Cảnh báo dừng đỗ", DATA_VIEW, Q_STOP,
                  ["start_time", "phase", "severity", "reason", "duration_s"], "#F5C518", 10, "start_time",
                  line="#7A5C00"),
        doc_layer("track-speeding", "Cảnh báo vượt tốc", DATA_VIEW, Q_SPEEDING,
                  ["start_time", "severity", "max_speed", "speed_limit", "duration_s"], "#E7364C", 8, "start_time",
                  line="#7A0010"),
        doc_layer("track-now", "Vị trí hiện tại", POSITIONS, "", ["vehicle_key", "gps_time", "speed", "moving"],
                  "#1E6FD9", 12, "gps_time", line_w=3, label_field="vehicle_key"),
    ]
    return [
        markdown("gps-track-md-help", "Tracking – hướng dẫn",
                 "## Theo dõi xe\nChọn **xe** ở ô phía trên. Bản đồ tự làm mới 5 giây/lần khi stream đang chạy. "
                 "🔵 vị trí hiện tại · chấm xanh lá nhạt → đậm = vệt đường đi (cũ → mới) · "
                 "🔴 cảnh báo vượt tốc · 🟡 cảnh báo dừng đỗ. Bấm vào điểm để xem chi tiết."),
        map_obj("gps-track-map", "Tracking – bản đồ", layers, time_from, time_to),
        vis("gps-track-now", "Tracking – vị trí hiện tại", "metric",
            [metric_agg("1", "max", "speed", "Vận tốc hiện tại (km/h)"),
             metric_agg("2", "max", "gps_time", "Cập nhật lúc")],
            metric_params(), data_view=POSITIONS),
        vis("gps-track-speed", "Tracking – vận tốc theo thời gian", "line",
            [metric_agg("1", "max", "speed", "Vận tốc (km/h)"), date_hist("2", "gps_time")],
            {**bar_params("Vận tốc (km/h)", stacked=False), "type": "line",
             "seriesParams": [{"show": True, "type": "line", "mode": "normal",
                               "data": {"label": "Vận tốc (km/h)", "id": "1"}, "valueAxis": "ValueAxis-1",
                               "drawLinesBetweenPoints": True, "lineWidth": 2, "showCircles": False,
                               "interpolate": "linear"}],
             "addLegend": False},
            data_view=TRACKS),
        saved_search("gps-track-events", "Tracking – cảnh báo của xe",
                     f"({Q_SPEEDING}) or ({Q_STOP})",
                     ["event_type", "phase", "severity", "max_speed", "speed_limit", "duration_s", "reason"]),
        dashboard("gps-tracking", "GPS – Theo dõi xe (tracking)", [
            ("gps-track-md-help", "visualization", 0, 0, 48, 4),
            ("gps-track-map", "map", 0, 4, 32, 30),
            ("gps-track-now", "visualization", 32, 4, 16, 9),
            ("gps-track-speed", "visualization", 32, 13, 16, 21),
            ("gps-track-events", "search", 0, 34, 48, 14),
        ], time_from, time_to, refresh_ms=5000,
            controls=[options_control("vehicle", POSITIONS, "vehicle_key", "Chọn xe")]),
    ]


def build_objects(time_from, time_to):
    objs = [
        # ---------------- Phần 1: vượt tốc độ
        markdown("gps-alerts-md-speeding", "Cảnh báo – tiêu đề phần vượt tốc độ",
                 "## Cảnh báo vượt tốc độ (Safety)\n"
                 "Mỗi cảnh báo = 1 đợt vượt `giới hạn + 5 km/h` kéo dài ≥ 30 s. "
                 "Mức: **low** vượt < 10, **medium** < 20, **high** ≥ 20 km/h so với giới hạn của ô đường."),
        vis("gps-alerts-sp-overview", "Vượt tốc – tổng quan", "metric",
            [count("1", "Số cảnh báo"), metric_agg("2", "cardinality", "vehicle_key", "Số xe vi phạm"),
             metric_agg("3", "max", "max_speed", "Vận tốc lớn nhất (km/h)")],
            metric_params(), Q_SPEEDING),
        vis("gps-alerts-sp-time", "Vượt tốc – theo thời gian và mức", "histogram",
            [count("1", "Số cảnh báo"), date_hist("2"),
             terms("3", "severity", "group", size=3, label="Mức")],
            bar_params("Số cảnh báo"), Q_SPEEDING, SPEED_COLORS),
        vis("gps-alerts-sp-hour", "Vượt tốc – theo giờ trong ngày", "histogram",
            [count("1", "Số cảnh báo"),
             terms("2", "hour_of_day", "segment", size=24, order_by="_key", order="asc", label="Giờ"),
             terms("3", "severity", "group", size=3, label="Mức")],
            bar_params("Số cảnh báo"), Q_SPEEDING, SPEED_COLORS),
        vis("gps-alerts-sp-top", "Vượt tốc – xe vi phạm nhiều nhất", "table",
            [count("1", "Số lần"), metric_agg("3", "max", "max_speed", "Vận tốc lớn nhất (km/h)"),
             # vuot_gioi_han: trường tính toán của data view (es_setup.py) = max_speed - speed_limit
             metric_agg("4", "max", "vuot_gioi_han", "Vượt giới hạn nhiều nhất (km/h)"),
             terms("2", "vehicle_key", "bucket", size=20, label="Xe")],
            table_params(), Q_SPEEDING),

        # ---------------- Phần 2: dừng đỗ bất thường
        markdown("gps-alerts-md-stop", "Cảnh báo – tiêu đề phần dừng đỗ",
                 "## Cảnh báo dừng đỗ bất thường (Compliance)\n"
                 "Dừng ≥ 15 phút. **anomalous** = dừng ở nơi lạ (không phải điểm quen của xe, không phải nơi "
                 "nhiều xe cùng dừng). **long** = đỗ lâu hơn 120 phút hoặc lâu hơn thường lệ của điểm quen "
                 "(cảnh báo ngay khi xe còn đỗ)."),
        vis("gps-alerts-st-overview", "Dừng đỗ – tổng quan", "metric",
            [count("1"),
             {"id": "2", "enabled": True, "type": "filters", "schema": "group", "params": {"filters": [
                 {"input": {"query": "phase:alert and severity:anomalous", "language": "kuery"},
                  "label": "Dừng ở nơi lạ"},
                 {"input": {"query": "phase:alert and reason:*night", "language": "kuery"},
                  "label": "Nơi lạ, ban đêm"},
                 {"input": {"query": "phase:escalate or (phase:alert and severity:long)", "language": "kuery"},
                  "label": "Dừng quá lâu"},
                 {"input": {"query": "phase:alert", "language": "kuery"}, "label": "Tổng số lần dừng"},
             ]}}],
            metric_params(), Q_STOP),
        vis("gps-alerts-st-reason", "Dừng đỗ – phân loại nơi dừng", "pie",
            [count("1", "Số lần dừng"), terms("2", "reason", "segment", size=10, label="Nơi dừng")],
            {"type": "pie", "addTooltip": True, "addLegend": True, "legendPosition": "right", "isDonut": True,
             "labels": {"show": True, "values": True, "last_level": True, "truncate": 100}},
            Q_STOP_ALERT),
        vis("gps-alerts-st-time", "Dừng đỗ – theo thời gian và mức", "histogram",
            [count("1", "Số cảnh báo"), date_hist("2"),
             terms("3", "severity", "group", size=3, label="Mức")],
            bar_params("Số cảnh báo"), Q_STOP, STOP_COLORS),
        saved_search("gps-alerts-st-list", "Dừng đỗ bất thường – danh sách", Q_STOP_ABNORMAL,
                     ["vehicle_key", "phase", "severity", "reason", "duration_s", "location"]),
    ]

    objs += speeding_maps(time_from, time_to)
    objs.append(stop_map(time_from, time_to))
    objs += tracking_objects(time_from, time_to)

    # 2 dashboard riêng, bố cục lưới 48 cột
    objs.append(dashboard("gps-alerts-speeding", "GPS – Cảnh báo vượt tốc độ", [
        ("gps-alerts-md-speeding", "visualization", 0, 0, 48, 4),
        ("gps-alerts-sp-overview", "visualization", 0, 4, 12, 14),
        ("gps-alerts-sp-time", "visualization", 12, 4, 18, 14),
        ("gps-alerts-sp-hour", "visualization", 30, 4, 18, 14),
        ("gps-alerts-sp-map-heat", "map", 0, 18, 24, 22),
        ("gps-alerts-sp-map-grid", "map", 24, 18, 24, 22),
        ("gps-alerts-sp-top", "visualization", 0, 40, 48, 16),
    ], time_from, time_to))
    objs.append(dashboard("gps-alerts-stop", "GPS – Cảnh báo dừng đỗ bất thường", [
        ("gps-alerts-md-stop", "visualization", 0, 0, 48, 4),
        ("gps-alerts-st-overview", "visualization", 0, 4, 12, 14),
        ("gps-alerts-st-reason", "visualization", 12, 4, 16, 14),
        ("gps-alerts-st-time", "visualization", 28, 4, 20, 14),
        ("gps-alerts-st-map", "map", 0, 18, 48, 24),
        ("gps-alerts-st-list", "search", 0, 42, 48, 18),
    ], time_from, time_to))
    return objs


DASHBOARD_IDS = ["gps-alerts-speeding", "gps-alerts-stop", "gps-tracking"]
OLD_DASHBOARD_IDS = ["gps-alerts"]  # bản gộp cũ, xoá khi import để khỏi trùng


def options_control(cid, data_view, field, title):
    """Ô chọn giá trị (controls) đặt trên đầu dashboard; chọn 1 giá trị -> lọc mọi panel theo field đó."""
    return cid, data_view, {"order": 0, "width": "medium", "grow": True, "type": "optionsListControl",
                            "explicitInput": {"id": cid, "dataViewId": data_view, "fieldName": field,
                                              "title": title, "singleSelect": True,
                                              "searchTechnique": "prefix", "selectedOptions": []}}


def dashboard(did, title, layout, time_from, time_to, refresh_ms=30000, controls=None):
    panels, refs = [], []
    for i, (oid, otype, x, y, w, h) in enumerate(layout):
        pid = str(i + 1)
        cfg = {"hidePanelTitles": True} if "-md-" in oid else {}  # panel tiêu đề: ẩn tên panel
        panels.append({"version": "7.10.0", "gridData": {"x": x, "y": y, "w": w, "h": h, "i": pid},
                       "panelIndex": pid, "embeddableConfig": cfg, "panelRefName": f"panel_{i}"})
        refs.append({"name": f"panel_{i}", "type": otype, "id": oid})
    extra = {}
    if controls:
        extra["controlGroupInput"] = {
            "controlStyle": "oneLine", "chainingSystem": "HIERARCHICAL", "showApplySelections": False,
            "panelsJSON": json.dumps({cid: c for cid, _, c in controls}, ensure_ascii=False),
            "ignoreParentSettingsJSON": json.dumps({"ignoreFilters": False, "ignoreQuery": False,
                                                    "ignoreTimerange": False, "ignoreValidations": False}),
        }
    return {
        "type": "dashboard", "id": did,
        "attributes": {
            **extra,
            "title": title,
            "description": "Dựng bởi jobs/streaming/kibana_dashboard.py. Sửa trên UI sẽ bị ghi đè nếu chạy lại script.",
            "hits": 0, "version": 1,
            "panelsJSON": json.dumps(panels),
            "optionsJSON": json.dumps({"useMargins": True, "hidePanelTitles": False}),
            "timeRestore": True, "timeFrom": time_from, "timeTo": time_to,
            "refreshInterval": {"pause": False, "value": refresh_ms},
            "kibanaSavedObjectMeta": {"searchSourceJSON": search_source("", with_index=False)},
        },
        "references": refs,
    }


# ---- import vào Kibana
def import_ndjson(kibana_url, ndjson):
    boundary = uuid.uuid4().hex
    body = (f"--{boundary}\r\n"
            'Content-Disposition: form-data; name="file"; filename="gps_alerts.ndjson"\r\n'
            "Content-Type: application/ndjson\r\n\r\n").encode() + ndjson.encode() + \
        f"\r\n--{boundary}--\r\n".encode()
    req = urllib.request.Request(
        f"{kibana_url}/api/saved_objects/_import?overwrite=true", data=body, method="POST",
        headers={"kbn-xsrf": "true", "Content-Type": f"multipart/form-data; boundary={boundary}"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, {"error": e.read().decode()[:500]}
    except urllib.error.URLError as e:
        return 0, {"error": f"không kết nối được Kibana: {e.reason}"}


def main():
    ap = argparse.ArgumentParser(description="Dashboard Kibana cảnh báo vượt tốc / dừng đỗ bất thường")
    ap.add_argument("--kibana-url", default=os.environ.get("KIBANA_URL", "http://kibana:5601"))
    ap.add_argument("--time-from", default="2022-06-15T00:00:00.000+07:00",
                    help="khoảng thời gian mặc định khi mở dashboard (dữ liệu phát lại là năm 2022)")
    ap.add_argument("--time-to", default="2022-07-15T00:00:00.000+07:00")
    ap.add_argument("--out", help="chỉ ghi file .ndjson, không import")
    a = ap.parse_args()

    ndjson = "\n".join(json.dumps(o, ensure_ascii=False) for o in build_objects(a.time_from, a.time_to)) + "\n"
    if a.out:
        with open(a.out, "w", encoding="utf-8") as f:
            f.write(ndjson)
        print(f"[Kibana] đã ghi {a.out}")
        return

    st, res = import_ndjson(a.kibana_url, ndjson)
    if st >= 300 or st == 0 or not res.get("success", False):
        for err in res.get("errors", []):
            print(f"[Kibana] lỗi {err.get('type')}/{err.get('id')}: {err.get('error')}")
        raise SystemExit(f"[Kibana] import không thành công ({st}): {res.get('error', '')}")
    for old in OLD_DASHBOARD_IDS:
        req = urllib.request.Request(f"{a.kibana_url}/api/saved_objects/dashboard/{old}", method="DELETE",
                                     headers={"kbn-xsrf": "true"})
        try:
            urllib.request.urlopen(req, timeout=30)
            print(f"[Kibana] đã xoá dashboard gộp cũ {old}")
        except urllib.error.HTTPError:
            pass  # 404: không có
    base = a.kibana_url.replace("kibana:5601", "localhost:5601")
    print(f"[Kibana] đã import {res.get('successCount')} đối tượng. Mở:")
    for did in DASHBOARD_IDS:
        print(f"  {base}/app/dashboards#/view/{did}")


if __name__ == "__main__":
    main()
