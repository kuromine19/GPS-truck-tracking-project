"""Tạo/cập nhật 3 Dashboard Kibana cho phần Batch Analytics (Bài toán 1, 2 và 3).

Phiên bản hoàn thiện khả năng đọc hiểu & phục vụ báo cáo/demo:
  - Bổ sung panel Markdown tóm tắt mục tiêu, phạm vi dữ liệu, bộ lọc, cách đọc màu/biểu đồ và lưu ý khoa học.
  - Bổ sung mô tả chi tiết (biểu tượng (i) cạnh tiêu đề) cho mọi KPI, bản đồ, biểu đồ và bảng.
  - Chuẩn hoá thuật ngữ nhất quán, trung thực với thuật toán & dữ liệu thực tế:
      + BT1: không gọi tốc độ thấp (<15 km/h) là ùn tắc giao thông.
      + BT2: không suy diễn chức năng thực tế địa điểm (kho/bãi/trạm) từ nhãn định lượng; giải thích rõ điểm nhiễu (-1).
      + BT3: phân biệt rõ PageRank cao với lưu lượng cao / ùn tắc; nêu rõ bản đồ vẽ Node, bảng dưới hiển thị Edge.

Chạy:
    python3 /opt/jobs/batch/kibana_batch_dashboards.py
    python3 /opt/jobs/batch/kibana_batch_dashboards.py --kibana-url http://localhost:5601
"""
import argparse
import json
import os
import urllib.error
import urllib.request
import uuid


def uid():
    return str(uuid.uuid4())


def kbn_call(kibana_url, method, path, body=None):
    url = f"{kibana_url.rstrip('/')}{path}"
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json", "kbn-xsrf": "true"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8")


def base_map_state(center_lat=15.8, center_lon=106.9, zoom=4.8, query="", time_aware=False):
    return {
        "adHocDataViews": [],
        "zoom": zoom,
        "center": {"lon": center_lon, "lat": center_lat},
        "timeFilters": {"from": "now-10y", "to": "now"},
        "refreshConfig": {"isPaused": True, "interval": 60000},
        "query": {"query": query, "language": "kuery"},
        "filters": [],
        "settings": {
            "autoFitToDataBounds": False,
            "backgroundColor": "#ffffff",
            "customIcons": [],
            "disableInteractive": False,
            "disableTooltipControl": False,
            "hideToolbarOverlay": False,
            "hideLayerControl": False,
            "hideViewControl": False,
            "initialLocation": "LAST_SAVED_LOCATION",
            "fixedLocation": {"lat": center_lat, "lon": center_lon, "zoom": zoom},
            "browserLocation": {"zoom": zoom},
            "keydownScrollZoom": False,
            "maxZoom": 24,
            "minZoom": 0,
            "showScaleControl": True,
            "showSpatialFilters": True,
            "showTimesliderToggleButton": time_aware,
            "spatialFiltersAlpa": 0.3,
            "spatialFiltersFillColor": "#DA8B45",
            "spatialFiltersLineColor": "#DA8B45",
        },
    }


def make_basemap_layer():
    return {
        "locale": "autoselect",
        "sourceDescriptor": {
            "type": "EMS_TMS",
            "isAutoSelect": True,
            "lightModeDefault": "road_map_desaturated",
        },
        "id": uid(),
        "label": "Bản đồ nền",
        "minZoom": 0,
        "maxZoom": 24,
        "alpha": 1,
        "visible": True,
        "style": {"type": "EMS_VECTOR_TILE", "color": ""},
        "includeInFitToBounds": False,
        "type": "EMS_VECTOR_TILE",
    }


def make_es_search_layer(
    ref_name,
    label,
    tooltip_fields,
    color_field,
    color_type,
    size_field,
    min_size=7,
    max_size=26,
    sort_field=None,
    doc_limit=1000,
    query="",
):
    if color_type == "CATEGORICAL":
        fill_color = {
            "type": "DYNAMIC",
            "options": {
                "color": "eui_amsterdam_color_blind",
                "colorCategory": "palette_0",
                "field": {"origin": "source", "name": color_field},
                "type": "CATEGORICAL",
                "useCustomColorRamp": False,
                "invert": False,
            },
        }
    else:
        fill_color = {
            "type": "DYNAMIC",
            "options": {
                "color": "theclassic",
                "colorCategory": "palette_0",
                "field": {"origin": "source", "name": color_field},
                "fieldMetaOptions": {"isEnabled": True, "sigma": 3},
                "type": "ORDINAL",
                "useCustomColorRamp": False,
                "invert": False,
            },
        }

    src = {
        "type": "ES_SEARCH",
        "id": uid(),
        "geoField": "location",
        "indexPatternRefName": ref_name,
        "applyGlobalQuery": True,
        "applyGlobalTime": False,
        "applyForceRefresh": True,
        "documentCapacity": doc_limit,
        "scalingType": "LIMIT",
        "tooltipProperties": tooltip_fields,
        "query": {"query": query, "language": "kuery"},
    }
    if sort_field:
        src["sortField"] = sort_field
        src["sortOrder"] = "desc"

    return {
        "id": uid(),
        "label": label,
        "minZoom": 0,
        "maxZoom": 24,
        "alpha": 0.85,
        "visible": True,
        "includeInFitToBounds": True,
        "type": "GEOJSON_VECTOR",
        "joins": [],
        "disableTooltips": False,
        "sourceDescriptor": src,
        "style": {
            "type": "VECTOR",
            "properties": {
                "icon": {"type": "STATIC", "options": {"value": "marker"}},
                "fillColor": fill_color,
                "lineColor": {"type": "STATIC", "options": {"color": "#FFFFFF"}},
                "lineWidth": {"type": "STATIC", "options": {"size": 1}},
                "iconSize": {
                    "type": "DYNAMIC",
                    "options": {
                        "minSize": min_size,
                        "maxSize": max_size,
                        "field": {"origin": "source", "name": size_field},
                        "fieldMetaOptions": {"isEnabled": True, "sigma": 3},
                    },
                },
                "iconOrientation": {"type": "STATIC", "options": {"orientation": 0}},
                "labelText": {"type": "STATIC", "options": {"value": ""}},
                "labelColor": {"type": "STATIC", "options": {"color": "#000000"}},
                "labelSize": {"type": "STATIC", "options": {"size": 12}},
                "labelZoomRange": {"options": {"useLayerZoomRange": True, "minZoom": 0, "maxZoom": 24}},
                "labelBorderColor": {"type": "STATIC", "options": {"color": "#FFFFFF"}},
                "symbolizeAs": {"options": {"value": "circle"}},
                "labelBorderSize": {"options": {"size": "SMALL"}},
                "labelPosition": {"options": {"position": "CENTER"}},
            },
            "isTimeAware": False,
        },
    }


def make_geo_heatmap_layer(ref_name, label, field="n_vehicles", agg_type="sum", resolution="SUPER_FINE"):
    return {
        "id": uid(),
        "label": label,
        "minZoom": 0,
        "maxZoom": 24,
        "alpha": 0.8,
        "visible": True,
        "includeInFitToBounds": True,
        "type": "HEATMAP",
        "sourceDescriptor": {
            "geoField": "location",
            "requestType": "heatmap",
            "resolution": resolution,
            "id": uid(),
            "type": "ES_GEO_GRID",
            "applyGlobalQuery": True,
            "applyGlobalTime": True,
            "applyForceRefresh": True,
            "metrics": [{"type": agg_type, "field": field}],
            "indexPatternRefName": ref_name,
        },
        "style": {"type": "HEATMAP", "colorRampName": "theclassic"},
    }


def make_geo_grid_points_layer(ref_name, label, color_metric_name, size_metric_name, metrics, resolution="FINE", query=""):
    return {
        "id": uid(),
        "label": label,
        "minZoom": 0,
        "maxZoom": 24,
        "alpha": 0.82,
        "visible": True,
        "includeInFitToBounds": True,
        "type": "GEOJSON_VECTOR",
        "joins": [],
        "disableTooltips": False,
        "sourceDescriptor": {
            "geoField": "location",
            "requestType": "point",
            "resolution": resolution,
            "id": uid(),
            "type": "ES_GEO_GRID",
            "applyGlobalQuery": True,
            "applyGlobalTime": True,
            "applyForceRefresh": True,
            "metrics": metrics,
            "query": {"query": query, "language": "kuery"},
            "indexPatternRefName": ref_name,
        },
        "style": {
            "type": "VECTOR",
            "properties": {
                "icon": {"type": "STATIC", "options": {"value": "marker"}},
                "fillColor": {
                    "type": "DYNAMIC",
                    "options": {
                        "color": "theclassic",
                        "colorCategory": "palette_0",
                        "field": {"origin": "source", "name": color_metric_name},
                        "fieldMetaOptions": {"isEnabled": True, "sigma": 3},
                        "type": "ORDINAL",
                        "useCustomColorRamp": False,
                        "invert": False,
                    },
                },
                "lineColor": {"type": "STATIC", "options": {"color": "#FFFFFF"}},
                "lineWidth": {"type": "STATIC", "options": {"size": 1}},
                "iconSize": {
                    "type": "DYNAMIC",
                    "options": {
                        "minSize": 7,
                        "maxSize": 24,
                        "field": {"origin": "source", "name": size_metric_name},
                        "fieldMetaOptions": {"isEnabled": True, "sigma": 3},
                    },
                },
                "iconOrientation": {"type": "STATIC", "options": {"orientation": 0}},
                "labelText": {"type": "STATIC", "options": {"value": ""}},
                "labelColor": {"type": "STATIC", "options": {"color": "#000000"}},
                "labelSize": {"type": "STATIC", "options": {"size": 12}},
                "labelZoomRange": {"options": {"useLayerZoomRange": True, "minZoom": 0, "maxZoom": 24}},
                "labelBorderColor": {"type": "STATIC", "options": {"color": "#FFFFFF"}},
                "symbolizeAs": {"options": {"value": "circle"}},
                "labelBorderSize": {"options": {"size": "SMALL"}},
                "labelPosition": {"options": {"position": "CENTER"}},
            },
            "isTimeAware": True,
        },
    }


def save_markdown_and_make_panel(kibana_url, vis_id, panel_id, grid, title, markdown_text, font_size=12, hide_title=True):
    """Tạo panel chú thích Markdown chuẩn Kibana 8.15 để trình bày mục tiêu, phạm vi dữ liệu & cách đọc."""
    vis_state = {
        "title": title,
        "type": "markdown",
        "aggs": [],
        "params": {
            "fontSize": font_size,
            "openLinksInNewTab": False,
            "markdown": markdown_text,
        },
    }
    body = {
        "attributes": {
            "title": title,
            "visState": json.dumps(vis_state, ensure_ascii=False),
            "uiStateJSON": "{}",
            "description": "",
            "version": 1,
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []}),
            },
        },
        "references": [],
    }
    st, res = kbn_call(kibana_url, "POST", f"/api/saved_objects/visualization/{vis_id}?overwrite=true", body)
    if st >= 300:
        raise SystemExit(f"[Kibana] Lỗi tạo markdown panel {vis_id}: {st} {str(res)[:400]}")

    ref_name = f"panel_{panel_id}"
    panel = {
        "type": "visualization",
        "gridData": {**grid, "i": panel_id},
        "panelIndex": panel_id,
        "panelRefName": ref_name,
        "embeddableConfig": {
            "enhancements": {},
            "hidePanelTitle": hide_title,
            "title": title,
        },
    }
    refs = [{"name": ref_name, "type": "visualization", "id": vis_id}]
    return panel, refs


def make_map_panel(panel_id, grid, title, description, index_id, layer_cfg, map_state):
    ref_name = "layer_1_source_index_pattern"
    layers = [make_basemap_layer(), layer_cfg]
    panel = {
        "type": "map",
        "gridData": {**grid, "i": panel_id},
        "panelIndex": panel_id,
        "embeddableConfig": {
            "attributes": {
                "title": title,
                "description": description,
                "layerListJSON": json.dumps(layers, ensure_ascii=False),
                "mapStateJSON": json.dumps(map_state, ensure_ascii=False),
                "uiStateJSON": "{}",
            },
            "enhancements": {},
            "title": title,
            "description": description,
        },
    }
    refs = [{"name": f"{panel_id}:{ref_name}", "type": "index-pattern", "id": index_id}]
    return panel, refs


def make_lens_metric_panel(panel_id, grid, title, description, index_id, op, field, label, query="", subtitle=""):
    layer_id = uid()
    col_id = uid()
    col = {
        "label": label,
        "dataType": "number",
        "operationType": op,
        "isBucketed": False,
        "scale": "ratio",
        "params": {"emptyAsNull": True},
        "customLabel": True,
    }
    if field:
        col["sourceField"] = field

    viz = {
        "layerId": layer_id,
        "layerType": "data",
        "metricAccessor": col_id,
    }
    if subtitle:
        viz["subtitle"] = subtitle

    ref_name = f"indexpattern-datasource-layer-{layer_id}"
    panel = {
        "type": "lens",
        "gridData": {**grid, "i": panel_id},
        "panelIndex": panel_id,
        "embeddableConfig": {
            "attributes": {
                "title": title,
                "description": description,
                "visualizationType": "lnsMetric",
                "type": "lens",
                "references": [{"type": "index-pattern", "id": index_id, "name": ref_name}],
                "state": {
                    "visualization": viz,
                    "query": {"query": query, "language": "kuery"},
                    "filters": [],
                    "datasourceStates": {
                        "formBased": {
                            "layers": {
                                layer_id: {
                                    "columns": {col_id: col},
                                    "columnOrder": [col_id],
                                    "sampling": 1,
                                    "ignoreGlobalFilters": False,
                                    "incompleteColumns": {},
                                }
                            }
                        },
                        "indexpattern": {"layers": {}},
                        "textBased": {"layers": {}},
                    },
                    "internalReferences": [],
                    "adHocDataViews": {},
                },
            },
            "enhancements": {},
            "title": title,
            "description": description,
        },
    }
    refs = [{"name": f"{panel_id}:{ref_name}", "type": "index-pattern", "id": index_id}]
    return panel, refs


def make_lens_pie_panel(panel_id, grid, title, description, index_id, group_field, group_label, metric_op="count", metric_field=None, metric_label="Số cụm", query=""):
    layer_id = uid()
    grp_id = uid()
    met_id = uid()

    met_col = {
        "label": metric_label,
        "dataType": "number",
        "operationType": metric_op,
        "isBucketed": False,
        "scale": "ratio",
        "params": {"emptyAsNull": True},
        "customLabel": True,
    }
    if metric_field:
        met_col["sourceField"] = metric_field

    grp_col = {
        "label": group_label,
        "dataType": "string",
        "operationType": "terms",
        "scale": "ordinal",
        "sourceField": group_field,
        "isBucketed": True,
        "customLabel": True,
        "params": {
            "size": 10,
            "orderBy": {"type": "column", "columnId": met_id},
            "orderDirection": "desc",
            "otherBucket": False,
            "missingBucket": False,
        },
    }

    ref_name = f"indexpattern-datasource-layer-{layer_id}"
    panel = {
        "type": "lens",
        "gridData": {**grid, "i": panel_id},
        "panelIndex": panel_id,
        "embeddableConfig": {
            "attributes": {
                "title": title,
                "description": description,
                "visualizationType": "lnsPie",
                "type": "lens",
                "references": [{"type": "index-pattern", "id": index_id, "name": ref_name}],
                "state": {
                    "visualization": {
                        "shape": "donut",
                        "layers": [{
                            "layerId": layer_id,
                            "primaryGroups": [grp_id],
                            "metrics": [met_id],
                            "numberDisplay": "percent",
                            "categoryDisplay": "default",
                            "legendDisplay": "show",
                            "legendPosition": "bottom",
                            "nestedLegend": False,
                            "layerType": "data",
                        }],
                    },
                    "query": {"query": query, "language": "kuery"},
                    "filters": [],
                    "datasourceStates": {
                        "formBased": {
                            "layers": {
                                layer_id: {
                                    "columns": {grp_id: grp_col, met_id: met_col},
                                    "columnOrder": [grp_id, met_id],
                                    "sampling": 1,
                                    "ignoreGlobalFilters": False,
                                    "incompleteColumns": {},
                                }
                            }
                        },
                        "indexpattern": {"layers": {}},
                        "textBased": {"layers": {}},
                    },
                    "internalReferences": [],
                    "adHocDataViews": {},
                },
            },
            "enhancements": {},
            "title": title,
            "description": description,
        },
    }
    refs = [{"name": f"{panel_id}:{ref_name}", "type": "index-pattern", "id": index_id}]
    return panel, refs


def make_lens_hourly_dual_panel(panel_id, grid, title, description, index_id):
    """Biểu đồ kết hợp Cột (số ô Geohash hoạt động) + Đường (tốc độ TB khi chạy, km/h) qua 24 giờ."""
    l1, l2 = uid(), uid()
    x1, y1 = uid(), uid()
    x2, y2 = uid(), uid()
    ref1 = f"indexpattern-datasource-layer-{l1}"
    ref2 = f"indexpattern-datasource-layer-{l2}"

    def dh_col():
        return {
            "label": "Khung giờ trong ngày (giờ VN, bước 1 giờ)",
            "dataType": "date",
            "operationType": "date_histogram",
            "sourceField": "slot_time",
            "isBucketed": True,
            "scale": "interval",
            "customLabel": True,
            "params": {"interval": "1h", "includeEmptyRows": True, "dropPartials": False},
        }

    panel = {
        "type": "lens",
        "gridData": {**grid, "i": panel_id},
        "panelIndex": panel_id,
        "embeddableConfig": {
            "attributes": {
                "title": title,
                "description": description,
                "visualizationType": "lnsXY",
                "type": "lens",
                "references": [
                    {"type": "index-pattern", "id": index_id, "name": ref1},
                    {"type": "index-pattern", "id": index_id, "name": ref2},
                ],
                "state": {
                    "visualization": {
                        "legend": {"isVisible": True, "position": "top"},
                        "valueLabels": "hide",
                        "preferredSeriesType": "bar",
                        "axisTitlesVisibilitySettings": {"x": True, "yLeft": True, "yRight": True},
                        "layers": [
                            {
                                "layerId": l1,
                                "accessors": [y1],
                                "position": "top",
                                "seriesType": "bar",
                                "showGridlines": False,
                                "layerType": "data",
                                "xAccessor": x1,
                                "yConfig": [{"forAccessor": y1, "axisMode": "left", "color": "#54B399"}],
                            },
                            {
                                "layerId": l2,
                                "accessors": [y2],
                                "position": "top",
                                "seriesType": "line",
                                "showGridlines": False,
                                "layerType": "data",
                                "xAccessor": x2,
                                "yConfig": [{"forAccessor": y2, "axisMode": "right", "color": "#D36086"}],
                            },
                        ],
                    },
                    "query": {"query": "", "language": "kuery"},
                    "filters": [],
                    "datasourceStates": {
                        "formBased": {
                            "layers": {
                                l1: {
                                    "columns": {
                                        x1: dh_col(),
                                        y1: {
                                            "label": "Số ô Geohash6 hoạt động (ô)",
                                            "dataType": "number",
                                            "operationType": "count",
                                            "sourceField": "geohash",
                                            "isBucketed": False,
                                            "scale": "ratio",
                                            "customLabel": True,
                                            "params": {"emptyAsNull": True},
                                        },
                                    },
                                    "columnOrder": [x1, y1],
                                    "sampling": 1,
                                    "ignoreGlobalFilters": False,
                                    "incompleteColumns": {},
                                },
                                l2: {
                                    "columns": {
                                        x2: dh_col(),
                                        y2: {
                                            "label": "Tốc độ TB khi chạy (km/h)",
                                            "dataType": "number",
                                            "operationType": "average",
                                            "sourceField": "avg_moving_speed",
                                            "isBucketed": False,
                                            "scale": "ratio",
                                            "customLabel": True,
                                            "params": {"emptyAsNull": True},
                                        },
                                    },
                                    "columnOrder": [x2, y2],
                                    "sampling": 1,
                                    "ignoreGlobalFilters": False,
                                    "incompleteColumns": {},
                                },
                            }
                        },
                        "indexpattern": {"layers": {}},
                        "textBased": {"layers": {}},
                    },
                    "internalReferences": [],
                    "adHocDataViews": {},
                },
            },
            "enhancements": {},
            "title": title,
            "description": description,
        },
    }
    refs = [
        {"name": f"{panel_id}:{ref1}", "type": "index-pattern", "id": index_id},
        {"name": f"{panel_id}:{ref2}", "type": "index-pattern", "id": index_id},
    ]
    return panel, refs


def make_lens_heatmap_matrix_panel(panel_id, grid, title, description, index_id):
    """Ma trận Lens Heatmap: Trục X = 24 giờ, Trục Y = Top 15 ô Geohash6, Màu = Số xe duy nhất."""
    layer_id = uid()
    x_id, y_id, v_id = uid(), uid(), uid()
    ref_name = f"indexpattern-datasource-layer-{layer_id}"

    panel = {
        "type": "lens",
        "gridData": {**grid, "i": panel_id},
        "panelIndex": panel_id,
        "embeddableConfig": {
            "attributes": {
                "title": title,
                "description": description,
                "visualizationType": "lnsHeatmap",
                "type": "lens",
                "references": [{"type": "index-pattern", "id": index_id, "name": ref_name}],
                "state": {
                    "visualization": {
                        "layerId": layer_id,
                        "layerType": "data",
                        "xAccessor": x_id,
                        "yAccessor": y_id,
                        "valueAccessor": v_id,
                        "gridConfig": {
                            "isCellLabelVisible": True,
                            "isXAxisLabelVisible": True,
                            "isXAxisTitleVisible": True,
                            "isYAxisLabelVisible": True,
                            "isYAxisTitleVisible": True,
                            "type": "heatmap_grid",
                        },
                        "legend": {"isVisible": True, "position": "right", "type": "heatmap_legend"},
                    },
                    "query": {"query": "", "language": "kuery"},
                    "filters": [],
                    "datasourceStates": {
                        "formBased": {
                            "layers": {
                                layer_id: {
                                    "columns": {
                                        x_id: {
                                            "label": "Khung giờ (giờ VN, bước 1 giờ)",
                                            "dataType": "date",
                                            "operationType": "date_histogram",
                                            "sourceField": "slot_time",
                                            "isBucketed": True,
                                            "scale": "interval",
                                            "customLabel": True,
                                            "params": {"interval": "1h", "includeEmptyRows": True, "dropPartials": False},
                                        },
                                        y_id: {
                                            "label": "Mã ô Geohash6 (Top 15 theo số xe)",
                                            "dataType": "string",
                                            "operationType": "terms",
                                            "sourceField": "geohash",
                                            "isBucketed": True,
                                            "scale": "ordinal",
                                            "customLabel": True,
                                            "params": {
                                                "size": 15,
                                                "orderBy": {"type": "column", "columnId": v_id},
                                                "orderDirection": "desc",
                                                "otherBucket": False,
                                                "missingBucket": False,
                                                "accuracyMode": True,
                                            },
                                        },
                                        v_id: {
                                            "label": "Số xe duy nhất (xe)",
                                            "dataType": "number",
                                            "operationType": "max",
                                            "sourceField": "n_vehicles",
                                            "isBucketed": False,
                                            "scale": "ratio",
                                            "customLabel": True,
                                            "params": {"emptyAsNull": True},
                                        },
                                    },
                                    "columnOrder": [x_id, y_id, v_id],
                                    "sampling": 1,
                                    "ignoreGlobalFilters": False,
                                    "incompleteColumns": {},
                                }
                            }
                        },
                        "indexpattern": {"layers": {}},
                        "textBased": {"layers": {}},
                    },
                    "internalReferences": [],
                    "adHocDataViews": {},
                },
            },
            "enhancements": {},
            "title": title,
            "description": description,
        },
    }
    refs = [{"name": f"{panel_id}:{ref_name}", "type": "index-pattern", "id": index_id}]
    return panel, refs


def save_search_and_make_panel(kibana_url, search_id, panel_id, grid, title, description, index_id, columns, sort, query=""):
    """Tạo Saved Search (bảng Discover chuẩn của Kibana) và nhúng vào Dashboard."""
    body = {
        "attributes": {
            "title": title,
            "description": description,
            "hits": 0,
            "columns": columns,
            "sort": sort,
            "grid": {},
            "hideChart": True,
            "isTextBasedQuery": False,
            "usesAdHocDataView": False,
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": json.dumps({
                    "query": {"query": query, "language": "kuery"},
                    "filter": [],
                    "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index",
                }, ensure_ascii=False),
            },
        },
        "references": [{
            "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
            "type": "index-pattern",
            "id": index_id,
        }],
    }
    st, res = kbn_call(kibana_url, "POST", f"/api/saved_objects/search/{search_id}?overwrite=true", body)
    if st >= 300:
        raise SystemExit(f"[Kibana] Lỗi tạo saved search {search_id}: {st} {str(res)[:400]}")

    ref_name = f"panel_{panel_id}"
    panel = {
        "type": "search",
        "gridData": {**grid, "i": panel_id},
        "panelIndex": panel_id,
        "panelRefName": ref_name,
        "embeddableConfig": {
            "enhancements": {},
            "title": title,
            "description": description,
        },
    }
    refs = [{"name": ref_name, "type": "search", "id": search_id}]
    return panel, refs


def save_dashboard(kibana_url, dash_id, title, description, panels, refs, time_from=None, time_to=None):
    attrs = {
        "title": title,
        "description": description,
        "hits": 0,
        "panelsJSON": json.dumps(panels, ensure_ascii=False),
        "optionsJSON": json.dumps({
            "useMargins": True,
            "syncColors": False,
            "syncCursor": True,
            "syncTooltips": False,
            "hidePanelTitles": False,
        }),
        "timeRestore": bool(time_from and time_to),
        "kibanaSavedObjectMeta": {
            "searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []}),
        },
    }
    if time_from and time_to:
        attrs["timeFrom"] = time_from
        attrs["timeTo"] = time_to
    body = {"attributes": attrs, "references": refs}
    st, res = kbn_call(kibana_url, "POST", f"/api/saved_objects/dashboard/{dash_id}?overwrite=true", body)
    if st >= 300:
        raise SystemExit(f"[Kibana] Lỗi tạo dashboard {dash_id}: {st} {str(res)[:400]}")
    print(f"[Kibana] Đã cập nhật dashboard: {title}")
    print(f"         URL: {kibana_url.rstrip('/')}/app/dashboards#/view/{dash_id}")


# =====================================================================
# BÀI TOÁN 1: HEATMAP KHU VỰC VÀ KHUNG GIỜ (GEOHASH)
# =====================================================================
def build_bt1_dashboard(kibana_url):
    panels, refs = [], []

    def add(pair):
        panels.append(pair[0])
        refs.extend(pair[1])

    # Hàng 0: Banner giới thiệu & hướng dẫn đọc
    bt1_intro = """### Module 1 — Heatmap Mật Độ & Tốc Độ Phương Tiện Theo Khu Vực / Khung Giờ (Geohash)
**Mục tiêu:** Quan sát sự phân bố mật độ xe tải và tốc độ di chuyển theo từng ô không gian và 24 khung giờ trong ngày để nhận diện khu vực hoạt động dày và khu vực có tốc độ di chuyển chậm.

- **Phạm vi dữ liệu:** Ngày **05/07/2022** (00h–23h, múi giờ Việt Nam `Asia/Ho_Chi_Minh`), tổng hợp từ `2.748.873` điểm GPS sạch của `1.774` xe (`silver/stream_points`). Bảng Delta `gold/area_hourly_geohash` có `180.742` dòng (`29.887` ô); Elasticsearch hiển thị **Top 100.000 dòng** có nhiều xe/bản ghi nhất (`19.075` ô Geohash6).
- **Cách chia không gian & thời gian:** Chia lưới bằng **Geohash độ chính xác 6** (`ST_GeoHash`, mỗi ô ≈ **1,22 km × 0,61 km**, tâm ô giải mã bằng `ST_PointFromGeoHash`) — **không chia theo ranh giới hành chính** (`Địa chỉ đại diện` chỉ lấy tham khảo từ dữ liệu GPS gốc, trống ở ~19,9% dòng). Thời gian gom theo **từng khung 1 giờ tròn**.
- **Phân biệt chỉ số:** **Số bản ghi GPS** (số điểm thiết bị gửi) ≠ **Số xe duy nhất** (đếm mỗi xe 1 lần trong ô×giờ) ≠ **Số xe đang chạy** (`speed ≥ 3 km/h`). **Tốc độ TB khi chạy** chỉ tính điểm `≥ 3 km/h` (trống ở `9.348` dòng có toàn xe đứng yên).
- **Lưu ý diễn giải:** **Tỉ lệ di chuyển chậm** = phần trăm điểm `3 ≤ speed < 15 km/h` trên tổng điểm đang chạy. Tốc độ thấp có thể do xe ra/vào cổng, đường hẹp, đèn đỏ hoặc mật độ cao — **chưa đủ căn cứ kết luận là ùn tắc giao thông**. *(Bấm biểu tượng **(i)** ở góc mỗi biểu đồ để xem công thức chi tiết.)*"""

    add(save_markdown_and_make_panel(
        kibana_url, "batch-bt1-guide-md", uid(),
        {"x": 0, "y": 0, "w": 48, "h": 9},
        "Giới thiệu & Hướng dẫn đọc – Module 1",
        bt1_intro, font_size=11, hide_title=True,
    ))

    # Hàng 1: 4 KPI cards
    add(make_lens_metric_panel(
        uid(), {"x": 0, "y": 9, "w": 12, "h": 6},
        "Số ô Geohash6 hoạt động",
        "Đếm số mã ô Geohash độ dài 6 (~1,22 × 0,61 km) duy nhất có trong tập Top 100.000 dòng trên Elasticsearch (toàn bộ bảng Delta có 29.887 ô).",
        "gps-batch-heatmap", "unique_count", "geohash", "Ô Geohash6 duy nhất",
        subtitle="Trong Top 100.000 ô×giờ trên ES",
    ))
    add(make_lens_metric_panel(
        uid(), {"x": 12, "y": 9, "w": 12, "h": 6},
        "Mật độ cao nhất (xe / ô × giờ)",
        "Giá trị lớn nhất của số xe duy nhất (countDistinct vehicle_key) xuất hiện trong cùng 1 ô Geohash6 và cùng 1 khung giờ ngày 05/07/2022.",
        "gps-batch-heatmap", "max", "n_vehicles", "Max số xe / ô×giờ",
        subtitle="Đơn vị: xe duy nhất",
    ))
    add(make_lens_metric_panel(
        uid(), {"x": 24, "y": 9, "w": 12, "h": 6},
        "Tốc độ TB khi chạy (km/h)",
        "Trung bình cộng của cột avg_moving_speed (chỉ tính các điểm GPS có speed ≥ 3 km/h, bỏ qua 9.348 dòng không có điểm đang chạy). Đơn vị: km/h.",
        "gps-batch-heatmap", "average", "avg_moving_speed", "Tốc độ TB khi chạy (km/h)",
        subtitle="Chỉ tính điểm speed ≥ 3 km/h",
    ))
    add(make_lens_metric_panel(
        uid(), {"x": 36, "y": 9, "w": 12, "h": 6},
        "Tỉ lệ di chuyển chậm TB (<15 km/h)",
        "Trung bình tỉ lệ điểm đang chạy chậm (3 ≤ speed < 15 km/h) trên tổng điểm đang chạy (speed ≥ 3 km/h). Không tự đồng nghĩa ùn tắc giao thông.",
        "gps-batch-heatmap", "average", "congestion_ratio", "Tỉ lệ di chuyển chậm TB",
        subtitle="3 ≤ speed < 15 km/h trên điểm chạy",
    ))

    # Hàng 2: 2 Bản đồ song song
    hm_layer = make_geo_heatmap_layer(
        ref_name="layer_1_source_index_pattern",
        label="Cường độ mật độ xe (tổng số xe theo ô Geohash6)",
        field="n_vehicles",
        agg_type="sum",
        resolution="SUPER_FINE",
    )
    add(make_map_panel(
        uid(), {"x": 0, "y": 15, "w": 24, "h": 19},
        "Bản đồ nhiệt mật độ hoạt động phương tiện toàn quốc (Geohash6)",
        "Phân bố không gian theo tâm ô Geohash6 (~1,22 × 0,61 km), trọng số = tổng số xe duy nhất cộng dồn các khung giờ. Thang màu: Xanh lam (mật độ thấp) → Vàng → Đỏ (mật độ tập trung cao). Dùng chuột zoom để xem chi tiết từng vùng.",
        "gps-batch-heatmap",
        hm_layer,
        base_map_state(center_lat=15.8, center_lon=106.9, zoom=4.8, time_aware=True),
    ))

    slow_layer = make_geo_grid_points_layer(
        ref_name="layer_1_source_index_pattern",
        label="Tỉ lệ di chuyển chậm TB (ô có ≥ 5 xe chạy)",
        color_metric_name="avg_of_congestion_ratio",
        size_metric_name="avg_of_congestion_ratio",
        metrics=[
            {"type": "avg", "field": "congestion_ratio"},
            {"type": "avg", "field": "avg_moving_speed"},
            {"type": "sum", "field": "n_vehicles"},
        ],
        resolution="FINE",
        query="n_moving_vehicles >= 5",
    )
    add(make_map_panel(
        uid(), {"x": 24, "y": 15, "w": 24, "h": 19},
        "Bản đồ khu vực có tỉ lệ di chuyển chậm cao (lọc ≥ 5 xe chạy)",
        "Phóng sẵn khu vực TP.HCM – Bình Dương – Đồng Nai (có thể zoom ra toàn quốc). Bộ lọc: n_moving_vehicles ≥ 5 để loại ô ít xe. Màu sắc (Xanh → Vàng → Đỏ) và kích thước chấm tỉ lệ thuận với Tỉ lệ di chuyển chậm (<15 km/h). Lưu ý: tốc độ thấp không tự đồng nghĩa ùn tắc giao thông.",
        "gps-batch-heatmap",
        slow_layer,
        base_map_state(center_lat=10.85, center_lon=106.78, zoom=9.5, query="n_moving_vehicles >= 5", time_aware=True),
    ))

    # Hàng 3: Biểu đồ 24h + Ma trận Heatmap Geohash × Giờ
    add(make_lens_hourly_dual_panel(
        uid(), {"x": 0, "y": 34, "w": 24, "h": 16},
        "Diễn biến 24 giờ: Độ phủ ô hoạt động vs Tốc độ TB khi chạy",
        "Trục X: 24 khung giờ ngày 05/07/2022 (giờ VN). Trục Y trái (cột xanh): số ô Geohash6 có xe hoạt động trong giờ đó. Trục Y phải (đường hồng): tốc độ TB khi chạy (km/h, chỉ tính điểm ≥ 3 km/h). Khi số ô hoạt động tăng mạnh ban ngày (07h–17h), tốc độ chạy TB giảm so với ban đêm (00h–04h).",
        "gps-batch-heatmap",
    ))
    add(make_lens_heatmap_matrix_panel(
        uid(), {"x": 24, "y": 34, "w": 24, "h": 16},
        "Ma trận khu vực × khung giờ: Top 15 ô Geohash6 đông xe nhất",
        "Trục X: 24 khung giờ (1 giờ/cột). Trục Y: 15 mã ô Geohash6 có số xe duy nhất cao nhất trong ngày (bật accuracyMode để xếp hạng chính xác). Giá trị & màu sắc mỗi ô = số xe duy nhất trong ô×giờ (màu đậm = nhiều xe hơn). Tra cứu tên khu vực tương ứng của mã Geohash ở bảng bên dưới.",
        "gps-batch-heatmap",
    ))

    # Hàng 4: 2 Bảng xếp hạng
    add(save_search_and_make_panel(
        kibana_url,
        search_id="batch-bt1-top-density-table",
        panel_id=uid(),
        grid={"x": 0, "y": 50, "w": 24, "h": 16},
        title="Bảng xếp hạng khu vực × giờ có mật độ xe cao nhất",
        description="Sắp xếp giảm dần theo Số xe duy nhất, sau đó theo Số bản ghi GPS. Cột Địa chỉ đại diện lấy từ Note.Address của thiết bị GPS (hiển thị '-' nếu dữ liệu gốc không có địa chỉ).",
        index_id="gps-batch-heatmap",
        columns=["hour_of_day", "geohash", "n_vehicles", "n_points", "avg_speed", "avg_moving_speed", "congestion_ratio", "sample_address"],
        sort=[["n_vehicles", "desc"], ["n_points", "desc"]],
    ))
    add(save_search_and_make_panel(
        kibana_url,
        search_id="batch-bt1-top-congestion-table",
        panel_id=uid(),
        grid={"x": 24, "y": 50, "w": 24, "h": 16},
        title="Bảng xếp hạng khu vực × giờ di chuyển chậm nhất (lọc ≥ 10 xe chạy)",
        description="Bộ lọc: Số xe đang chạy ≥ 10 để loại nhiễu từ các ô ít xe. Sắp xếp giảm dần theo Tỉ lệ di chuyển chậm (<15 km/h). Giá trị cao phản ánh xe di chuyển chậm trong khu vực (có thể do xếp hàng, đường nội bộ, giao cắt), chưa đủ căn cứ khẳng định ùn tắc giao thông.",
        index_id="gps-batch-heatmap",
        columns=["hour_of_day", "geohash", "n_moving_vehicles", "avg_moving_speed", "congestion_ratio", "sample_address"],
        sort=[["congestion_ratio", "desc"], ["n_moving_vehicles", "desc"]],
        query="n_moving_vehicles >= 10",
    ))

    save_dashboard(
        kibana_url,
        "batch-bt1-heatmap-geohash",
        "Bài toán 1: Heatmap khu vực / khung giờ (Geohash)",
        "Spatial binning bằng Apache Sedona ST_GeoHash (precision=6, ~1,22 × 0,61 km) theo 24 khung giờ ngày 05/07/2022.",
        panels,
        refs,
        time_from="2022-07-04T16:00:00.000Z",
        time_to="2022-07-05T17:59:59.000Z",
    )


# =====================================================================
# BÀI TOÁN 2: PHÂN CỤM ĐIỂM DỪNG PHỔ BIẾN (DBSCAN)
# =====================================================================
def build_bt2_dashboard(kibana_url):
    panels, refs = [], []

    def add(pair):
        panels.append(pair[0])
        refs.extend(pair[1])

    # Hàng 0: Banner giới thiệu & quy trình xử lý
    bt2_intro = """### Module 2 — Phân Cụm Điểm Dừng Phổ Biến (Stop Point Clustering bằng DBSCAN)
**Mục tiêu:** Tự động phát hiện các vị trí tập trung nhiều lượt dừng đỗ lặp lại của đội xe từ tọa độ GPS thuần tuý, làm cơ sở khoanh vùng khu vực dừng thường xuyên để phục vụ khảo sát thực địa, tối ưu vận hành và hỗ trợ phát hiện dừng đỗ ngoài vùng quen thuộc.

- **Bước 1 – Xác định điểm dừng (`extract_stays.py`, thuật toán Gaps-and-Islands):** Lọc chuỗi điểm liên tiếp có `speed < 3 km/h`, khoảng cách giữa 2 điểm liên tiếp `≤ 150 m`, khoảng trống tối đa `≤ 12 giờ`, kéo dài `≥ 15 phút` (`≥ 2` điểm GPS); tọa độ đại diện = **trung vị `(median lat, lon)`** → thu được **`9.660` lượt dừng** từ `1.448` xe (ngày 05/07/2022).
- **Bước 2 – Phân cụm không gian (`cluster_stops.py`, DBSCAN Haversine):** Dùng `scikit-learn DBSCAN` với khoảng cách mặt cầu (`metric="haversine"`, `algorithm="ball_tree"`), bán kính lân cận **`eps = 300 m`**, mật độ tối thiểu **`min_samples = 5` lượt dừng**, và lọc giữ cụm có **`≥ 2` xe duy nhất** → thu được **`348` cụm phổ biến** (`4.717` lượt dừng = `48,8%`).
- **Điểm nhiễu (`cluster_id = -1`, Noise Point):** **`4.943` lượt dừng (`51,2%`)** không đạt mật độ cụm hoặc chỉ có 1 xe bị DBSCAN tự động loại khỏi bảng/bản đồ 348 cụm (vẫn được lưu trong `silver/stays_clustered` với `cluster_id = -1`).
- **Lưu ý khoa học:** Phân nhóm màu chỉ dựa trên **ngưỡng định lượng** (số xe & thời lượng dừng TB), và cột địa chỉ chỉ trích nguyên văn từ dữ liệu GPS (trống ở `45/348` cụm = `12,9%`). **Không tự suy diễn chức năng thực tế của địa điểm (kho hàng, bãi xe, trạm trung chuyển)** nếu chưa xác minh thực địa."""

    add(save_markdown_and_make_panel(
        kibana_url, "batch-bt2-guide-md", uid(),
        {"x": 0, "y": 0, "w": 48, "h": 10},
        "Giới thiệu & Hướng dẫn đọc – Module 2",
        bt2_intro, font_size=11, hide_title=True,
    ))

    # Hàng 1: 3 KPI cards
    add(make_lens_metric_panel(
        uid(), {"x": 0, "y": 10, "w": 16, "h": 6},
        "Số cụm điểm dừng phổ biến",
        "Tổng số cụm đạt điều kiện DBSCAN (eps = 300 m, min_samples = 5 lượt) và có ≥ 2 xe duy nhất dừng. Không tính điểm nhiễu (cluster_id = -1).",
        "gps-batch-stop-clusters", "count", "cluster_id", "Tổng số cụm (đã loại nhiễu)",
        subtitle="Từ 9.660 lượt dừng ban đầu (≥2 xe/cụm)",
    ))
    add(make_lens_metric_panel(
        uid(), {"x": 16, "y": 10, "w": 16, "h": 6},
        "Tổng lượt dừng thuộc 348 cụm",
        "Tổng số đoạn dừng (≥ 15 phút, speed < 3 km/h) thuộc 348 cụm phổ biến (chiếm 48,8% trong 9.660 lượt dừng; 4.943 lượt còn lại là điểm nhiễu -1).",
        "gps-batch-stop-clusters", "sum", "n_visits", "Tổng lượt dừng trong cụm",
        subtitle="48,8% tổng lượt dừng (51,2% là nhiễu)",
    ))
    add(make_lens_metric_panel(
        uid(), {"x": 32, "y": 10, "w": 16, "h": 6},
        "Thời lượng dừng TB mỗi cụm (phút)",
        "Trung bình cộng của cột avg_duration_min trên 348 cụm điểm dừng phổ biến (đơn vị: phút). Xem thêm cột Dừng trung vị (median) trong tooltip/bảng để tránh bị kéo lệch bởi các lượt dừng rất dài.",
        "gps-batch-stop-clusters", "average", "avg_duration_min", "Thời lượng dừng TB (phút)",
        subtitle="Trung bình trên 348 cụm (đơn vị: phút)",
    ))

    # Hàng 2: Bản đồ cụm DBSCAN + Biểu đồ Donut
    map_layer = make_es_search_layer(
        ref_name="layer_1_source_index_pattern",
        label="348 cụm điểm dừng (màu = nhóm quy mô, cỡ = số xe)",
        tooltip_fields=["cluster_id", "stop_type", "n_vehicles", "n_visits", "avg_duration_min", "median_duration_min", "radius_p90_m", "top_address"],
        color_field="stop_type",
        color_type="CATEGORICAL",
        size_field="n_vehicles",
        min_size=7,
        max_size=26,
        sort_field="n_vehicles",
        doc_limit=1000,
    )
    add(make_map_panel(
        uid(), {"x": 0, "y": 16, "w": 31, "h": 19},
        "Bản đồ 348 cụm điểm dừng phổ biến (DBSCAN Haversine)",
        "Mỗi chấm tròn đặt tại Tâm cụm (median lat, lon). Kích thước chấm tỉ lệ thuận với Số xe duy nhất dừng tại cụm. Màu sắc phân biệt 4 nhóm quy mô định lượng (xem chú giải ở biểu đồ bên cạnh). Điểm nhiễu (cluster_id = -1) không hiển thị trên bản đồ này. Rê chuột vào từng chấm để xem chi tiết.",
        "gps-batch-stop-clusters",
        map_layer,
        base_map_state(center_lat=15.8, center_lon=106.9, zoom=4.8, time_aware=False),
    ))
    add(make_lens_pie_panel(
        uid(), {"x": 31, "y": 16, "w": 17, "h": 19},
        "Chú giải & tỉ lệ 4 nhóm quy mô cụm (348 cụm)",
        "Phân nhóm định lượng theo quy tắc cố định trong cluster_stops.py: (1) Mật độ cao & dừng lâu: ≥10 xe và TB ≥60 phút; (2) Dừng kéo dài: TB ≥180 phút (<10 xe); (3) Nhiều xe dừng ngắn/TB: ≥5 xe còn lại; (4) Quy mô nhỏ: 2–4 xe. Nhãn chỉ mô tả thống kê, không khẳng định chức năng địa điểm.",
        "gps-batch-stop-clusters",
        "stop_type", "Nhóm quy mô cụm", "count", "cluster_id", "Số cụm",
    ))

    # Hàng 3: Bảng giải thích trường & cách đọc (ngắn gọn, dễ nhìn khi thuyết trình)
    bt2_legend = """**Cách đọc bản đồ & bảng kết quả bên dưới:**
| Thành phần | Ý nghĩa thực tế trong hệ thống |
|---|---|
| **Mã cụm (`0` → `347`)** | Đánh số liên tục theo **Số xe duy nhất** giảm dần (`0` là cụm đông xe nhất: 40 xe). Điểm nhiễu mang mã `-1` đã được tách riêng. |
| **Tâm cụm & Bán kính p90 (m)** | Tâm = trung vị `(lat, lon)` để chống nhiễu trôi GPS. Bán kính p90 = khoảng cách từ tâm bao phủ 90% lượt dừng trong cụm (DBSCAN cho phép cụm kéo dài theo cụm mật độ nên bán kính p90 có thể lớn hơn `eps = 300 m`). |
| **Nhóm quy mô cụm** | Phân nhóm thuần định lượng theo ngưỡng `(số xe, thời lượng dừng TB)` — **không phải nhãn chức năng nghiệp vụ đã xác minh**. |
| **Địa chỉ phổ biến nhất** | Chuỗi `Note.Address` xuất hiện nhiều nhất từ thiết bị GPS trong cụm; hiển thị `-` ở 45 cụm thiếu dữ liệu địa chỉ. |"""

    add(save_markdown_and_make_panel(
        kibana_url, "batch-bt2-legend-md", uid(),
        {"x": 0, "y": 35, "w": 48, "h": 8},
        "Chú giải chỉ số – Module 2",
        bt2_legend, font_size=11, hide_title=True,
    ))

    # Hàng 4: Bảng xếp hạng cụm điểm dừng
    add(save_search_and_make_panel(
        kibana_url,
        search_id="batch-bt2-top-clusters-table",
        panel_id=uid(),
        grid={"x": 0, "y": 43, "w": 48, "h": 16},
        title="Bảng xếp hạng 348 cụm điểm dừng phổ biến (sắp theo Số xe duy nhất)",
        description="Hiển thị toàn bộ 348 cụm sau khi loại nhiễu (-1), sắp xếp giảm dần theo Số xe duy nhất rồi đến Tổng lượt dừng. Bấm mũi tên đầu dòng để xem thêm Dừng trung vị (phút), Tổng thời gian dừng (giờ) và Mã ô Geohash6.",
        index_id="gps-batch-stop-clusters",
        columns=["cluster_id", "stop_type", "n_vehicles", "n_visits", "avg_duration_min", "median_duration_min", "radius_p90_m", "top_address"],
        sort=[["n_vehicles", "desc"], ["n_visits", "desc"]],
    ))

    save_dashboard(
        kibana_url,
        "batch-bt2-stop-clusters",
        "Bài toán 2: Phân cụm điểm dừng phổ biến (DBSCAN)",
        "Phân cụm không gian các đoạn dừng (≥15 phút, <3 km/h) bằng DBSCAN Haversine (eps=300 m, min_samples=5, ≥2 xe/cụm).",
        panels,
        refs,
    )


# =====================================================================
# BÀI TOÁN 3: PAGERANK TUYẾN ĐƯỜNG VÀ ĐIỂM QUAN TRỌNG (GRAPHFRAMES)
# =====================================================================
def build_bt3_dashboard(kibana_url):
    panels, refs = [], []

    def add(pair):
        panels.append(pair[0])
        refs.extend(pair[1])

    # Hàng 0: Banner giới thiệu & cách hình thành đồ thị
    bt3_intro = """### Module 3 — Xếp Hạng Tầm Quan Trọng Điểm & Tuyến Di Chuyển (Weighted PageRank – Spark GraphFrames)
**Mục tiêu:** Mô hình hoá mạng lưới di chuyển của đội xe dưới dạng đồ thị có hướng có trọng số và chạy thuật toán **PageRank** (Spark GraphFrames / GraphX, `resetProbability = 0,15`, `damping = 0,85`, `maxIter = 20`) để nhận diện các nút giữ vai trò kết nối quan trọng trong mạng lưới.

- **2 góc nhìn đồ thị từ dữ liệu ngày 05/07/2022 (`pagerank_routes.py`):**
  1. **Đồ thị Cụm điểm dừng (`cluster`: `312` đỉnh, `824` cạnh):** **Node** = cụm phổ biến từ Module 2 có ít nhất 1 lượt chuyển cụm (`36` cụm cô lập không có cạnh nối không vào đồ thị); **Edge** = lượt xe đi liên tiếp từ cụm `A → B` (`A ≠ B`, chênh lệch thời gian `≤ 24 giờ`); **Edge Weight** = số xe duy nhất đi qua cạnh (`weight ≥ 1`).
  2. **Đồ thị Ô lưới khu vực (`geohash`: `3.518` đỉnh, `8.315` cạnh):** **Node** = ô Geohash5 (~4,9 km × 4,9 km); **Edge** = xe chạy chuyển ô liên tiếp `A → B` (`≤ 30 phút`); **Edge Weight** = số xe duy nhất chuyển ô (`weight ≥ 1`).
- **Cách tính Weighted PageRank:** Mỗi cạnh `(A → B)` được nhân bản song song theo `weight` (giới hạn tối đa 200) trước khi chạy `GraphFrame.pageRank`, giúp xác suất chuyển từ `A` sang `B` tỉ lệ đúng bằng `weight(A→B) / tổng weight đi ra từ A`.
- **Phân biệt quan trọng:** **PageRank cao phản ánh vị trí kết nối cấu trúc trong đồ thị** (được các nút quan trọng hoặc nhóm liên kết khép kín trỏ tới) — **KHÔNG đồng nghĩa với lưu lượng xe cao nhất và KHÔNG phải chỉ báo ùn tắc giao thông**. *(Bản đồ bên dưới hiển thị vị trí **Node**; hướng và trọng số **Edge** xem tại 2 bảng cạnh bên dưới.)*"""

    add(save_markdown_and_make_panel(
        kibana_url, "batch-bt3-guide-md", uid(),
        {"x": 0, "y": 0, "w": 48, "h": 11},
        "Giới thiệu & Hướng dẫn đọc – Module 3",
        bt3_intro, font_size=11, hide_title=True,
    ))

    # Hàng 1: 4 KPI cards
    add(make_lens_metric_panel(
        uid(), {"x": 0, "y": 11, "w": 12, "h": 6},
        "Đỉnh đồ thị Cụm dừng (Node)",
        "Số cụm điểm dừng từ Module 2 có tham gia ít nhất 1 cạnh di chuyển liên cụm (312/348 cụm; 36 cụm còn lại không có cạnh nối).",
        "gps-batch-pagerank-nodes", "count", "node_id", "Số đỉnh (Cụm dừng)",
        query='node_type: "cluster"', subtitle="Có ít nhất 1 cạnh nối (312/348 cụm)",
    ))
    add(make_lens_metric_panel(
        uid(), {"x": 12, "y": 11, "w": 12, "h": 6},
        "Cạnh có hướng Cụm dừng (Edge)",
        "Số cặp cụm (Điểm đi → Điểm đến) khác nhau có ít nhất 1 xe di chuyển liên tiếp trong vòng ≤ 24 giờ (tổng 1.224 lượt di chuyển).",
        "gps-batch-pagerank-edges", "count", "doc_id", "Số cạnh (Cụm dừng)",
        query='node_type: "cluster"', subtitle="Tổng 1.224 lượt chuyển cụm",
    ))
    add(make_lens_metric_panel(
        uid(), {"x": 24, "y": 11, "w": 12, "h": 6},
        "Đỉnh đồ thị Ô lưới (Geohash5)",
        "Số ô Geohash độ dài 5 (~4,9 × 4,9 km) có xe di chuyển đi qua và kết nối với ít nhất 1 ô khác.",
        "gps-batch-pagerank-nodes", "count", "node_id", "Số đỉnh (Geohash5)",
        query='node_type: "geohash"', subtitle="Độ phân giải ~4,9 km × 4,9 km",
    ))
    add(make_lens_metric_panel(
        uid(), {"x": 36, "y": 11, "w": 12, "h": 6},
        "Cạnh chuyển ô (Geohash5 Edge)",
        "Số cặp ô Geohash5 liền kề/liên tiếp có xe chuyển ô trong ≤ 30 phút (tổng 60.799 lượt chuyển ô).",
        "gps-batch-pagerank-edges", "count", "doc_id", "Số cạnh (Geohash5)",
        query='node_type: "geohash"', subtitle="Tổng 60.799 lượt chuyển ô",
    ))

    # Hàng 2: 2 Bản đồ PageRank song song
    cluster_layer = make_es_search_layer(
        ref_name="layer_1_source_index_pattern",
        label="Nút Cụm điểm dừng (màu & cỡ = Điểm PageRank)",
        tooltip_fields=["rank", "node_id", "pagerank", "pagerank_norm", "in_degree", "weighted_in_degree", "out_degree", "weighted_out_degree", "top_address"],
        color_field="pagerank",
        color_type="ORDINAL",
        size_field="pagerank",
        min_size=7,
        max_size=26,
        sort_field="pagerank",
        doc_limit=500,
        query='node_type: "cluster"',
    )
    add(make_map_panel(
        uid(), {"x": 0, "y": 17, "w": 24, "h": 19},
        "Bản đồ PageRank — Đồ thị Cụm điểm dừng (312 đỉnh)",
        "Mỗi chấm tròn là 1 Cụm điểm dừng (Node). Màu sắc (Xanh lam → Vàng → Đỏ) và kích thước chấm đều tỉ lệ thuận với Điểm PageRank. Bản đồ chỉ biểu diễn Node (chưa vẽ đoạn thẳng cho Edge). Rê chuột xem Hạng, Điểm PageRank, Tỉ trọng %, Bậc vào/ra và Tổng xe vào/ra.",
        "gps-batch-pagerank-nodes",
        cluster_layer,
        base_map_state(center_lat=15.8, center_lon=106.9, zoom=4.8, query='node_type: "cluster"', time_aware=False),
    ))

    geohash_layer = make_es_search_layer(
        ref_name="layer_1_source_index_pattern",
        label="Nút Geohash5 (màu = PageRank, cỡ = Tổng xe vào, lọc ≥10 xe)",
        tooltip_fields=["rank", "node_id", "pagerank", "pagerank_norm", "in_degree", "weighted_in_degree", "out_degree", "weighted_out_degree", "top_address"],
        color_field="pagerank",
        color_type="ORDINAL",
        size_field="weighted_in_degree",
        min_size=6,
        max_size=22,
        sort_field="weighted_in_degree",
        doc_limit=1000,
        query='node_type: "geohash" and weighted_in_degree >= 10',
    )
    add(make_map_panel(
        uid(), {"x": 24, "y": 17, "w": 24, "h": 19},
        "Bản đồ PageRank — Đồ thị Ô lưới Geohash5 (lọc ≥ 10 xe đi vào)",
        "Mỗi chấm tròn là tâm 1 ô Geohash5 (~4,9 × 4,9 km). Bộ lọc: Tổng xe đi vào ≥ 10 (hiển thị 1.098/3.518 đỉnh) để loại nhiễu vùng thưa xe và hạn chế hiệu ứng rank sink cục bộ. Màu sắc (Xanh → Vàng → Đỏ) = Điểm PageRank; Kích thước chấm = Tổng xe đi vào (giúp so sánh trực quan PageRank vs lưu lượng).",
        "gps-batch-pagerank-nodes",
        geohash_layer,
        base_map_state(center_lat=15.8, center_lon=106.9, zoom=4.8, query='node_type: "geohash" and weighted_in_degree >= 10', time_aware=False),
    ))

    # Hàng 3: Chú giải thuật ngữ đồ thị & phân biệt PageRank vs Lưu lượng
    bt3_legend = """**Chú giải thuật ngữ đồ thị & cách đọc kết quả PageRank:**
| Chỉ số | Ý nghĩa thực tế |
|---|---|
| **Điểm PageRank & Tỉ trọng (%)** | Điểm đo tầm quan trọng cấu trúc của nút trong mạng (`resetProb = 0,15`, tổng điểm xấp xỉ số đỉnh `N`); **Tỉ trọng (%)** = `PageRank / Tổng PageRank` (tổng toàn đồ thị = 100%). **Hạng (`rank = 1`)** là nút có điểm cao nhất. |
| **Bậc vào / Bậc ra (`In/Out-degree`)** | Số nút khác nhau có cạnh đi vào / đi ra khỏi nút đang xét (đo độ đa dạng kết nối). |
| **Tổng xe vào / ra (`Weighted In/Out`)** | Tổng trọng số (`weight` = số xe duy nhất trên từng cạnh) đi vào / đi ra khỏi nút (đo quy mô lưu lượng). |
| **Lưu lượng cao ≠ PageRank cao** | Ví dụ thực tế trên dữ liệu: ở đồ thị Cụm dừng, cụm `#105` chỉ có `6` xe đi vào nhưng xếp **hạng #3 (`PR = 3,826`)**, cao hơn cụm `#2` có `18` xe đi vào (**hạng #4, `PR = 3,428`**) do cấu trúc liên kết cục bộ. Ở đồ thị Geohash5 với `min_edge_weight = 1`, một số ô ít xe thuộc nhánh khép kín vẫn có PR cao (hiệu ứng *rank sink*) — do đó cần đọc **kết hợp cả PageRank, Bậc vào và Tổng xe đi vào**. |"""

    add(save_markdown_and_make_panel(
        kibana_url, "batch-bt3-legend-md", uid(),
        {"x": 0, "y": 36, "w": 48, "h": 9},
        "Chú giải chỉ số đồ thị – Module 3",
        bt3_legend, font_size=11, hide_title=True,
    ))

    # Hàng 4: Bảng Top đỉnh PageRank (trái) + Bảng Top cạnh Cụm dừng (phải)
    add(save_search_and_make_panel(
        kibana_url,
        search_id="batch-bt3-top-cluster-nodes-table",
        panel_id=uid(),
        grid={"x": 0, "y": 45, "w": 24, "h": 16},
        title="Bảng xếp hạng Cụm điểm dừng theo Điểm PageRank (312 đỉnh)",
        description="Lọc node_type = cluster, sắp xếp giảm dần theo Điểm PageRank. Nên so sánh đồng thời cột Điểm PageRank với Bậc vào và Tổng xe đi vào. Địa chỉ trống ('-') xảy ra ở 41/312 đỉnh do dữ liệu GPS gốc thiếu Note.Address.",
        index_id="gps-batch-pagerank-nodes",
        columns=["rank", "node_id", "pagerank", "pagerank_norm", "in_degree", "weighted_in_degree", "out_degree", "weighted_out_degree", "top_address"],
        sort=[["pagerank", "desc"]],
        query='node_type: "cluster"',
    ))

    add(save_search_and_make_panel(
        kibana_url,
        search_id="batch-bt3-top-cluster-edges-table",
        panel_id=uid(),
        grid={"x": 24, "y": 45, "w": 24, "h": 16},
        title="Bảng các cạnh di chuyển giữa 2 cụm dừng có trọng số cao nhất (824 cạnh)",
        description="Lọc node_type = cluster, sắp xếp giảm dần theo Trọng số (số xe duy nhất đi theo chiều Điểm đi → Điểm đến). Cự ly TB (km) tính theo đường chim bay Haversine giữa 2 tâm cụm. Hai chiều A→B và B→A được tính là 2 cạnh có hướng riêng.",
        index_id="gps-batch-pagerank-edges",
        columns=["src", "dst", "weight", "n_trips", "avg_dist_km", "avg_duration_min", "src_address", "dst_address"],
        sort=[["weight", "desc"], ["n_trips", "desc"]],
        query='node_type: "cluster"',
    ))

    # Hàng 5: Bảng Top cạnh Geohash5
    add(save_search_and_make_panel(
        kibana_url,
        search_id="batch-bt3-top-geohash-edges-table",
        panel_id=uid(),
        grid={"x": 0, "y": 61, "w": 48, "h": 15},
        title="Bảng các cạnh chuyển ô Geohash5 có nhiều xe đi qua nhất (8.315 cạnh)",
        description="Lọc node_type = geohash, sắp xếp giảm dần theo Trọng số (số xe duy nhất chuyển từ ô Điểm đi sang ô Điểm đến trong ≤ 30 phút), sau đó theo Tổng lượt di chuyển. Phản ánh các trục/hành lang có mật độ luân chuyển xe cao giữa hai ô lưới liên tiếp.",
        index_id="gps-batch-pagerank-edges",
        columns=["src", "dst", "weight", "n_trips", "avg_dist_km", "src_address", "dst_address"],
        sort=[["weight", "desc"], ["n_trips", "desc"]],
        query='node_type: "geohash"',
    ))

    save_dashboard(
        kibana_url,
        "batch-bt3-pagerank-routes",
        "Bài toán 3: PageRank tuyến đường & điểm dừng quan trọng (GraphFrames)",
        "Weighted PageRank chạy bằng Spark GraphFrames/GraphX (resetProb=0,15, maxIter=20) trên cả đồ thị cụm điểm dừng và đồ thị ô lưới Geohash5.",
        panels,
        refs,
    )


def main():
    ap = argparse.ArgumentParser(description="Tạo/cập nhật 3 Dashboard Kibana cho Bài toán 1, 2 và 3 (Batch)")
    ap.add_argument("--kibana-url", default=os.environ.get("KIBANA_URL", "http://localhost:5601"))
    a = ap.parse_args()
    build_bt1_dashboard(a.kibana_url)
    build_bt2_dashboard(a.kibana_url)
    build_bt3_dashboard(a.kibana_url)


if __name__ == "__main__":
    main()
