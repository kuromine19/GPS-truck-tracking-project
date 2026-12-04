# Bảng tham chiếu từ OSM – Bách Hợp

| File | Việc | Chạy |
|---|---|---|
| `osm_extract.py` | `.osm.pbf` → `data/osm/roads.parquet` (way `highway`), `data/osm/urban.parquet` (way khép kín `landuse=residential/commercial/retail`) | `python3` (cần `osmium`) |
| `osm_speed_limit.py` | → `ref/roads`, `ref/h3_speed_limit` trên MinIO | `spark-submit` |

```bash
cd infra
make osm-download                    # tải OSM Việt Nam từ Geofabrik vào data/osm/
make osm-extract                     # đọc .pbf (tự pip install osmium nếu image chưa build lại)
make osm-speed-limit CHECK=2022-07-05   # dựng bảng + đo độ phủ trên Silver ngày đó
```

Streaming đọc `ref/h3_speed_limit` khi khởi động. Phần này nằm ở nhánh `feat/event-rules`, xem
`jobs/streaming/README.md`. Dựng lại bảng thì phải chạy lại stream.

## Cách tính giới hạn (xe tải > 3,5 tấn, `--vehicle-class truck`)

Ưu tiên cho từng đoạn đường:

1. `maxspeed:hgv` trên OSM → `limit_source = osm_hgv`
2. `maxspeed` trên OSM, nhưng không vượt mức trần của loại xe (cao tốc: `--motorway-limit`; đường khác: mức
   "ngoài khu dân cư, đường đôi") vì `maxspeed` thường ghi cho xe con → `osm`
3. Mặc định → `default`:

| Loại đường | Trong khu đông dân cư | Ngoài khu đông dân cư |
|---|---|---|
| Cao tốc (`motorway`) | 90 (`--motorway-limit`, theo biển báo, thường 80–100) | 90 |
| Nhánh nối (`*_link`) | 60 (`--link-limit`) | 60 |
| Đường đôi / một chiều ≥ 2 làn | 60 | 80 |
| Đường hai chiều / một chiều 1 làn | 50 | 70 |

Mức mặc định lấy theo **Thông tư 38/2024/TT-BGTVT**. Riêng cao tốc và nhánh nối là giá trị nhóm tự chọn.
**Cần đối chiếu lại văn bản trước khi đưa vào báo cáo.** Các loại xe khác (`trailer`, `car`) xem `DEFAULTS`
trong `osm_speed_limit.py`.

- **Đường đôi:** way một chiều (OSM vẽ mỗi chiều một way) có ≥ 2 làn hoặc thuộc `motorway/trunk/primary`; hoặc
  đường hai chiều ≥ 4 làn.
- **Khu đông dân cư**, xét theo thứ tự:
  1. thẻ `maxspeed=VN:urban/VN:rural` nếu có;
  2. đường `residential` và `living_street` luôn tính là trong khu dân cư (theo định nghĩa của OSM);
  3. ô H3 res 9 (~0,1 km²) giao với vùng `landuse` đô thị.

  Lần chạy đầu chỉ dùng cách 3: 91% số ô ra 70 km/h, kể cả 2,16 triệu ô đường `residential`, vì vùng
  `landuse` ở Việt Nam vẽ rất thiếu. Các đường lớn (`tertiary`, `secondary`...) đi qua thị trấn vẫn có thể bị
  tính là ngoài khu dân cư. Luật xác định khu đông dân cư bằng biển báo, nên đây chỉ là xấp xỉ.
- **Ô → giới hạn:** đường được lấy mẫu mỗi 25 m và đổi sang ô H3 res 10 (cạnh ~75 m). Nhiều đường qua cùng một ô
  thì lấy giới hạn **lớn nhất**, để không báo nhầm khi xe chạy đường lớn sát đường nhỏ.

## Đầu ra

**`ref/h3_speed_limit`** (streaming đọc): `h3_cell` (bigint), `h3_res`, `speed_limit`, `road_id`, `highway`,
`limit_source`, `urban`

**`ref/roads`** (theo frame): `road_id` (OSM way id), `highway`, `maxspeed`, `maxspeed_hgv`, `speed_limit`,
`limit_source`, `geometry_wkt`, `bearing`, `oneway`, `lanes`, `urban_share`

## Giới hạn

- Bản đồ là **OSM hiện tại**, không phải 2022. Đường mới làm sau 2022 không ảnh hưởng (không có xe chạy). Đường
  đổi giới hạn thì có thể lệch.
- Độ đầy đủ của `maxspeed` trên OSM Việt Nam thấp, nên phần lớn ô sẽ là `default`. Xem tỷ lệ ở báo cáo cuối job.
- Chưa xử lý multipolygon `landuse` (chỉ lấy way khép kín) nên có thể thiếu vài khu đô thị lớn.
- Ô H3 không phân biệt cầu vượt hay đường gom chạy song song trong cùng một ô. Để chính xác hơn cần map matching
  (OSRM).
- Bảng toàn quốc có thể tới vài triệu ô. Streaming cache bảng này trong RAM. Nếu máy thiếu RAM, thu nhỏ bằng
  `--bbox` (vùng có dữ liệu) hoặc `--classes` (bỏ `service`).
