# Streaming – mô phỏng luồng thời gian thực từ file dump

Nguồn thật chỉ có **dump định kỳ**, nên "thời gian thực" được mô phỏng bằng cách **phát lại** dữ liệu
trong dump theo đúng thứ tự và nhịp thời gian vào Kafka.

```
Bronze (đã nạp từ dump)                         ┌─► MinIO · Delta
   │ prepare_replay.py  (Spark batch, 1 lần)    │     bronze/stream_raw   message thô
   ▼                                            │     silver/stream_points điểm sạch
/data/replay/... (Parquet, sắp theo giờ nhận)   │     gold/stream_events   sự kiện
   │ producer.py  (phát lại, --speedup)         │     gold/stream_area_5m  ô lưới × 5 phút
   ▼                                            │
Kafka gps-raw (key = vehicle_key)               ├─► Kafka gps-alerts (cảnh báo tức thời)
   │ stream_process.py (Spark Structured        │
   ▼            Streaming, 3 truy vấn) ─────────┴─► Elasticsearch → Kibana
                                                     gps-positions · gps-events · gps-traffic
```

| File | Việc |
|---|---|
| `prepare_replay.py` | Bronze → từng điểm, ẩn danh mã xe, sắp theo `CreatedTime`, ghi Parquet mỗi giờ một thư mục |
| `producer.py` | Đọc Parquet tuần tự, gửi vào `gps-raw` theo nhịp `--speedup` (và `--max-rate` cho thí nghiệm tải) |
| `stream_process.py` | Truy vấn `points` (Bronze/Silver/quarantine/vị trí), `events` (phát hiện sự kiện), `traffic` (tổng hợp) |
| `es_setup.py` | Tạo index ES (có `geo_point`) và data view Kibana |
| `kibana_dashboard.py` | Dashboard Kibana: cảnh báo vượt tốc độ, cảnh báo dừng đỗ bất thường, theo dõi xe (tracking) |
| `../common/gps_parse.py` | Đọc mảng điểm và quy tắc làm sạch – **dùng chung với batch** (`to_silver.py`) |

**Vì sao không phát thẳng từ dump:** dữ liệu trong dump không theo thứ tự thời gian (mỗi phần
`pg_restore` là một nhóm xe nhưng nhiều ngày), nên cần một lần sắp xếp trước. Bronze đã có sẵn nên
`prepare_replay.py` đọc từ Bronze thay vì chạy lại `pg_restore`.

## Chạy

Các lệnh `make` chạy trong `infra/`. Máy ~6–8 GB RAM: bắt đầu với 1000–2000 xe.

```bash
make up-core && make up-streaming      # MinIO, Spark, Kafka (+ tạo topic)
make up-serving && make es-setup       # Elasticsearch, Kibana (có thể bỏ qua: stream vẫn chạy, chỉ báo lỗi ES)
make kibana-dashboard                  # 2 dashboard cảnh báo + dashboard tracking (cần es-setup trước)
make replay-prepare DATE=2022-07-05 VEHICLES=2000
```

Mở 2 terminal:
```bash
make stream                            # terminal 1: Spark Structured Streaming
make produce DATE=2022-07-05 VEHICLES=2000 SPEEDUP=60    # terminal 2: 1 ngày dữ liệu ≈ 24 phút
```

Xem kết quả:
- Kafka UI http://localhost:8082 – topic `gps-raw`, `gps-alerts`, lag của consumer
- Spark UI http://localhost:4040 – tab *Structured Streaming*: tốc độ vào/xử lý, thời gian mỗi batch
- Kibana http://localhost:5601 – *Discover* / *Maps* với data view `gps-positions`, `gps-events`, `gps-traffic`
- Dashboard cảnh báo vượt tốc http://localhost:5601/app/dashboards#/view/gps-alerts-speeding
- Dashboard cảnh báo dừng đỗ http://localhost:5601/app/dashboards#/view/gps-alerts-stop
- Dashboard theo dõi xe http://localhost:5601/app/dashboards#/view/gps-tracking

### Dashboard cảnh báo (2 dashboard riêng)

| Dashboard | Panel | Lọc |
|---|---|---|
| `gps-alerts-speeding` – Cảnh báo vượt tốc độ | Tổng quan (số cảnh báo, số xe, vận tốc lớn nhất); theo thời gian và mức; theo giờ trong ngày; bản đồ nhiệt và bản đồ lưới số cảnh báo (Kibana Maps, theo điểm bắt đầu đợt vượt tốc); bảng xe vi phạm nhiều nhất (số lần, vận tốc lớn nhất, vượt giới hạn nhiều nhất) | `event_type:speeding and phase:alert` |
| `gps-alerts-stop` – Cảnh báo dừng đỗ bất thường | Tổng quan (nơi lạ, nơi lạ ban đêm, quá lâu, tổng); phân loại nơi dừng (`reason`); theo thời gian và mức; bản đồ vị trí dừng bất thường (đỏ = đỗ quá lâu, cam = nơi lạ ban ngày, tím = nơi lạ ban đêm; cam/tím cần bảng điểm dừng tham chiếu `make stop-places`); danh sách dừng bất thường | `event_type:stop`, `phase:alert` hoặc `escalate` |

Mỗi sự kiện có nhiều bản ghi (`alert`, `escalate`, `closed`), nên các panel lọc theo `phase` để không đếm trùng.
Cột "vượt giới hạn" dùng trường tính toán `vuot_gioi_han = max_speed - speed_limit` của data view `gps-events`,
do `es_setup.py` tạo (không lưu trong ES), nên phải chạy `make es-setup` trước `make kibana-dashboard`.
Dashboard mở sẵn khoảng 15/06 → 15/07/2022 (dữ liệu phát lại), tự làm mới mỗi 30 s. Đổi khoảng thời gian bằng
`--time-from/--time-to`. Chạy lại script sẽ **ghi đè** các chỉnh sửa trên UI; muốn giữ chỉnh sửa thì lưu thành
dashboard khác (*Save as*). `--out file.ndjson` để xuất file import tay (Stack Management → Saved objects).

### Dashboard theo dõi xe (`gps-tracking`)

Chọn 1 xe ở ô **Chọn xe** phía trên; mọi panel lọc theo xe đó, tự làm mới 5 s/lần khi stream đang chạy.
Bản đồ có 4 lớp: vệt đường đi (chấm nhỏ, xanh lá nhạt → đậm = cũ → mới), cảnh báo dừng đỗ (vàng), cảnh báo vượt
tốc (đỏ), vị trí hiện tại (xanh đậm). Bên cạnh: vận tốc hiện tại, biểu đồ vận tốc theo thời gian, danh sách cảnh báo.

Vệt đường đi lấy từ index `gps-tracks`, do truy vấn `points` ghi: mỗi xe giữ 1 điểm / `--track-every-s` giây
(mặc định 30; `0` = tắt). `--track-vehicles 123,456` chỉ ghi cho vài xe nếu ES yếu (mọi xe, 30 s ≈ 2.900 điểm/xe/ngày).
Vệt vẽ bằng chuỗi điểm chứ không phải đường nối vì lớp *Tracks* của Kibana Maps cần aggregation `geo_line`,
không có trong license basic. Vệt chỉ có từ lúc chạy stream bản này trở đi.

Chạy lại từ đầu: dừng stream, xoá `s3a://gps/_checkpoints/streaming/` và các bảng `*/stream_*` trên MinIO
(console http://localhost:9001), rồi `stream_process.py --starting-offsets earliest` nếu muốn đọc lại Kafka.

## Quy tắc phát hiện sự kiện (tham số trong `stream_process.py --help`)

| Sự kiện | Điều kiện mặc định | Ghi chú |
|---|---|---|
| `speeding` (Safety) | Bắt đầu khi `speed > limit + 5` km/h; ≥ 2 điểm, kéo dài ≥ 30 s, không đứt quá 2 phút. Kết thúc khi có 2 điểm liên tiếp `≤ limit` (hysteresis, `--speeding-exit-n`) | `limit` tra theo ô H3 trong `ref/h3_speed_limit` (`--speed-limit-ref`); điểm không khớp ô nào, hoặc chưa có bảng, dùng `--speed-limit 80`. `severity` theo mức vượt so với `limit`: low < 10, medium < 20, high ≥ 20 km/h |
| `continuous_driving` (Safety) | Chạy ≥ 4 giờ, không có lần nghỉ ≥ 15 phút (dừng hoặc mất tín hiệu) | Theo quy định thời gian lái xe liên tục tối đa 4 giờ |
| `stop` (Compliance) | `speed < 3` km/h, trong bán kính 150 m, ≥ 15 phút | Khoảng im lặng khi xe tắt máy vẫn tính là đang đỗ nếu vị trí không đổi. Phân loại nơi dừng ở bảng dưới |

Mỗi sự kiện ra 2 bản ghi: `phase=alert` ngay khi đủ điều kiện (cảnh báo tức thời) và `phase=closed`
khi kết thúc (thời lượng, vận tốc lớn nhất). Riêng `stop` có thêm `phase=escalate` (`severity=long`)
khi lần đỗ **đang diễn ra** vượt ngưỡng dừng lâu, để cảnh báo ngay lúc xe còn đỗ. Trạng thái theo xe
giữ trong state store (RocksDB); xe im lặng quá lâu thì đóng sự kiện theo **event time** (watermark
10 phút theo `gps_time`).

### Lọc nhiễu vận tốc (chỉ áp dụng cho `speeding`)

Khi 2 điểm liên tiếp cách nhau ≤ 30 s, so `speed` báo về với vận tốc tính từ quãng đường (haversine / thời
gian). Nếu `speed` cao hơn quá 40 km/h **và** quá 2 lần thì bỏ qua điểm đó: không kéo dài, không cắt đợt
vượt tốc. Chỉ bắt chiều "cao hơn" vì `SpeedMax` có thể là vận tốc lớn nhất trong khoảng báo cáo. Số điểm
bị bỏ ghi ở `reason=noise_skipped=N` của bản ghi `closed`. Tắt bằng `--speed-check-kmh 0`.

### Bảng giới hạn tốc độ `ref/h3_speed_limit` (job OSM ghi, streaming đọc)

| Cột | Kiểu | Ghi chú |
|---|---|---|
| `h3_cell` | bigint (nên dùng) hoặc string | Mọi ô cùng một resolution; streaming tự lấy resolution từ ô đầu tiên. `jobs/ref/osm_speed_limit.py` ghi res 10 |
| `speed_limit` | double, km/h | Giới hạn cho **xe tải**. Một ô chỉ một dòng; nếu nhiều đường cắt qua ô thì lấy giá trị **lớn nhất**, để tránh báo nhầm khi đang đi đường lớn chạy cạnh đường nhỏ |

Bảng được cache rồi stream-static join vào luồng điểm. Ô không có trong bảng thì dùng `--speed-limit`.
Cách dựng bảng: [`jobs/ref/README.md`](../ref/README.md).

### Dừng đỗ bất thường

Cần bảng tham chiếu do `jobs/analytics/stop_places.py` tạo (`make stop-places`), đọc một lần khi khởi
động stream. Cập nhật bảng thì phải chạy lại stream.

| `reason` | Ý nghĩa | `severity` lúc `alert` | Nâng cấp thành `long` khi |
|---|---|---|---|
| `vehicle_place` | Trong bán kính một điểm quen của chính xe đó (DBSCAN các lần dừng lịch sử) | `normal` | đỗ lâu hơn max(120 phút, p95 thời lượng đỗ ở điểm đó) → `over_usual_duration` |
| `public_place` | Không phải điểm quen của xe, nhưng ô H3 (hoặc ô kề) là nơi ≥ 5 xe khác nhau từng dừng | `normal` | như trên, theo p95 của ô |
| `unknown_place` | Không thuộc hai loại trên; thêm `,night` nếu bắt đầu trong 22h–5h | **`anomalous`** | đỗ ≥ 120 phút → `over_long_stop` |
| `no_reference` | Chưa có bảng tham chiếu | `normal` | đỗ ≥ 120 phút |

Thiết bị tắt hẳn khi đỗ (không gửi điểm) thì không có `escalate`. Lần đỗ đó chỉ được báo khi xe chạy lại
(`closed`) hoặc khi hết timeout.

**Chưa làm:** "lệch tuyến" (cần tuyến kế hoạch hoặc tuyến thường đi của từng xe).

### Kiểm thử

`make test-detector` chạy các ca dựng sẵn trong `test_detector.py`, gồm vượt tốc cơ bản, điểm tụt tốc độ
giữa đợt, nhiễu vận tốc, giới hạn theo đoạn đường, dừng lâu, và dừng ở điểm quen, điểm chung, nơi lạ. Sửa
quy tắc thì chạy lại lệnh này.

## Đảm bảo dữ liệu

- Ghi Delta trong `foreachBatch` dùng `txnAppId/txnVersion` → batch chạy lại sau sự cố không ghi trùng.
- Bỏ trùng `(vehicle_key, gps_time)` trong từng micro-batch ở Silver; truy vấn `events` tự bỏ điểm cũ
  hơn điểm đã xử lý của xe đó; `traffic` dùng `dropDuplicatesWithinWatermark`.
- Điểm đến muộn hơn watermark (thiết bị mất sóng rồi gửi bù) **vẫn vào Bronze/Silver**, chỉ không tham
  gia phát hiện sự kiện / tổng hợp theo cửa sổ.
