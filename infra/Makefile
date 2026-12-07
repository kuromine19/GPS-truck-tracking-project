# Lệnh tắt cho hạ tầng. Chạy trong thư mục infra/.
COMPOSE = docker compose

.PHONY: env build up-core up-streaming up-serving up-orchestration up-all workers ps logs smoke smoke-kafka down clean \
        es-setup kibana-dashboard replay-prepare produce stream test-detector stop-places \
        osm-download osm-extract osm-speed-limit

env:            ## Tạo file .env từ mẫu (chỉ khi chưa có)
	@test -f .env || (cp .env.example .env && echo 'Đã tạo .env, hãy đổi mật khẩu')

build: env      ## Build image Spark và Airflow
	$(COMPOSE) --profile orchestration build

up-core: env    ## MinIO + Spark (luôn cần)
	$(COMPOSE) up -d

up-streaming: env ## + Kafka, Kafka UI, tạo topic
	$(COMPOSE) --profile streaming up -d

up-serving: env ## + Elasticsearch, Kibana
	$(COMPOSE) --profile serving up -d

up-orchestration: env ## + Airflow
	$(COMPOSE) --profile orchestration up -d

up-all: env     ## Bật tất cả (cần khoảng 16 GB RAM cho Docker)
	$(COMPOSE) --profile streaming --profile serving --profile orchestration up -d

workers:        ## Đổi số Spark worker: make workers N=2
	$(COMPOSE) up -d --scale spark-worker=$(or $(N),1) spark-worker

ps:
	$(COMPOSE) --profile streaming --profile serving --profile orchestration ps

logs:           ## Xem log một service: make logs S=spark-master
	$(COMPOSE) --profile streaming --profile serving --profile orchestration logs -f $(S)

smoke:          ## Kiểm tra Spark + MinIO + Delta + Sedona
	$(COMPOSE) exec spark-client spark-submit /opt/infra/scripts/smoke_test.py

smoke-kafka:    ## Kiểm tra thêm Kafka (cần up-streaming)
	$(COMPOSE) exec spark-client spark-submit /opt/infra/scripts/smoke_test.py --kafka

# ---- streaming
DATE ?= 2022-07-05
VEHICLES ?= 2000
SPEEDUP ?= 60
REPLAY ?= /data/replay/$(DATE)_$(DATE)_$(VEHICLES)xe

es-setup:       ## Tạo index ES + data view Kibana
	$(COMPOSE) exec spark-client python3 /opt/jobs/streaming/es_setup.py

kibana-dashboard: ## Dashboard "GPS – Cảnh báo" (vượt tốc, dừng đỗ bất thường). Cần es-setup trước
	$(COMPOSE) exec spark-client python3 /opt/jobs/streaming/kibana_dashboard.py

replay-prepare: ## Tạo dữ liệu phát lại từ Bronze
	$(COMPOSE) exec spark-client spark-submit /opt/jobs/streaming/prepare_replay.py --date $(DATE) --vehicles $(VEHICLES)

produce:        ## Phát lại vào Kafka
	$(COMPOSE) exec spark-client python3 /opt/jobs/streaming/producer.py --replay $(REPLAY) --speedup $(SPEEDUP)

stream:         ## Chạy Spark Streaming
	$(COMPOSE) exec spark-client spark-submit /opt/jobs/streaming/stream_process.py

test-detector:  ## Test logic phát hiện sự kiện bằng ca dựng sẵn
	$(COMPOSE) exec spark-client python3 /opt/jobs/streaming/test_detector.py

# ---- tham chiếu cho "dừng đỗ bất thường" (dựng trên các ngày TRƯỚC ngày phát lại)
REF_FROM ?= 2022-06-15
REF_TO ?= 2022-07-04

stop-places:    ## Silver -> gold/stops, ref/stop_places_vehicle, ref/stop_places_public
	$(COMPOSE) exec spark-client spark-submit /opt/jobs/analytics/stop_places.py --date-from $(REF_FROM) --date-to $(REF_TO)
# ---- giới hạn tốc độ từ OSM (Geofabrik). Bản đồ là bản HIỆN TẠI, không phải 2022
OSM_URL ?= https://download.geofabrik.de/asia/vietnam-latest.osm.pbf

osm-download:   ## Tải OSM Việt Nam về data/osm/
	$(COMPOSE) exec spark-client sh -c 'mkdir -p /data/osm && curl -fL -o /data/osm/vietnam-latest.osm.pbf $(OSM_URL)'

osm-extract:    ## .pbf -> data/osm/roads.parquet, urban.parquet (tự cài pyosmium nếu image chưa build lại)
	$(COMPOSE) exec spark-client sh -c 'python3 -c "import osmium" 2>/dev/null || pip install -q osmium==3.7.0'
	$(COMPOSE) exec spark-client python3 /opt/jobs/ref/osm_extract.py

osm-speed-limit: ## -> ref/roads, ref/h3_speed_limit. Đo độ phủ: make osm-speed-limit CHECK=2022-07-05
	$(COMPOSE) exec spark-client spark-submit /opt/jobs/ref/osm_speed_limit.py $(if $(CHECK),--check-date $(CHECK))

down:           ## Tắt hết, GIỮ dữ liệu
	$(COMPOSE) --profile streaming --profile serving --profile orchestration down

clean:          ## Tắt hết và XÓA toàn bộ volume (mất dữ liệu MinIO, Kafka, ES, Airflow)
	$(COMPOSE) --profile streaming --profile serving --profile orchestration down -v
