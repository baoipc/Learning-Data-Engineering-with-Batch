# ============================================================
# Makefile - entrypoint DUY NHAT de van hanh du an.
#
# Trong moi truong lam viec that, KHONG ai go tay hang chuc lenh docker/
# spark-submit dai dong moi lan -- ho dung Makefile / script wrapper de
# chuan hoa thao tac, tranh go sai, va de nguoi moi vao team lam theo.
#
# CACH DUNG:
#   make help          # xem tat ca lenh co san
#   make up             # deploy toan bo cum
#   make init-topics    # tao topic
#   make down            # dung, giu du lieu
#   make clean           # dung + xoa sach du lieu, lam lai tu dau
# ============================================================

.PHONY: help up down clean logs ps init-topics test-schema-registry \
        producer spark-tumbling spark-sliding spark-session lint test \
        sink anomaly api report

help: ## Hien danh sach lenh
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
	awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-22s\033[0m %s\n", $$1, $$2}'

up: ## Deploy toan bo cum (Kafka + Schema Registry + Kafdrop + Prometheus + Grafana)
	docker compose up -d
	@echo ">> Doi 20-30s roi chay: make ps"

down: ## Dung cum, GIU LAI du lieu (volume)
	docker compose down

clean: ## Dung cum va XOA SACH du lieu -- lam lai tu dau
	docker compose down -v
	rm -rf producer/output spark_jobs/output serialization/output

ps: ## Kiem tra trang thai cac container
	docker compose ps

logs: ## Xem log toan bo container (Ctrl+C de thoat)
	docker compose logs -f

init-topics: ## Tao topic Kafka
	bash scripts/init-topics.sh

producer: ## Chay producer co ban (rate mac dinh 50 msg/s)
	cd producer && . venv/bin/activate && \
	python clickstream_producer.py --topic clickstream-events --mode no-key --rate 50

spark-tumbling: ## Chay Spark job - tumbling window
	cd spark_jobs && . venv/bin/activate && \
	spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
	  window_comparison_job.py --topic clickstream-events \
	  --window-type tumbling --window-size "1 minute" --watermark "30 seconds"

spark-sliding: ## Chay Spark job - sliding window
	cd spark_jobs && . venv/bin/activate && \
	spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
	  window_comparison_job.py --topic clickstream-events \
	  --window-type sliding --window-size "2 minutes" --slide-interval "1 minute" \
	  --watermark "30 seconds"

spark-session: ## Chay Spark job - session window
	cd spark_jobs && . venv/bin/activate && \
	spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
	  window_comparison_job.py --topic clickstream-events \
	  --window-type session --session-gap "30 seconds" --watermark "30 seconds"

test-schema-registry: ## Chay test schema evolution (Buoc 7)
	cd serialization && . venv/bin/activate && python schema_evolution_test.py

lint: ## Kiem tra code style (can: pip install flake8 trong tung venv)
	flake8 producer/*.py spark_jobs/*.py serialization/*.py --max-line-length=100 || true

test: ## Chay toan bo unit test (Buoc 13 - can: cd tests && pip install -r requirements.txt truoc)
	cd tests && . venv/bin/activate && pytest -v

# ---------- Buoc 10-12: Sink, ML anomaly detection, Backend API, Report ----------

sink: ## Nap CSV output vao SQLite warehouse (Buoc 10)
	cd sink && . venv/bin/activate && python load_results_to_db.py

anomaly: ## Chay phat hien anomaly tren ket qua tumbling window (Buoc 11)
	cd ml && . venv/bin/activate && python anomaly_detector.py --input ../spark_jobs/output/tumbling_results.csv

api: ## Chay Backend API (doc du lieu tu sink/pipeline_results.db) (Buoc 10)
	cd api && . venv/bin/activate && uvicorn main:app --reload --port 8000

report: ## Sinh REPORT.md tong hop tu SQLite warehouse (Buoc 12)
	python scripts/generate_report.py

# ---------- Buoc 9.3: HA multi-broker (dung RIENG, khong chay cung single-broker) ----------

up-ha: ## Deploy cum HA 3-broker (nho: chay 'make down' truoc de tranh xung dot port)
	docker compose down 2>/dev/null || true
	docker compose -f docker-compose.ha.yml up -d
	@echo ">> Doi 30-40s roi chay: docker compose -f docker-compose.ha.yml ps"

init-topics-ha: ## Tao topic replication-factor=3 tren cum HA
	bash scripts/init-topics-ha.sh

ha-test: ## Chay test do uptime thuc te khi kill 1 broker (xem README Buoc 9.3)
	cd producer && . venv/bin/activate && python ha_fault_tolerance_test.py --duration 120

down-ha: ## Dung cum HA, giu du lieu
	docker compose -f docker-compose.ha.yml down

clean-ha: ## Dung cum HA va xoa sach du lieu
	docker compose -f docker-compose.ha.yml down -v
