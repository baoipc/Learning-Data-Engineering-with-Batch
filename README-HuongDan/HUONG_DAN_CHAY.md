# HƯỚNG DẪN CHẠY — 1 FILE DUY NHẤT (Cài đặt + Chạy, theo đúng thứ tự)

> Mở file này, làm từ trên xuống dưới, copy-paste đúng theo thứ tự. Không
> cần mở thêm file nào khác (kể cả `requirements.txt`) — mọi lệnh cài đặt
> đã viết đầy đủ ngay tại đây.

**Tiến độ của bạn hiện tại:** đã xong tới Bước 4.1 (chạy tumbling window
thành công, `event_count = 2869`). Tiếp tục từ **Bước 4.2**.

---

## ☑️ Bước 0-3: Đã xong (tóm tắt để tham khảo lại nếu cần)

```bash
# Cai Docker (mot lan duy nhat, da lam roi)
sudo apt update
sudo apt install -y ca-certificates curl gnupg lsb-release
sudo mkdir -p /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu focal stable" | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
sudo apt update
sudo apt install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin
sudo usermod -aG docker $USER
# (sau lenh tren PHAI logout/login lai hoac reboot)

# Cai Java + Python (mot lan duy nhat, da lam roi)
sudo apt install -y openjdk-11-jdk python3-venv python3-pip build-essential python3-dev

# Dung cum Kafka (da lam roi, chi can chay lai neu may vua reboot)
cd ~/Desktop/"Project 7"/streaming-project
docker compose up -d
docker compose ps        # phai thay kafka, schema-registry, kafdrop deu Up
bash scripts/init-topics.sh

# Producer + so sanh partition (da lam roi, co so lieu ~127% lech)
```

---

## ☑️ Bước 4.1: Tumbling Window (ĐÃ XONG — ghi lại đầy đủ để tham khảo)

**Cài đặt** (venv riêng cho Spark, tách biệt với venv `producer`):
```bash
cd ~/Desktop/"Project 7"/streaming-project/spark_jobs
python3 -m venv venv
source venv/bin/activate
pip install pyspark==3.5.1
```

Kiểm tra cài đúng:
```bash
which spark-submit
java -version    # phải ra openjdk 11.x
```

**Chạy** — mở 2 terminal:

**Terminal A** — producer (venv `producer`):
```bash
cd producer
source venv/bin/activate
python clickstream_producer.py --topic clickstream-events --mode no-key --rate 50
```

**Terminal B** — Spark job (venv `spark_jobs`):
```bash
cd spark_jobs
source venv/bin/activate
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  window_comparison_job.py --topic clickstream-events \
  --window-type tumbling --window-size "1 minute" --watermark "30 seconds"
```

Lần chạy đầu tiên sẽ tải connector Kafka từ Maven (~1-2 phút, cần internet)
— chỉ tải 1 lần, các lần sau nhanh hơn nhiều.

**Kết quả bạn đã đạt được:** window `10:55-10:56` → `event_count = 2869`
(sau khi window đóng hẳn, không update nữa). Đối chiếu lý thuyết
`50 msg/s × 60s = 3000` → chênh lệch ~4.4%, hợp lý (do producer không khởi
động đúng giây `:00`, xem giải thích chi tiết ở phần chat trước).

**Kết quả tự động lưu** vào `spark_jobs/output/tumbling_results.csv` — kết
quả `2869` ở trên là số bạn đã quan sát trực tiếp trên console lúc đó, giờ
mọi lần chạy sau đều tự có file CSV, không cần tự chép tay nữa.

`Ctrl+C` để dừng (bắt buộc — streaming job chạy liên tục vô hạn, bạn chủ
động dừng khi đã đủ dữ liệu).

---

## 🔵 Bước 4.2: Sliding Window — LÀM TIẾP TỪ ĐÂY

Không cần cài gì thêm (venv `spark_jobs` đã có sẵn từ Bước 4.1). Nếu bạn mở
terminal mới (session mới), nhớ activate lại venv trước:

```bash
cd spark_jobs
source venv/bin/activate
```

**Terminal A** — chạy lại producer (nếu đã tắt):
```bash
cd producer
source venv/bin/activate
python clickstream_producer.py --topic clickstream-events --mode no-key --rate 50
```

**Terminal B** — chạy Spark sliding window:
```bash
cd spark_jobs
source venv/bin/activate
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  window_comparison_job.py --topic clickstream-events \
  --window-type sliding --window-size "2 minutes" --slide-interval "1 minute" \
  --watermark "30 seconds"
```

Chạy ít nhất **3 phút**. Quan sát: mỗi phút dữ liệu xuất hiện ở **2 window
chồng lấn cùng lúc** (khác tumbling).

**Không cần chép tay kết quả** — script tự động ghi mọi batch vào
`spark_jobs/output/sliding_results.csv`, xem lại bằng `cat` bất cứ lúc nào.

`Ctrl+C` để dừng (**bắt buộc** — streaming job chạy liên tục vô hạn như
production thật, không tự kết thúc; bạn chủ động dừng khi đã đủ dữ liệu).

---

## ⬜ Bước 4.3: Session Window

Không cần cài gì thêm. Vẫn Terminal B (venv `spark_jobs` đang bật):
```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  window_comparison_job.py --topic clickstream-events \
  --window-type session --session-gap "30 seconds" --watermark "30 seconds"
```
Chạy ít nhất 2-3 phút — kết quả tự ghi vào
`spark_jobs/output/session_results.csv`, không cần chép tay. `Ctrl+C` để dừng.

**→ Xong bước này = đủ 3 loại window để so sánh (đúng yêu cầu Bước 5 đề bài).**

---

## ⬜ Bước 5: Watermarking với Late Data

Không cần cài gì thêm (dùng lại venv `producer`). Giữ Terminal A (producer)
và Terminal B (Spark — dùng lại lệnh **tumbling** ở Bước 4.2) đang chạy.

Mở thêm **Terminal C**:
```bash
cd producer
source venv/bin/activate
python late_event_producer.py --topic clickstream-events --rate 10 \
  --late-probability 0.5 --late-seconds-min 10 --late-seconds-max 90 \
  --duration 120
```

Đợi 2 phút, script tự in tổng số event đã gửi + số "late". So với
`event_count` Spark in ra ở Terminal B để thấy watermark loại bỏ bao nhiêu.

---

## ⬜ Bước 6: JSON vs Avro — CẦN CÀI ĐẶT MỚI

Mở terminal mới:
```bash
cd ~/Desktop/"Project 7"/streaming-project
mkdir -p serialization    # neu chua co thu muc nay
cd serialization
python3 -m venv venv
source venv/bin/activate
```

**Cài đặt** (copy nguyên khối này, dán 1 lần):
```bash
pip install fastavro==1.9.4 requests==2.31.0 faker==24.4.0
```

**Chạy:**
```bash
python json_vs_avro_benchmark.py --sample-size 5000
```
Kết quả in console + lưu `serialization/output/serialization_benchmark.csv`.

---

## ⬜ Bước 7: Schema Registry + Schema Evolution

Không cần cài gì thêm (venv `serialization` ở Bước 6 đã đủ thư viện). Vẫn
trong venv đó:
```bash
python schema_evolution_test.py
```

Mở trình duyệt: `http://localhost:8081/subjects/clickstream-avro-value/versions`
để xem/chụp ảnh 2 version đã đăng ký.

---

## ⬜ Bước 8: Monitoring (Prometheus + Grafana) — KHÔNG CẦN CÀI PYTHON, CHỈ CẦN DOCKER

```bash
cd ~/Desktop/"Project 7"/streaming-project
docker compose up -d
docker compose ps    # phai thay them kafka-exporter, prometheus, grafana
```

Mở `http://localhost:3000` (Grafana) — dashboard tự nạp sẵn.

Để có số liệu Consumer Lag, cần 1 consumer thật đang đọc (dùng lại venv
`producer`, không cần cài thêm):
```bash
cd producer
source venv/bin/activate
python consumer_group_demo.py --topic clickstream-events \
  --group-id demo-group --instance-name consumer-A
```

---

## ⬜ Bước 9: Test khả năng chịu lỗi (Fault Tolerance)

Không cần cài gì thêm (dùng lại venv `producer`).

```bash
cd producer
source venv/bin/activate

# Terminal 1
python consumer_group_demo.py --topic clickstream-events --group-id demo-group --instance-name consumer-A

# Terminal 2
python consumer_group_demo.py --topic clickstream-events --group-id demo-group --instance-name consumer-B
```

`Ctrl+C` ở Terminal 2 → quan sát Terminal 1 in dòng "REBALANCE: được GAN
partitions" → chụp ảnh Grafana lúc lag tăng rồi giảm về bình thường.

---

## Bước 11-13: Sink + API, ML Anomaly Detection, Báo cáo tổng hợp

```bash
# 11. Sink + API
cd sink && python3 -m venv venv && source venv/bin/activate && pip install -r requirements.txt
python load_results_to_db.py
cd ../api && python3 -m venv venv && source venv/bin/activate && pip install -r requirements.txt
uvicorn main:app --reload --port 8000    # mở http://localhost:8000/docs

# 12. ML anomaly detection (terminal khác)
cd ml && python3 -m venv venv && source venv/bin/activate && pip install -r requirements.txt
python anomaly_detector.py --input ../spark_jobs/output/tumbling_results.csv
python ../sink/load_results_to_db.py     # nạp lại để API /anomalies có dữ liệu

# 13. Báo cáo tổng hợp
cd .. && python3 scripts/generate_report.py    # ra REPORT.md ở thư mục gốc
```

Chạy toàn bộ test suite (bao gồm test cho sink/ml/api mới thêm):
```bash
cd tests && python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt && pytest -v
```

---

## 📋 Bảng tóm tắt: cần cài gì, ở đâu (tra cứu nhanh)

| Bước | Thư mục | Lệnh cài đặt |
|---|---|---|
| 3 | `producer/` | `python3 -m venv venv && source venv/bin/activate && pip install kafka-python==2.0.2 faker==24.4.0` |
| 4-5 | `spark_jobs/` | `python3 -m venv venv && source venv/bin/activate && pip install pyspark==3.5.1` |
| 6-7 | `serialization/` | `python3 -m venv venv && source venv/bin/activate && pip install fastavro==1.9.4 requests==2.31.0 faker==24.4.0` |
| 8-9 | (dùng lại `producer/venv`) | Không cần cài thêm |
| 11 | `sink/`, `api/` | `pip install -r sink/requirements.txt` và `pip install -r api/requirements.txt` |
| 12 | `ml/` | `pip install -r ml/requirements.txt` |
| 13 | (thư mục gốc) | Không cần venv riêng, dùng chung Python hệ thống hoặc bất kỳ venv nào có `pandas` |

**Lưu ý quan trọng:** 3 venv này **tách biệt hoàn toàn**, không dùng chung.
Mỗi lần mở terminal mới để chạy script trong thư mục nào, luôn nhớ:
```bash
cd <thư_mục_tương_ứng>
source venv/bin/activate
```

---

## 🎉 Xong hết 9 bước → xem `README.md`

Sau khi hoàn thành hết các bước trên, bạn đã có đủ số liệu/ảnh chụp theo
đúng yêu cầu đề bài. Lúc này mới cần đọc `README.md` (file tổng hợp, có
thêm phần nâng cao không bắt buộc: multi-broker HA, Terraform, CI/CD).

**Việc cần làm ngay bây giờ:** tiếp tục đúng từ mục **"🔵 Bước 4.2"** ở trên.
