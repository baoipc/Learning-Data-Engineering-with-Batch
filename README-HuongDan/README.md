# Streaming Pipeline: Kafka + Spark Structured Streaming

> Hướng dẫn đầy đủ, đã kiểm chứng thực tế trên **Ubuntu 20.04**.
> Trạng thái: **Bước 0-9 đã hoàn thiện và test xong** (Kafka/Spark core, Avro/
> Schema Registry, Prometheus/Grafana, fault tolerance + HA 3-broker). Bước
> 10-12 (production-readiness, sink+API, ML anomaly detection, báo cáo tổng
> hợp) mở rộng thêm bên dưới, không nằm trong đề bài gốc.
>
> Đọc hết 1 lượt trước khi chạy, để hiểu tổng thể luồng — sau đó chạy tuần tự
> từng lệnh theo đúng thứ tự đánh số.

---

## Mục lục

- [Bước 0: Cài đặt môi trường](#bước-0-cài-đặt-môi-trường-ubuntu-2004)
- [Bước 1: Dựng cụm Kafka](#bước-1-dựng-cụm-kafka)
- [Bước 2: Tạo topic](#bước-2-tạo-topic)
- [Bước 3: Producer + so sánh partition strategy](#bước-3-producer--so-sánh-partition-strategy)
- [Bước 4: Spark Structured Streaming + so sánh window](#bước-4-spark-structured-streaming--so-sánh-window)
- [Bước 5: Watermarking với late data](#bước-5-watermarking-với-late-data)
- [Toàn bộ log đã được ghi ra CSV tự động](#toàn-bộ-log-đã-được-ghi-ra-csv-tự-động)
- [Cấu trúc thư mục đầy đủ](#cấu-trúc-thư-mục-đầy-đủ)
- [Bảng lỗi thường gặp](#bảng-lỗi-thường-gặp-và-cách-fix)
- [Dừng / khởi động lại hệ thống](#dừng--khởi-động-lại-hệ-thống)

---

## Bước 0: Cài đặt môi trường (Ubuntu 20.04)

### 0.1. Docker Engine + Compose plugin

Ubuntu 20.04 repo mặc định chỉ có `docker.io` bản cũ, **không có** lệnh
`docker compose` (v2). Cài từ repo chính thức của Docker:

```bash
# Gỡ bản cũ nếu có
sudo apt remove -y docker docker-engine docker.io containerd runc

sudo apt update
sudo apt install -y ca-certificates curl gnupg lsb-release

sudo mkdir -p /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg | \
  sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg

echo \
  "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] \
  https://download.docker.com/linux/ubuntu focal stable" | \
  sudo tee /etc/apt/sources.list.d/docker.list > /dev/null

sudo apt update
sudo apt install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin

sudo usermod -aG docker $USER
```

**BẮT BUỘC:** sau lệnh `usermod`, phải **logout hẳn tài khoản Ubuntu (hoặc
`sudo reboot`) rồi login lại** — không chỉ đóng terminal, không chỉ `newgrp
docker` (chỉ có tác dụng cho đúng 1 terminal đang mở). Đây là lỗi hay gặp
nhất — nếu sau này thấy `permission denied ... docker.sock`, quay lại đây.

Kiểm tra:
```bash
docker --version
docker compose version    # phải ra bản v2.x
docker ps                 # phải ra bảng (dù trống), KHÔNG lỗi permission
```

### 0.2. Python

Ubuntu 20.04 có sẵn Python 3.8, đủ dùng cho dự án này:
```bash
sudo apt install -y python3-venv python3-pip build-essential python3-dev
python3 --version
```

### 0.3. Java (bắt buộc cho Spark ở Bước 4)

```bash
sudo apt install -y openjdk-11-jdk
java -version    # phải ra openjdk 11.x
```

### 0.4. Kiểm tra tài nguyên máy

```bash
free -h      # RAM - tối thiểu 8GB khuyến nghị
df -h .      # ổ đĩa - còn trống >10GB
nproc        # số CPU core
```

---

## Bước 1: Dựng cụm Kafka

```bash
cd ~/Desktop/"Project 7"/streaming-project
docker compose up -d
```

Đợi ~20-30 giây, kiểm tra:
```bash
docker compose ps
```
Phải thấy 3 container `kafka` (healthy), `schema-registry`, `kafdrop` đều `Up`.

Mở trình duyệt `http://localhost:9000` (Kafdrop) để xem UI Kafka trực quan —
đây là nơi quay video/GIF demo sau này.

---

## Bước 2: Tạo topic

```bash
bash scripts/init-topics.sh
```

Kiểm tra:
```bash
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

---

## Bước 3: Producer + so sánh partition strategy

### 3.1. Setup venv riêng cho producer

```bash
cd producer
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

⚠️ **Lưu ý:** venv này CHỈ dùng cho các script trong `producer/`. Không dùng
chung với venv của `spark_jobs/` — 2 venv có bộ thư viện khác nhau, dùng lẫn
sẽ báo lỗi thiếu module hoặc cài sai gói (vd. cài nhầm gói `kafka` — bản cũ bỏ
từ 2014, gây `SyntaxError` — thay vì `kafka-python` là gói đúng).

### 3.2. Chạy thử producer cơ bản

```bash
python clickstream_producer.py --topic clickstream-events --mode no-key --rate 100
```
`Ctrl+C` để dừng khi đã thấy log throughput ổn định.

### 3.3. So sánh partition strategy: no-key vs with-key

Mở 2 terminal (cùng venv `producer`), chạy song song:
```bash
# Terminal A
python clickstream_producer.py --topic clickstream-no-key --mode no-key --rate 200 --duration 60

# Terminal B
python clickstream_producer.py --topic clickstream-with-key --mode with-key --rate 200 --duration 60
```

Sau khi cả 2 chạy xong, đo phân bổ partition bằng offset thật:
```bash
python check_partition_skew.py --topic clickstream-no-key
python check_partition_skew.py --topic clickstream-with-key
```

**Kết quả tham khảo (đã test thực tế):**

| Chiến lược | Partition 0 | Partition 1 | Partition 2 | Lệch cao nhất |
|---|---|---|---|---|
| no-key | 3156 | 3200 | 3150 | ~0.6% |
| with-key | 1895 | 3330 | 4297 | ~127% |

`with-key` lệch nặng do 5 "hot user" cố định trong script (chiếm 30% traffic)
đều hash rơi vào cùng cụm partition — đây là **data skew thật do hot key**,
không phải lỗi.

---

## Bước 4: Spark Structured Streaming + so sánh window

### 4.1. Setup venv riêng cho Spark

```bash
cd ../spark_jobs        # từ producer/ lùi ra rồi vào spark_jobs/
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

Kiểm tra:
```bash
which spark-submit
java -version    # phải ra openjdk 11.x
```

### 4.2. Chạy Spark job (Terminal B) song song với producer (Terminal A)

**Terminal A** (venv `producer`):
```bash
cd producer && source venv/bin/activate
python clickstream_producer.py --topic clickstream-events --mode no-key --rate 50
```

**Terminal B** (venv `spark_jobs`) — chạy lần lượt từng loại window, mỗi lần
để chạy ít nhất 2-3 phút trước khi `Ctrl+C` chuyển sang loại tiếp theo:

```bash
# 1. Tumbling: khung cố định 1 phút, không chồng lấn
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  window_comparison_job.py --topic clickstream-events \
  --window-type tumbling --window-size "1 minute" --watermark "30 seconds"

# 2. Sliding: khung rộng 2 phút, trượt mỗi 1 phút (chồng lấn 50%)
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  window_comparison_job.py --topic clickstream-events \
  --window-type sliding --window-size "2 minutes" --slide-interval "1 minute" \
  --watermark "30 seconds"

# 3. Session: khung động theo user, kết thúc khi ngừng hoạt động 30s
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  window_comparison_job.py --topic clickstream-events \
  --window-type session --session-gap "30 seconds" --watermark "30 seconds"
```

**Lần chạy đầu tiên** sẽ tải connector Kafka từ Maven (~1-2 phút, cần
internet) — bình thường, chỉ tải 1 lần rồi cache.

**Điểm khác biệt cần ghi vào báo cáo:**

| Loại window | Đặc điểm |
|---|---|
| Tumbling | Mỗi event chỉ thuộc đúng 1 khung. Tổng `event_count` các khung = tổng event gửi. |
| Sliding | Mỗi event xuất hiện ở nhiều khung chồng lấn → tổng `event_count` cộng dồn > tổng event thật (đếm trùng theo thiết kế). |
| Session | Số khung không cố định theo thời gian, phụ thuộc hành vi từng `user_id`. |

---

## Bước 5: Watermarking với late data

Mở thêm **Terminal C** (venv `producer`), trong khi Terminal A và B (tumbling
window, watermark 30s) vẫn đang chạy:

```bash
cd producer && source venv/bin/activate
python late_event_producer.py --topic clickstream-events --rate 10 \
  --late-probability 0.5 --late-seconds-min 10 --late-seconds-max 90 \
  --duration 120
```

Script gửi event có `event_time` trễ 10-90 giây (ngẫu nhiên):
- Trễ **< 30s** (watermark) → vẫn được tính vào đúng window.
- Trễ **> 30s** → Spark **âm thầm loại bỏ**.

Sau khi chạy xong, script tự in tổng số event đã gửi + số late. So với
`event_count` Spark ghi nhận (xem file CSV, mục dưới) để tính số event bị
watermark loại bỏ.

---

## Toàn bộ log đã được ghi ra CSV tự động

Không cần chép tay số liệu từ console — mọi kết quả được tự động lưu:

| Script | File log |
|---|---|
| `clickstream_producer.py` | `producer/output/producer_<mode>_<topic>.csv` |
| `window_comparison_job.py` | `spark_jobs/output/<window_type>_results.csv` |

File Spark có cột `recorded_at` (giờ ghi thực) và `period_end` (giờ window
kết thúc theo dữ liệu) — hiệu số 2 cột này là **độ trễ xử lý** cần cho báo cáo.

Xem lại bất cứ lúc nào:
```bash
cat producer/output/producer_no-key_clickstream-events.csv
cat spark_jobs/output/tumbling_results.csv
```

**Khi cần viết báo cáo:** upload thẳng các file CSV trong `producer/output/`
và `spark_jobs/output/` vào chat — không cần gõ lại số liệu tay.

---

## Cấu trúc thư mục đầy đủ

```
streaming-project/
├── docker-compose.yml              # Kafka (KRaft) + Schema Registry + Kafdrop
├── README.md                       # file này
├── scripts/
│   └── init-topics.sh              # tạo 5 topic tự động
├── producer/
│   ├── venv/                       # venv riêng - chỉ cho producer
│   ├── requirements.txt            # kafka-python, faker
│   ├── clickstream_producer.py     # producer chính (Bước 3)
│   ├── late_event_producer.py      # producer giả lập late data (Bước 5)
│   ├── check_partition_skew.py     # đo data skew qua offset thật (Bước 3)
│   └── output/                     # CSV log tự sinh khi chạy
└── spark_jobs/
    ├── venv/                       # venv riêng - chỉ cho Spark
    ├── requirements.txt            # pyspark
    ├── window_comparison_job.py    # Spark job (Bước 4-5)
    └── output/                     # CSV log tự sinh khi chạy
```

---

## Bảng lỗi thường gặp và cách fix

| Lỗi | Nguyên nhân | Cách fix |
|---|---|---|
| `permission denied ... docker.sock` | Chưa logout/login lại sau `usermod -aG docker` | `sudo reboot`, hoặc logout hẳn (không chỉ đóng terminal) rồi login lại |
| `docker compose: command not found` | Cài docker qua `apt install docker.io` thay vì repo chính thức | Làm lại Bước 0.1 |
| Container Kafka cứ restart | RAM không đủ, hoặc port 9092 bị chiếm | `free -h`, `sudo lsof -i :9092` |
| `is not running` khi `docker exec` | Container đã dừng (thường do máy vừa reboot — Docker không tự khởi động lại container) | `docker compose up -d` rồi kiểm tra `docker compose ps` |
| `SyntaxError: ... self.async` khi `import kafka` | Cài nhầm gói `kafka` (cũ, bỏ từ 2014) thay vì `kafka-python` | `pip uninstall kafka -y && pip install kafka-python==2.0.2` |
| `check_partition_skew.py` báo chỉ 1 partition có dữ liệu | Bản cũ dùng sample ngẫu nhiên, không đại diện đều — đã sửa | Dùng bản mới nhất (dựa trên `GetOffsetShell`, không phải sample) |
| Spark job không thấy `spark-submit` | Chưa `pip install -r requirements.txt` trong venv `spark_jobs`, hoặc quên activate venv | `source spark_jobs/venv/bin/activate` rồi cài lại |

---

## Dừng / khởi động lại hệ thống

```bash
docker compose down          # dừng, GIỮ LẠI dữ liệu (volume)
docker compose down -v       # dừng và XOÁ SẠCH dữ liệu, làm lại từ đầu

docker compose up -d         # khởi động lại (cần làm lại sau mỗi lần reboot máy)
```

---

# Bước 6: So sánh JSON vs Avro serialization

## 6.1. Setup venv riêng cho serialization/schema registry

```bash
cd ~/Desktop/"Project 7"/streaming-project/serialization
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

## 6.2. Chạy benchmark

```bash
python json_vs_avro_benchmark.py --sample-size 5000
```

Kết quả in ra console **và** tự ghi vào `serialization/output/serialization_benchmark.csv`.

**Kết quả tham khảo điển hình** (con số thật của bạn có thể khác chút, tuỳ máy):

| Chỉ số | JSON | Avro |
|---|---|---|
| Kích thước TB (bytes) | ~280 | ~180 |
| Serialize TB (µs) | ~3-5 | ~1-2 |
| Deserialize TB (µs) | ~3-5 | ~1-2 |

**Giải thích ngắn cho báo cáo:** Avro nhỏ hơn vì nó lưu dữ liệu dạng nhị phân
theo đúng schema đã biết trước (không cần lặp lại tên field trong từng
message như JSON — JSON phải ghi `"user_id":"..."` mỗi lần, còn Avro chỉ ghi
giá trị, vì kiểu và thứ tự field đã được thoả thuận sẵn qua schema).

---

# Bước 7: Schema Registry + test Schema Evolution

**Yêu cầu:** container `schema-registry` phải đang chạy (`docker compose ps`
kiểm tra lại nếu cần `docker compose up -d`).

Vẫn trong venv `serialization` (Bước 6.1):

```bash
python schema_evolution_test.py
```

Script này tự động:
1. Đăng ký schema v1 (8 field gốc) lên Schema Registry.
2. Kiểm tra schema v2 (thêm field `referrer` có default value) có tương
   thích với v1 không.
3. Nếu tương thích → đăng ký v2 làm version mới cho cùng subject.
4. **Chứng minh thật**: mã hoá 1 event bằng schema v2, rồi giải mã lại bằng
   schema v1 (giả lập "consumer cũ chưa cập nhật code") — xác nhận consumer
   cũ vẫn đọc được, không bị lỗi, chỉ đơn giản không thấy field mới.

Kết quả lưu vào `serialization/output/schema_evolution_result.txt`.

**Xem trực quan trên trình duyệt** (để chụp ảnh cho báo cáo):
```
http://localhost:8081/subjects/clickstream-avro-value/versions
```
Sẽ thấy danh sách `[1, 2]` — xác nhận 2 version đã đăng ký thành công.

---

# Bước 8: Monitoring với Prometheus + Grafana

## 8.1. Khởi động lại toàn bộ cụm (đã thêm 3 service mới)

`docker-compose.yml` đã được cập nhật thêm `kafka-exporter`, `prometheus`,
`grafana`. Chạy lại:

```bash
cd ~/Desktop/"Project 7"/streaming-project
docker compose up -d
```

Đợi ~20-30 giây, kiểm tra:
```bash
docker compose ps
```
Phải thấy thêm 3 container mới: `kafka-exporter`, `prometheus`, `grafana`
đều `Up`.

## 8.2. Mở Grafana xem dashboard

Mở trình duyệt: `http://localhost:3000`

(Đã bật `GF_AUTH_ANONYMOUS_ENABLED=true` nên vào thẳng không cần login; nếu
được hỏi đăng nhập, dùng `admin` / `admin`.)

Dashboard **"Kafka Pipeline - Consumer Lag & Throughput"** đã được tự động
nạp sẵn (nhờ provisioning), gồm 3 panel:
1. **Consumer Lag theo Group/Topic** — số message consumer group chưa đọc kịp.
2. **Throughput** — tốc độ tăng offset theo topic (ước lượng msg/giây).
3. **Kafka Exporter Status** — 1 = đang sống, 0 = mất kết nối.

⚠️ **Lưu ý:** Panel Consumer Lag chỉ có dữ liệu khi có **consumer group thật**
đang đọc (không phải chỉ có producer chạy). Chạy thử:
```bash
cd producer && source venv/bin/activate
python consumer_group_demo.py --topic clickstream-events \
  --group-id demo-group --instance-name consumer-A
```
song song với producer đang gửi dữ liệu — quay lại Grafana sẽ thấy panel có
số liệu.

## 8.3. Kiểm tra alert rule

Mở `http://localhost:9090/alerts` (Prometheus UI) — sẽ thấy 2 rule đã cấu
hình: `HighConsumerLag` (cảnh báo khi lag > 1000) và `NoDataFromKafkaExporter`.
Trạng thái `inactive` (xanh) là bình thường khi hệ thống chưa có vấn đề gì.

---

# Bước 9: Kiểm tra khả năng chịu lỗi (Fault Tolerance)

## 9.1. Test consumer rebalance (khuyến nghị làm trước — dễ quan sát hơn)

Mở **3 terminal riêng** (cùng venv `producer`), cùng lúc với producer đang
bơm dữ liệu ở 1 terminal khác:

```bash
# Terminal 1
python consumer_group_demo.py --topic clickstream-events --group-id demo-group --instance-name consumer-A

# Terminal 2
python consumer_group_demo.py --topic clickstream-events --group-id demo-group --instance-name consumer-B

# Terminal 3
python consumer_group_demo.py --topic clickstream-events --group-id demo-group --instance-name consumer-C
```

Quan sát: mỗi consumer giữ khoảng 1 partition (topic có 3 partition). Mở
song song Grafana (`localhost:3000`) để xem panel Consumer Lag.

**Giả lập lỗi:** `Ctrl+C` ở Terminal 2 (tắt `consumer-B`) → quan sát:
1. Log ở Terminal 1 và 3 in ra dòng `REBALANCE: được GAN partitions` — xác
   nhận 2 consumer còn lại đã tự chia lại 3 partition.
2. Trên Grafana, panel Consumer Lag sẽ **tăng đột ngột** trong vài giây (lúc
   rebalance, tạm thời không ai đọc partition của consumer-B) rồi **giảm về
   bình thường** — đây chính là bằng chứng hệ thống tự phục hồi.

→ Chụp ảnh màn hình Grafana lúc lag tăng và lúc lag đã giảm về 0, kèm log
console 3 terminal, đưa vào báo cáo.

## 9.2. Test broker failure (nâng cao — LƯU Ý quan trọng)

Cụm Kafka trong dự án này chỉ có **1 broker** (đơn giản hoá cho máy cá nhân).
Vì vậy tắt broker này = **toàn bộ hệ thống ngừng hoạt động tạm thời**, không
phải kiểu "1 broker chết, các broker khác vẫn phục vụ" như cụm thật nhiều
node. Đây vẫn là 1 bài test hợp lệ (chứng minh khả năng **khởi động lại và
phục hồi**, khác với khả năng **chịu lỗi liên tục không gián đoạn** — điểm
khác biệt này nên ghi rõ trong báo cáo để thể hiện hiểu đúng bản chất).

```bash
# Giả lập broker "chết"
docker stop kafka

# Trong lúc này: quan sát Terminal của producer/consumer sẽ báo lỗi kết nối
# liên tục (đây là hành vi ĐÚNG, không phải bug)

# Đợi ~15-20 giây rồi khởi động lại
docker start kafka

# Đợi thêm ~15 giây (Kafka cần thời gian khởi động lại đầy đủ)
docker compose ps    # kiểm tra kafka trở lại "healthy"
```

Sau khi Kafka sống lại, producer/consumer sẽ **tự động kết nối lại** (đã cấu
hình `retries` mặc định trong kafka-python) mà không cần bạn khởi động lại
script. Quan sát Grafana: panel lag sẽ có 1 khoảng trống dữ liệu (lúc Kafka
chết) rồi tiếp tục bình thường khi sống lại.

→ Chụp ảnh Grafana thể hiện khoảng gián đoạn này, đưa vào báo cáo.

**Nếu muốn test đúng nghĩa "cluster nhiều broker, 1 node chết không ảnh
hưởng"**, xem **Bước 9.3** ngay dưới đây — đã làm sẵn.

## 9.3. Test HA THẬT với cụm 3-broker (nâng cấp, giải quyết giới hạn ở 9.2)

Đây là phần nâng cấp trực tiếp giải quyết giới hạn đã ghi trong
`docs/adr/0002-single-broker-tradeoff.md`. Xem thêm
`docs/adr/0004-multi-broker-ha-upgrade.md` để hiểu rõ quyết định.

### Bước 1: Dừng cụm single-broker (tránh xung đột port)

```bash
cd ~/Desktop/"Project 7"/streaming-project
make down
# hoặc: docker compose down
```

### Bước 2: Deploy cụm 3-broker

```bash
make up-ha
```
Đợi ~30-40 giây (3 broker khởi động lâu hơn 1 broker), kiểm tra:
```bash
docker compose -f docker-compose.ha.yml ps
```
Phải thấy `kafka-1`, `kafka-2`, `kafka-3` đều `healthy`, cùng với
`schema-registry-ha`, `kafdrop-ha`, `prometheus-ha`, `grafana-ha`.

### Bước 3: Tạo topic với replication factor 3

```bash
make init-topics-ha
```
Output sẽ hiện chi tiết `Replicas` và `Isr` — mỗi partition phải có **3
broker trong Replicas**, xác nhận dữ liệu thực sự được nhân bản.

### Bước 4: Chạy test đo uptime thật khi kill 1 broker

Mở **Terminal A**:
```bash
cd producer && source venv/bin/activate
python ha_fault_tolerance_test.py --duration 120
```

Script gửi 1 message/giây, đo latency + trạng thái thành công/thất bại
thật (không phải suy đoán).

**Giữa lúc script đang chạy** (khoảng giây thứ 30-40), mở **Terminal B**,
giả lập 1 broker chết:
```bash
docker stop kafka-2
```

Quan sát Terminal A — với cấu hình `replication.factor=3` +
`min.insync.replicas=2` + `acks=all`, producer **vẫn tiếp tục gửi thành
công** (có thể có 1-2 message chậm hơn bình thường do leader election,
nhưng KHÔNG mất toàn bộ dịch vụ như test single-broker ở Bước 9.2).

Sau khi quan sát đủ (~20-30 giây), khởi động lại broker:
```bash
docker start kafka-2
```

Đợi script chạy hết `--duration 120`, xem kết quả tổng kết:
```
=== KET QUA TEST HA ===
Tong so message: 120
Thanh cong: 118
That bai: 2
Uptime thuc te: 98.33%
```

→ **So sánh trực tiếp với Bước 9.2** (single-broker: uptime = 0% suốt thời
gian broker chết) — đây là bằng chứng định lượng rõ ràng nhất cho báo cáo,
và cũng là câu trả lời tốt nhất khi phỏng vấn hỏi "dự án của bạn có chịu
lỗi thật không".

Kết quả chi tiết từng message đã lưu ở
`producer/output/ha_fault_tolerance_result.csv`.

### Dọn dẹp khi xong

```bash
make down-ha       # giữ dữ liệu
# hoặc
make clean-ha       # xoá sạch, làm lại từ đầu

# Quay lại dùng cụm single-broker cho các bước khác:
make up
```

---

# Cấu trúc thư mục đầy đủ (cập nhật)

```
streaming-project/
├── docker-compose.yml              # Kafka + Schema Registry + Kafdrop + Prometheus + Grafana + kafka-exporter
├── README.md
├── scripts/
│   └── init-topics.sh
├── avro_schema/
│   ├── clickstream_v1.avsc         # schema gốc (Bước 6-7)
│   └── clickstream_v2.avsc         # schema v2, thêm field 'referrer' (Bước 7)
├── monitoring/
│   ├── prometheus.yml
│   ├── alert_rules.yml
│   └── grafana/
│       ├── provisioning/
│       │   ├── datasources/datasource.yml
│       │   └── dashboards/dashboard-provider.yml
│       └── dashboards/kafka-overview.json
├── producer/
│   ├── venv/
│   ├── requirements.txt
│   ├── clickstream_producer.py     # Bước 3
│   ├── late_event_producer.py      # Bước 5
│   ├── check_partition_skew.py     # Bước 3
│   ├── consumer_group_demo.py      # Bước 9
│   └── output/                     # CSV log tự sinh
├── spark_jobs/
│   ├── venv/
│   ├── requirements.txt
│   ├── window_comparison_job.py    # Bước 4-5
│   └── output/                     # CSV log tự sinh
└── serialization/
    ├── venv/
    ├── requirements.txt
    ├── json_vs_avro_benchmark.py   # Bước 6
    ├── schema_evolution_test.py    # Bước 7
    └── output/                     # kết quả tự sinh
```

---

# Checklist Demo/Deploy cuối cùng (theo đúng yêu cầu đề bài)

Đây là danh sách bằng chứng bạn cần thu thập — không có bước nào "xong" nếu
thiếu phần tương ứng:

- [ ] **Deploy**: `docker compose up -d` chạy trọn cụm 6 container không lỗi
      (`docker compose ps` toàn bộ `Up`/`healthy`).
- [ ] Video/GIF quay: dữ liệu chảy qua Kafdrop (`localhost:9000`) + Spark
      console cập nhật kết quả window theo thời gian thực.
- [ ] Bảng số liệu partition strategy (no-key vs with-key) — đã có ở Bước 3.
- [ ] Bảng độ trễ 3 loại window (tumbling/sliding/session) — tính từ file CSV
      `spark_jobs/output/*.csv` (cột `recorded_at` trừ `period_end`).
- [ ] Bảng kích thước JSON vs Avro — file
      `serialization/output/serialization_benchmark.csv`.
- [ ] Ảnh chụp Schema Registry xác nhận 2 version — từ
      `http://localhost:8081/subjects/clickstream-avro-value/versions`.
- [ ] Ảnh chụp Grafana dashboard hiển thị consumer lag/throughput bình thường.
- [ ] Ảnh/video Grafana lúc giả lập lỗi (lag tăng) và lúc phục hồi (lag giảm
      về 0) — từ Bước 9.1 (consumer rebalance) và/hoặc 9.2 (broker restart).
- [ ] GitHub repo + README giải thích kiến trúc (file README này có thể dùng
      làm khung, bổ sung thêm phần giải thích kiến trúc tổng quan nếu cần).

---

# Bước 10 (mở rộng): Production-Readiness — Deploy & vận hành như môi trường thật

Phần này **không nằm trong 9 bước gốc của đề bài**, nhưng thể hiện tư duy
"làm project như đi làm thật" — điểm nhấn quan trọng khi đưa vào CV.

## 10.1. Dùng Makefile thay vì gõ tay từng lệnh

Từ giờ, thay vì nhớ hàng chục lệnh `docker compose`/`spark-submit` dài, dùng:

```bash
make help              # xem tất cả lệnh có sẵn
make up                # deploy toàn bộ cụm
make init-topics       # tạo topic
make producer          # chạy producer cơ bản
make spark-tumbling    # chạy Spark job tumbling window
make down              # dừng, giữ dữ liệu
make clean             # dừng + xoá sạch, làm lại từ đầu
```

## 10.2. Tách config ra khỏi code (`.env`)

```bash
cp .env.example .env
# sửa các giá trị trong .env nếu cần (port, password Grafana...)
```

File `.env` **không được commit lên Git** (đã chặn sẵn trong `.gitignore`)
— đây là thực hành bắt buộc trong mọi công ty thật, tránh lộ credential.

## 10.3. CI/CD tự động (GitHub Actions)

Nếu bạn đẩy project này lên GitHub, file `.github/workflows/ci.yml` sẽ tự
động chạy mỗi khi push code:
1. Lint code Python.
2. Dựng thật Kafka + Schema Registry trong CI, chạy `schema_evolution_test.py`
   để xác nhận schema mới không phá vỡ compatibility — **chặn merge code lỗi
   trước khi lên production**, không phải test bằng tay sau khi đã deploy.

Kiểm tra: vào tab **Actions** trên GitHub repo sau khi push, sẽ thấy workflow
chạy tự động.

## 10.4. Unit test

```bash
make test
```
Chạy các test trong `tests/` — chứng minh logic code đúng bằng assertion, không
chỉ "chạy tay thấy ra số hợp lý".

## 10.5. Tài liệu kiến trúc (đọc trong `docs/`)

- **`docs/ARCHITECTURE.md`** — sơ đồ kiến trúc tổng quan (Mermaid diagram).
- **`docs/adr/`** — Architecture Decision Records: giải thích **TẠI SAO**
  chọn KRaft thay vì Zookeeper, tại sao single-broker (và cách nâng cấp lên
  3-broker HA thật ở ADR-0004), cách chọn partition key — dựa trên số liệu
  thật đã đo được.
- **`docs/RUNBOOK.md`** — hướng dẫn xử lý sự cố (dạng tài liệu on-call thật),
  vd. phải làm gì khi Grafana báo alert `HighConsumerLag`.

## 10.6. Infrastructure as Code (Terraform blueprint)

Thư mục `terraform/` — **KHÔNG chạy thật** (tốn phí AWS), nhưng thể hiện:
nếu chuyển pipeline này sang production thật trên AWS, hạ tầng sẽ là
Amazon MSK (managed Kafka, 3 broker) + EMR (Spark) + Managed Prometheus/
Grafana, provision bằng Terraform thay vì thao tác tay qua Console.

⚠️ Vì phần này chưa từng `terraform apply` thật, khi viết CV/trả lời phỏng
vấn nên nói đúng là "thiết kế kiến trúc + IaC blueprint", không phải "đã
deploy production trên AWS" — tránh bị hỏi xoáy lộ ra chưa chạy thật.

---

# Bước 11: Sink + Backend API — biến CSV rời rạc thành 1 service truy vấn được

Từ Bước 0-10, mọi kết quả (throughput, window aggregation, serialization
benchmark) đều chỉ là CSV nằm rải rác trong `producer/output/`,
`spark_jobs/output/`, `serialization/output/`. Bước này gom lại thành 1
warehouse SQLite truy vấn được bằng SQL, rồi expose qua REST API — phần thể
hiện kỹ năng **Backend Engineer** của project (thiết kế API, tách data layer
khỏi presentation layer).

```bash
# 11.1. Nạp toàn bộ CSV đang có vào SQLite
cd sink
python -m venv venv && source venv/bin/activate   # Windows: xem HUONG_DAN_CHAY_WINDOWS.md
pip install -r requirements.txt
python load_results_to_db.py

# 11.2. Chạy API (venv riêng, có thể chạy song song venv sink)
cd ../api
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
uvicorn main:app --reload --port 8000
```

Mở `http://localhost:8000/docs` — Swagger UI tự sinh, thử trực tiếp các
endpoint: `/health`, `/windows`, `/windows/summary`, `/serialization`,
`/anomalies`.

Container hoá (tuỳ chọn): `docker build -t streaming-api ./api`.

---

# Bước 12: ML Anomaly Detection — áp ML lên dữ liệu streaming

Phần thể hiện kỹ năng **AI Engineer**: lấy đầu ra của Spark window job làm
input cho 2 phương pháp phát hiện bất thường song song — z-score (thống kê,
giải thích được ngay) và IsolationForest (unsupervised, từ scikit-learn,
không giả định phân phối chuẩn). Chạy cả 2 để so sánh thay vì tin tưởng
tuyệt đối 1 phương pháp.

```bash
cd ml
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
python anomaly_detector.py --input ../spark_jobs/output/tumbling_results.csv
```

Kết quả in ra console + ghi `ml/output/anomalies.csv` (cột `flagged_by` cho
biết bị z-score, IsolationForest, hay cả 2 gắn cờ). Sau đó chạy lại
`python sink/load_results_to_db.py` để nạp `anomalies.csv` vào warehouse,
API `/anomalies` sẽ có dữ liệu.

---

# Bước 13: Báo cáo tổng hợp — 1 lệnh ra hết bảng số liệu

```bash
python scripts/generate_report.py
```

Sinh `REPORT.md` ở thư mục gốc, gộp toàn bộ 4 bảng số liệu (window
comparison, JSON vs Avro, anomaly detection, throughput) từ SQLite warehouse
— dùng thẳng file này khi trình bày demo hoặc đính kèm portfolio, không cần
gom tay từ nhiều CSV.

---

# Gợi ý viết vào CV / mô tả dự án

**Bullet point gợi ý** (chọn lọc theo vị trí ứng tuyển, không cần dùng hết):

- Xây dựng pipeline xử lý dữ liệu real-time với Kafka + Spark Structured
  Streaming, đo lường và so sánh định lượng 3 chiến lược windowing
  (tumbling/sliding/session) và tác động của partition key tới data skew
  (đo được chênh lệch tải lên tới ~127% khi dùng key không đều).
- Triển khai Schema Registry quản lý schema Avro, thiết kế và kiểm chứng
  schema evolution (backward compatibility) bằng test tự động, tích hợp vào
  CI/CD pipeline (GitHub Actions) để chặn breaking change trước khi merge.
- Dựng hệ thống giám sát real-time với Prometheus + Grafana theo dõi
  consumer lag/throughput, cấu hình alerting rule, và kiểm chứng khả năng tự
  phục hồi của hệ thống qua kịch bản fault injection (consumer rebalance,
  broker restart).
- Áp dụng thực hành Infrastructure as Code (Terraform blueprint cho AWS MSK)
  và viết Architecture Decision Records (ADR) ghi lại các đánh đổi kỹ thuật
  quan trọng (single-broker vs multi-broker, KRaft vs Zookeeper).
- Xây dựng lớp sink nạp kết quả pipeline vào SQLite warehouse và REST API
  (FastAPI) để truy vấn — tách rõ data layer khỏi presentation layer, viết
  unit test cho cả 2 (FastAPI TestClient, không cần Docker để test).
- Tích hợp mô hình phát hiện bất thường (z-score + IsolationForest,
  scikit-learn) trên dữ liệu streaming, so sánh 2 phương pháp thay vì phụ
  thuộc 1 model duy nhất — cầu nối giữa data engineering và ML.
- Viết script tự động gộp toàn bộ số liệu định lượng thành 1 báo cáo, và bổ
  sung job chạy pytest thật trong CI (trước đó có viết test nhưng CI không
  gate nó — đã fix, xem `.github/workflows/ci.yml`).

📄 Xem chi tiết cách nói về từng phần trong CV/phỏng vấn tại
`docs/CV_TALKING_POINTS.md`.

---

# Cấu trúc thư mục đầy đủ (cập nhật lần cuối)

```
streaming-project/
├── Makefile                        # entrypoint vận hành
├── .env.example                    # config mẫu (KHÔNG commit .env thật)
├── .gitignore
├── docker-compose.yml
├── README.md
├── docs/
│   ├── ARCHITECTURE.md             # sơ đồ kiến trúc
│   ├── RUNBOOK.md                  # xử lý sự cố
│   └── adr/                        # Architecture Decision Records
│       ├── 0001-kraft-vs-zookeeper.md
│       ├── 0002-single-broker-tradeoff.md
│       ├── 0003-partition-key-strategy.md
│       └── 0004-multi-broker-ha-upgrade.md
├── docker-compose.yml               # single-broker (Bước 1-8)
├── docker-compose.ha.yml            # 3-broker HA (Bước 9.3, dùng riêng)
├── .github/workflows/ci.yml        # CI/CD tự động
├── terraform/                      # IaC blueprint (KHÔNG chạy thật)
│   ├── README.md
│   ├── main.tf
│   └── variables.tf
├── tests/                           # unit test toàn bộ project, chạy được bằng `make test`
│   ├── requirements.txt
│   ├── test_serialization_benchmark.py
│   ├── test_sink_loader.py
│   ├── test_anomaly_detector.py
│   └── test_api.py
├── sink/                            # Bước 11 — nạp CSV vào SQLite warehouse
│   ├── load_results_to_db.py
│   └── requirements.txt
├── api/                             # Bước 11 — Backend REST API (FastAPI)
│   ├── main.py
│   ├── requirements.txt
│   └── Dockerfile
├── ml/                              # Bước 12 — anomaly detection (z-score + IsolationForest)
│   ├── anomaly_detector.py
│   └── requirements.txt
├── scripts/
│   ├── init-topics.sh
│   ├── init-topics-ha.sh
│   └── generate_report.py          # Bước 13 — gộp số liệu thành REPORT.md
├── avro_schema/
├── monitoring/
├── producer/
├── spark_jobs/
└── serialization/
```
