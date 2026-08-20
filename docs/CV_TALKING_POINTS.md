# CV & Talking Points

Tài liệu này KHÔNG phải phần kỹ thuật của pipeline — nó là bản đồ nối từng
phần code trong project với 1 kỹ năng cụ thể, để bạn biết nói gì khi đưa
project này vào CV hoặc trả lời phỏng vấn cho từng loại vị trí.

## Cách dùng

Đừng liệt kê hết mọi thứ trong CV — chọn 3-4 bullet khớp với JD đang ứng
tuyển. Bảng dưới đây group theo hướng vị trí.

---

## Nếu ứng tuyển Data Engineer

| Thành phần | Nói gì | File minh chứng |
|---|---|---|
| Partition key & data skew | "Đo được data skew tăng ~127% khi dùng key không đều, dựa trên offset thật qua `GetOffsetShell`, không phải ước lượng" | `producer/check_partition_skew.py` |
| Windowing strategy | "So sánh định lượng 3 chiến lược window (tumbling/sliding/session) trên cùng 1 luồng dữ liệu, cùng schema output để dễ so sánh" | `spark_jobs/window_comparison_job.py` |
| Schema evolution | "Thiết kế Schema Registry, viết test tự động kiểm chứng backward compatibility trước khi cho phép breaking change lên production" | `serialization/schema_evolution_test.py` |
| Sink + warehouse | "Xây lớp sink gom log CSV rời rạc thành SQLite warehouse truy vấn được bằng SQL, tách biệt khỏi tầng ứng dụng" | `sink/load_results_to_db.py` |
| CI/CD data quality gate | "Cấu hình CI chạy schema compatibility check + unit test thật, chặn merge nếu fail — không phải chỉ khai báo test cho có" | `.github/workflows/ci.yml` |

**Câu hỏi phỏng vấn có thể gặp & cách trả lời trung thực:**
- *"Bạn có deploy lên cloud thật không?"* → "Terraform là kiến trúc blueprint cho AWS MSK/EMR, tôi chưa apply thật vì chi phí — nhưng đã chạy Kafka/Spark thật ở local Docker, đo số liệu thật (không phải giả lập)."
- *"Sao dùng SQLite không dùng Postgres/BigQuery?"* → "Mục tiêu là chứng minh pipeline sink→query hoạt động đúng, SQLite đủ cho scope local; kiến trúc sink tách biệt (`load_all()` nhận `db_path` bất kỳ) nên đổi sang Postgres chỉ cần đổi connection string, không đổi logic."

---

## Nếu ứng tuyển Backend Engineer

| Thành phần | Nói gì | File minh chứng |
|---|---|---|
| REST API design | "Thiết kế API FastAPI với Pydantic response models, phân trang (`limit`), lọc theo query param, mã lỗi HTTP rõ ràng (404 khi chưa có dữ liệu, 503 khi DB chưa sẵn sàng)" | `api/main.py` |
| Tách data layer | "Data access qua SQLite, service không phụ thuộc trực tiếp vào cách sinh dữ liệu (CSV/Kafka) — đổi nguồn dữ liệu không cần sửa API" | `api/main.py`, `sink/load_results_to_db.py` |
| Test API không cần hạ tầng thật | "Viết test bằng FastAPI TestClient + SQLite tạm trong `tempfile`, chạy được trong CI mà không cần Docker/DB thật" | `tests/test_api.py` |
| Containerization | "Viết Dockerfile riêng cho service API, tách biệt khỏi docker-compose của hạ tầng streaming" | `api/Dockerfile` |

**Câu hỏi có thể gặp:** *"API có auth không?"* → Chưa có (ngoài phạm vi demo) — nói thẳng đây là điểm có thể mở rộng (API key hoặc OAuth2), không nên nói "có" nếu chưa làm.

---

## Nếu ứng tuyển AI/ML Engineer

| Thành phần | Nói gì | File minh chứng |
|---|---|---|
| Anomaly detection trên streaming data | "Áp 2 phương pháp phát hiện bất thường song song (z-score thống kê + IsolationForest không giám sát) lên time-series sinh ra từ Spark window job, so sánh kết quả thay vì tin 1 model duy nhất" | `ml/anomaly_detector.py` |
| Kiểm chứng bằng dữ liệu có nhãn giả lập | "Test bằng dữ liệu tổng hợp có chèn sẵn điểm bất thường đã biết trước, xác nhận cả 2 phương pháp đều phát hiện đúng vị trí" | `tests/test_anomaly_detector.py` |
| Cầu nối Data Engineering ↔ ML | "Chứng minh có thể lấy output của 1 pipeline dữ liệu thật (không phải dataset Kaggle có sẵn) làm input cho model, đưa kết quả ngược lại vào warehouse/API để dùng tiếp" | `sink/load_results_to_db.py` (bảng `anomalies`) |

**Lưu ý khi nói về phần này:** đây là anomaly detection thống kê/ML cổ điển
trên dữ liệu tổng hợp (synthetic), KHÔNG phải deep learning hay dataset thật
có nhãn — đừng overclaim thành "mô hình ML production-grade". Điểm mạnh thật
sự cần nhấn là: tích hợp ML vào 1 pipeline streaming thật, có test, có so
sánh phương pháp — đúng tinh thần "systems thinking" hơn là độ phức tạp của
model.

---

## Bullet point tổng hợp (chọn lọc, đừng dùng hết 1 lúc)

```
- Xây dựng pipeline xử lý dữ liệu real-time end-to-end: Kafka + Spark
  Structured Streaming → SQLite warehouse → REST API (FastAPI), có unit
  test và CI/CD gate thật (GitHub Actions chặn merge khi test fail).
- Đo lường định lượng các quyết định kiến trúc: windowing strategy
  (tumbling/sliding/session), partition key vs data skew (127% chênh lệch
  tải đo được), JSON vs Avro serialization (Avro nhỏ hơn ~35-40%).
- Tích hợp anomaly detection (z-score + IsolationForest) trên dữ liệu
  streaming, viết test bằng dữ liệu tổng hợp có anomaly đã biết trước.
- Thiết kế Backend API tách biệt data layer, test bằng TestClient không cần
  hạ tầng thật, container hoá bằng Docker riêng.
```
