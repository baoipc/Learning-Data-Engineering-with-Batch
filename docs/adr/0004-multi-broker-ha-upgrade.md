# ADR-0004: Nâng cấp lên cụm Kafka 3-broker cho test HA thật

**Trạng thái:** Đã chấp nhận — bổ sung cho ADR-0002 (không thay thế hoàn
toàn, vì single-broker vẫn dùng cho việc học/demo hằng ngày)

## Bối cảnh

ADR-0002 đã ghi nhận việc dùng single-broker là **nợ kỹ thuật có chủ đích**:
không chứng minh được HA thật, chỉ chứng minh được khả năng restart sau
downtime.

## Quyết định

Thêm **`docker-compose.ha.yml`** — cụm Kafka 3-broker riêng biệt, dùng
song song với `docker-compose.yml` (single-broker), KHÔNG thay thế hoàn
toàn, vì:

1. 3-broker tốn tài nguyên hơn (~3x RAM cho Kafka) — không cần thiết chạy
   suốt quá trình học Bước 1-8.
2. Chỉ cần bật 3-broker khi **cụ thể muốn test HA** (Bước 9.3).

## Cấu hình chính

- `replication.factor=3` cho topic test — mỗi partition có 3 bản sao trên
  3 broker khác nhau.
- `min.insync.replicas=2` — Kafka chỉ xác nhận ghi thành công khi ít nhất
  2/3 bản sao đã nhận dữ liệu → vẫn an toàn dữ liệu ngay cả khi 1 broker
  đang chết tại thời điểm ghi.
- Producer dùng `acks=all` + `retries=5` — bắt buộc để tận dụng được
  guarantee của `min.insync.replicas`, nếu không cấu hình đúng phía
  producer thì dù cluster có HA, dữ liệu vẫn có thể mất.

## Kết quả đo được (điền sau khi bạn chạy `ha_fault_tolerance_test.py`)

| Kịch bản | Uptime thực tế |
|---|---|
| Single-broker, kill broker duy nhất | 0% (toàn bộ downtime cho tới khi restart) |
| 3-broker, kill 1/3 broker | *(điền số liệu thật từ file `ha_fault_tolerance_result.csv`)* |

## Bài học rút ra

HA không tự nhiên có được chỉ bằng cách thêm broker — phải cấu hình đúng
BA THỨ cùng lúc: `replication.factor` (phía topic), `min.insync.replicas`
(phía topic), và `acks=all` + `retries` (phía producer). Thiếu 1 trong 3,
hệ thống vẫn có nguy cơ mất dữ liệu hoặc gián đoạn khi 1 node chết.
