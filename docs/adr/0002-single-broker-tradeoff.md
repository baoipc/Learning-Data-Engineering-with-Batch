# ADR-0002: Single broker cho môi trường demo (đánh đổi có chủ đích)

**Trạng thái:** Đã chấp nhận, có ghi nhận nợ kỹ thuật (technical debt)

## Bối cảnh

Kafka production thật luôn chạy tối thiểu 3 broker để đảm bảo:
- Replication factor ≥ 3 → dữ liệu không mất khi 1 node chết.
- `min.insync.replicas` ≥ 2 → không mất dữ liệu ngay cả khi có node đang lỗi
  tạm thời.
- High Availability (HA) thật — hệ thống tiếp tục phục vụ khi 1 node chết,
  không có downtime.

Dự án này chạy trên máy cá nhân (Ubuntu 20.04, tài nguyên giới hạn).

## Quyết định

Dùng **1 Kafka broker duy nhất**, `replication.factor=1` cho tất cả topic.

## Lý do

1. Máy demo cá nhân không đủ RAM/CPU chạy ổn định 3 broker + Spark +
   Prometheus + Grafana cùng lúc.
2. Mục tiêu dự án là **học và chứng minh hiểu cơ chế** (partition, window,
   watermark, schema evolution, monitoring) — những khái niệm này không đòi
   hỏi multi-broker để minh hoạ.

## Hệ quả — GIỚI HẠN CẦN Ý THỨC RÕ

- Test "tắt broker" trong dự án này (Bước 9.2) chỉ chứng minh được khả năng
  **khởi động lại và phục hồi sau downtime**, **KHÔNG** chứng minh được khả
  năng **chịu lỗi liên tục không gián đoạn** (đúng nghĩa HA).
- Nếu broker duy nhất chết, **toàn bộ hệ thống ngừng phục vụ** cho tới khi
  broker sống lại — đây là single point of failure (SPOF), không chấp nhận
  được trong production thật.

## Kế hoạch nâng cấp khi cần môi trường production thật

Xem `terraform/` — blueprint dùng **AWS MSK (Managed Streaming for Kafka)**
với 3 broker tối thiểu, trải trên nhiều Availability Zone, `replication.
factor=3`. Đây là hướng đi đúng khi chuyển từ demo sang production, không
phải tự vận hành Kafka cluster nhiều node bằng tay.
