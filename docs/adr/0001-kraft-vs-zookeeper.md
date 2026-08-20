# ADR-0001: Dùng Kafka KRaft mode thay vì Zookeeper

**Trạng thái:** Đã chấp nhận

## Bối cảnh

Kafka truyền thống cần Zookeeper để quản lý metadata cluster (danh sách
broker, leader election, cấu hình topic). Từ Kafka 2.8+ (ổn định production
từ 3.3+), Kafka hỗ trợ **KRaft mode** — tự quản lý metadata nội bộ bằng giao
thức Raft, không cần Zookeeper riêng.

## Quyết định

Dùng **KRaft mode** cho toàn bộ dự án, không dựng Zookeeper.

## Lý do

1. **Ít container hơn** — giảm 1 service cần quản lý, tiết kiệm tài nguyên
   cho máy demo cá nhân.
2. **Xu hướng ngành** — Confluent đã công bố lộ trình loại bỏ Zookeeper hoàn
   toàn khỏi Kafka; các cụm Kafka mới trong production hiện nay (kể cả
   Confluent Cloud) đều dùng KRaft.
3. **Đơn giản hoá troubleshooting** — không cần đồng bộ trạng thái giữa 2 hệ
   thống (Kafka + Zookeeper) khi debug.

## Đánh đổi (trade-off) cần biết

- Tài liệu/tutorial cũ trên mạng phần lớn vẫn viết cho Zookeeper mode — cần
  chuyển đổi cấu hình khi tham khảo.
- Một số tool cũ (vài phiên bản Kafka Manager/CMAK đời cũ) giả định có
  Zookeeper, không tương thích thẳng với KRaft.

## Hệ quả

`docker-compose.yml` chỉ cần 1 service `kafka` với `KAFKA_PROCESS_ROLES:
broker,controller`, không có service `zookeeper` riêng.
