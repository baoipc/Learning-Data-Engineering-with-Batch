# ADR-0003: Chiến lược chọn partition key

**Trạng thái:** Đã chấp nhận, dựa trên số liệu thực nghiệm

## Bối cảnh

Kafka cho phép gửi message có key (route theo hash key) hoặc không key
(round-robin/sticky partitioner). Lựa chọn này ảnh hưởng trực tiếp đến việc
phân bổ tải giữa các partition và khả năng xử lý song song theo entity.

## Số liệu thực nghiệm (đo tại Bước 3, xem `producer/output/`)

| Chiến lược | Partition lệch nhiều nhất |
|---|---|
| Không key (round-robin/sticky) | ~0.6% |
| Có key = `user_id` | ~127% (do 5 "hot user" tập trung 30% traffic) |

## Quyết định

- Dùng **key = user_id** cho các topic cần đảm bảo **thứ tự xử lý theo
  entity** (vd. cần Spark session window nhóm đúng theo từng user, cần các
  event của cùng 1 user được xử lý theo đúng thứ tự thời gian).
- Dùng **không key** cho các topic chỉ cần tổng hợp theo thời gian, không
  quan tâm thứ tự trong từng entity (vd. đếm tổng lượt truy cập toàn hệ
  thống theo phút).

## Đánh đổi

Dùng key giúp đảm bảo ordering theo entity nhưng đánh đổi bằng nguy cơ **data
skew** nếu phân phối traffic giữa các entity không đều (hot key). Trong thực
tế, cần giám sát thêm (Grafana panel throughput theo partition) để phát hiện
sớm nếu 1 vài entity trở nên bất thường hoạt động — có thể cần thêm
**salting key** (vd. `user_id + "_" + random(0,N)`) để giảm skew nếu tình
huống hot key trở nên nghiêm trọng trong production thật.
