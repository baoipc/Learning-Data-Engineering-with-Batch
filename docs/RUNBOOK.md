# Runbook: Xử lý sự cố (Incident Response)

> Tài liệu này mô phỏng "runbook" mà đội vận hành (on-call) dùng khi nhận
> được alert. Format chuẩn: Triệu chứng → Chẩn đoán → Khắc phục → Phòng ngừa.

---

## Sự cố 1: Alert `HighConsumerLag` (Prometheus)

### Triệu chứng
Prometheus alert `HighConsumerLag` chuyển sang trạng thái `firing`. Grafana
dashboard panel "Consumer Lag" tăng liên tục, không giảm.

### Chẩn đoán
1. Kiểm tra consumer group còn sống không:
   ```bash
   docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
     --describe --group <ten-group>
   ```
   Nếu không thấy consumer nào trong group → consumer đã chết, không phải
   do chậm xử lý.
2. Nếu consumer vẫn sống, kiểm tra throughput producer có tăng đột biến
   không (xem Grafana panel Throughput) — lag tăng do producer bơm nhanh
   hơn khả năng consumer xử lý là nguyên nhân phổ biến nhất.
3. Kiểm tra tài nguyên máy chạy consumer/Spark job:
   ```bash
   free -h
   docker stats
   ```

### Khắc phục
- **Nếu consumer chết:** khởi động lại consumer/Spark job.
- **Nếu do throughput tăng đột biến:** tăng số partition + số consumer
  instance trong group (scale out) để xử lý song song nhiều hơn.
- **Nếu do tài nguyên máy hết:** tăng RAM/CPU cho container, hoặc giảm
  batch size / tăng `processingTime` trigger interval của Spark job.

### Phòng ngừa
- Đặt ngưỡng alert thấp hơn (cảnh báo sớm) nếu lag có xu hướng tăng dần
  đều theo thời gian, không đợi vượt ngưỡng cứng mới biết.
- Cân nhắc auto-scaling consumer group dựa trên lag (production thật dùng
  KEDA hoặc custom autoscaler theo Kafka lag metric).

---

## Sự cố 2: Container Kafka không khởi động / restart liên tục

### Triệu chứng
`docker compose ps` cho thấy `kafka` ở trạng thái `Restarting` hoặc
`Exited`.

### Chẩn đoán
```bash
docker compose logs kafka --tail=50
```
Các nguyên nhân thường gặp:
- RAM không đủ → log có dòng liên quan `OutOfMemoryError`.
- Port 9092 đã bị chiếm bởi tiến trình khác → `sudo lsof -i :9092`.
- Volume dữ liệu cũ bị hỏng (do tắt máy đột ngột trước đó).

### Khắc phục
```bash
# Neu do port bi chiem
sudo lsof -i :9092    # tim PID dang chiem, kill neu can

# Neu do volume hong (mat du lieu, chi dung khi khong con cach nao khac)
docker compose down -v
docker compose up -d
```

### Phòng ngừa
- Luôn `docker compose down` (không phải `kill -9` hay tắt máy đột ngột)
  trước khi tắt máy, để Kafka có thời gian flush dữ liệu an toàn.

---

## Sự cố 3: Schema Registry từ chối đăng ký schema mới

### Triệu chứng
`schema_evolution_test.py` báo lỗi `is_compatible: false`, hoặc HTTP 409
Conflict khi gọi API đăng ký schema.

### Chẩn đoán
Xem message lỗi trả về từ Schema Registry — thường chỉ rõ field nào vi phạm
compatibility (vd. xoá field không có default, đổi kiểu dữ liệu field).

### Khắc phục
- Đảm bảo field mới thêm vào **luôn có `default` value**.
- Không đổi kiểu dữ liệu của field đã tồn tại (vd. `string` → `int`) trong
  cùng 1 lần thay đổi — nếu bắt buộc phải đổi, cần tạo subject/topic mới.

### Phòng ngừa
Thêm bước `test-schema-registry` vào CI pipeline (đã có trong
`.github/workflows/ci.yml`) — chặn merge code nếu schema mới không tương
thích, phát hiện lỗi TRƯỚC khi lên production thay vì sau.
