# Terraform Blueprint: Deploy lên AWS (tham khảo, KHÔNG chạy trong demo)

## Mục đích

Thư mục này **KHÔNG được chạy** trong quá trình demo/học tập (sẽ tốn phí AWS
thật). Đây là **bản thiết kế tham khảo** (reference architecture) thể hiện:
nếu pipeline này cần chuyển từ máy cá nhân sang production thật, kiến trúc
hạ tầng sẽ trông như thế nào và dùng Terraform để provision thay vì làm tay.

## Kiến trúc đề xuất

| Thành phần local (docker-compose) | Thay thế bằng AWS service | Lý do |
|---|---|---|
| Kafka container (1 broker) | **Amazon MSK** (Managed Streaming for Kafka), 3 broker, 3 AZ | Managed, tự động thay broker chết, giám sát tích hợp CloudWatch |
| Schema Registry container | **AWS Glue Schema Registry** hoặc Confluent Schema Registry chạy trên ECS | Managed, không cần tự vận hành |
| Spark job chạy tay | **Amazon EMR** (Spark on EMR) hoặc **AWS Glue Streaming Jobs** | Tự động scale, tích hợp checkpoint vào S3 |
| Prometheus + Grafana container | **Amazon Managed Service for Prometheus** + **Amazon Managed Grafana** | Managed, không cần tự backup dữ liệu metric |
| Producer script chạy tay | **AWS Lambda** (nếu tần suất thấp) hoặc **ECS Fargate task** (chạy liên tục) | Tự động restart khi lỗi, không cần quản lý server |
| Volume Docker | **Amazon S3** (checkpoint Spark) + **EBS** (Kafka log) | Durable, backup tự động |

## File trong thư mục này

- `main.tf` — khung Terraform chính (provider, module MSK) — **là bản
  skeleton minh hoạ cấu trúc**, cần điền thêm biến môi trường thật (VPC ID,
  subnet, security group) trước khi có thể `terraform apply` thật.
- `variables.tf` — các biến cấu hình (số broker, instance type...)

## Cách dùng nếu MUỐN deploy thật (ngoài phạm vi demo)

```bash
cd terraform
terraform init
terraform plan    # xem truoc se tao nhung gi, KHONG tao that
# terraform apply   # CHI chay khi da xac nhan chi phi va co AWS account that
```

⚠️ **Chi phí ước tính:** MSK 3-broker (kafka.m5.large) + EMR cluster nhỏ ≈
$300-500/tháng nếu chạy 24/7 — đây là lý do dự án demo dùng docker-compose
local thay vì deploy thật.
