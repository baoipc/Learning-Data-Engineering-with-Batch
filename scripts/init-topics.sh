#!/bin/bash
# ============================================================
# Script khởi tạo topic tự động cho pipeline.
# Chạy SAU KHI docker-compose up đã lên hoàn tất.
# Cách chạy: bash scripts/init-topics.sh
# ============================================================

set -e

BROKER="localhost:9092"

echo ">> Cho Kafka thời gian khởi động ổn định..."
sleep 5

create_topic () {
  local topic_name=$1
  local partitions=$2
  local replication=$3

  echo ">> Tạo topic: $topic_name (partitions=$partitions, replication=$replication)"
  docker exec kafka kafka-topics \
    --bootstrap-server "$BROKER" \
    --create \
    --if-not-exists \
    --topic "$topic_name" \
    --partitions "$partitions" \
    --replication-factor "$replication"
}

# Topic chính: clickstream events (dùng cho Bước 4-5, so sánh window)
create_topic "clickstream-events" 3 1

# Topic phụ dùng riêng cho Bước 3: so sánh partition strategy
# - "no-key": producer không gửi key -> Kafka round-robin
# - "with-key": producer gửi key = user_id -> cùng user luôn vào 1 partition
create_topic "clickstream-no-key" 3 1
create_topic "clickstream-with-key" 3 1

# Topic dùng cho Bước 6-7: so sánh JSON vs Avro + Schema Registry
create_topic "clickstream-json" 3 1
create_topic "clickstream-avro" 3 1

echo ">> Danh sách topic hiện có:"
docker exec kafka kafka-topics --bootstrap-server "$BROKER" --list

echo ">> Hoàn tất khởi tạo topic."
