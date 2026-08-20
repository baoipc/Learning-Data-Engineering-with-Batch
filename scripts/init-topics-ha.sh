#!/bin/bash
# ============================================================
# init-topics-ha.sh - tao topic cho cum HA (3 broker)
# replication-factor=3 (moi partition co 3 ban sao tren 3 broker khac nhau)
# min.insync.replicas=2 (can it nhat 2/3 ban sao xac nhan moi coi la ghi
# thanh cong -- dam bao khong mat du lieu ngay ca khi 1 broker vua chet)
# ============================================================

set -e

BROKER="localhost:9092,localhost:9093,localhost:9094"

echo ">> Cho cum 3-broker on dinh..."
sleep 10

create_topic () {
  local topic_name=$1
  local partitions=$2

  echo ">> Tao topic: $topic_name (partitions=$partitions, replication=3, min.insync.replicas=2)"
  docker exec kafka-1 kafka-topics \
    --bootstrap-server "$BROKER" \
    --create \
    --if-not-exists \
    --topic "$topic_name" \
    --partitions "$partitions" \
    --replication-factor 3 \
    --config min.insync.replicas=2
}

create_topic "clickstream-events-ha" 3

echo ">> Danh sach topic:"
docker exec kafka-1 kafka-topics --bootstrap-server "$BROKER" --list

echo ">> Kiem tra chi tiet phan bo replica:"
docker exec kafka-1 kafka-topics --bootstrap-server "$BROKER" --describe --topic clickstream-events-ha

echo ">> Hoan tat. Chu y cot 'Replicas' va 'Isr' trong output tren -- moi"
echo "   partition phai co 3 broker trong Replicas va 3 (hoac >=2) trong Isr."
