"""
check_partition_skew.py
========================
Script đo độ lệch tải (data skew) giữa các partition của 1 topic.

LƯU Ý QUAN TRỌNG (rút ra từ thực tế chạy dự án):
Bản đầu tiên của script này dùng KafkaConsumer đọc N message mẫu rồi đếm theo
partition. Cách này SAI trong thực tế vì thứ tự fetch của consumer không đảm
bảo lấy đại diện đều từ mọi partition trong 1 lần poll -- dễ dẫn tới kết quả
giả (vd. tưởng dữ liệu dồn hết vào 1 partition trong khi thực tế không phải).

=> Bản này dùng trực tiếp OFFSET THẬT của từng partition (qua lệnh Kafka
   'kafka-run-class kafka.tools.GetOffsetShell' bên trong container) -- đây là
   con số chính xác 100%, phản ánh đúng tổng số message mỗi partition đã nhận
   từ đầu tới hiện tại.

CÁCH CHẠY (chạy SAU KHI đã bơm dữ liệu bằng producer):
  python check_partition_skew.py --topic clickstream-no-key
  python check_partition_skew.py --topic clickstream-with-key

Yêu cầu: container Kafka tên "kafka" đang chạy (docker compose up -d),
và user hiện tại có quyền chạy lệnh docker (xem README phần Bước 0).
"""

import argparse
import subprocess


def get_partition_offsets(topic: str, container: str = "kafka",
                           broker: str = "localhost:9092") -> dict:
    """Gọi kafka-run-class GetOffsetShell qua docker exec, trả về {partition: offset}."""
    cmd = [
        "docker", "exec", container,
        "kafka-run-class", "kafka.tools.GetOffsetShell",
        "--broker-list", broker,
        "--topic", topic,
    ]
    result = subprocess.run(cmd, capture_output=True, text=True, check=True)

    offsets = {}
    # Mỗi dòng output có dạng: "topic:partition:offset"
    for line in result.stdout.strip().splitlines():
        parts = line.strip().split(":")
        if len(parts) == 3:
            _, partition_str, offset_str = parts
            offsets[int(partition_str)] = int(offset_str)
    return offsets


def run(args):
    print(f">> Đang lấy offset thật của topic '{args.topic}' qua container "
          f"'{args.container}'...")

    try:
        offsets = get_partition_offsets(args.topic, args.container, args.broker)
    except subprocess.CalledProcessError as e:
        print("!! Lỗi khi chạy docker exec. Kiểm tra:")
        print("   1. Container 'kafka' có đang chạy không: docker compose ps")
        print("   2. User hiện tại có quyền docker không: groups $USER")
        print(f"   Chi tiết lỗi: {e.stderr}")
        return
    except FileNotFoundError:
        print("!! Không tìm thấy lệnh 'docker'. Kiểm tra Docker đã cài chưa.")
        return

    if not offsets:
        print("!! Không lấy được offset nào. Kiểm tra tên topic có đúng không.")
        return

    total = sum(offsets.values())
    num_partitions = len(offsets)
    ideal_per_partition = total / num_partitions

    print("\n=== KẾT QUẢ PHÂN BỔ PARTITION (dựa trên offset thật) ===")
    print(f"Tổng số message trong topic: {total}")
    print(f"Số partition: {num_partitions}")
    print(f"{'Partition':<12}{'Số message':<15}{'Lệch so với lý tưởng'}")

    max_count = max(offsets.values())
    min_count = min(offsets.values())

    for p in sorted(offsets):
        count = offsets[p]
        deviation = (count - ideal_per_partition) / ideal_per_partition * 100
        print(f"{p:<12}{count:<15}{deviation:+.1f}%")

    if min_count > 0:
        max_vs_min = (max_count - min_count) / min_count * 100
        print(f"\nPartition nhiều nhất so với ít nhất: +{max_vs_min:.1f}%")

    print("\n=> Ghi bảng này vào báo cáo so sánh no-key vs with-key (Bước 3).")


def parse_args():
    parser = argparse.ArgumentParser(
        description="Đo data skew giữa các partition Kafka bằng offset thật")
    parser.add_argument("--container", default="kafka",
                         help="Tên container Kafka (mặc định: kafka)")
    parser.add_argument("--broker", default="localhost:9092",
                         help="Địa chỉ broker BÊN TRONG container (mặc định: localhost:9092)")
    parser.add_argument("--topic", required=True, help="Tên topic cần kiểm tra")
    return parser.parse_args()


if __name__ == "__main__":
    run(parse_args())
