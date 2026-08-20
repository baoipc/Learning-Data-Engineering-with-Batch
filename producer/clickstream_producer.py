"""
clickstream_producer.py
========================
Producer giả lập luồng sự kiện clickstream (giống log truy cập website)
và gửi liên tục vào Kafka.

MỤC ĐÍCH SỬ DỤNG:
1. Sinh dữ liệu real-time cho Spark Structured Streaming xử lý (Bước 4-5).
2. Hỗ trợ 2 chế độ để so sánh partition strategy (Bước 3):
   - "no-key"   : không gửi key -> Kafka tự round-robin dữ liệu vào các partition
   - "with-key" : gửi key = user_id -> cùng 1 user luôn rơi vào cùng 1 partition
3. In ra throughput (msg/giây) mỗi 5 giây để bạn đo và so sánh.

CÁCH CHẠY:
  pip install -r requirements.txt

  # Chế độ không key (round-robin)
  python clickstream_producer.py --topic clickstream-no-key --mode no-key --rate 200

  # Chế độ có key (partition theo user_id)
  python clickstream_producer.py --topic clickstream-with-key --mode with-key --rate 200

  --rate: số message muốn gửi mỗi giây (xấp xỉ)
  --duration: chạy trong bao nhiêu giây (mặc định chạy vô hạn tới khi Ctrl+C)
"""

import argparse
import csv
import json
import os
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer
from faker import Faker

fake = Faker()

# Danh sách trang giả lập trên 1 website thương mại điện tử
PAGES = [
    "/home", "/product/123", "/product/456", "/product/789",
    "/cart", "/checkout", "/search", "/category/electronics",
    "/category/fashion", "/login", "/profile", "/order-history",
]

EVENT_TYPES = ["page_view", "click", "add_to_cart", "purchase", "search"]

# Giả lập một tập user_id cố định (không phải random vô hạn) để khi dùng
# "with-key" ta thấy rõ cùng user luôn về cùng partition
USER_POOL_SIZE = 500
USER_IDS = [f"user_{i:04d}" for i in range(USER_POOL_SIZE)]

# Cố tình cho một vài user "siêu năng động" (hot key) để tạo ra tình huống
# data skew thực tế khi test với key -> partition sẽ lệch tải rõ rệt
HOT_USERS = USER_IDS[:5]


def generate_event() -> dict:
    """Sinh 1 sự kiện clickstream giả lập."""
    # 30% khả năng sự kiện đến từ 1 trong 5 "hot user" -> mô phỏng data skew
    if random.random() < 0.3:
        user_id = random.choice(HOT_USERS)
    else:
        user_id = random.choice(USER_IDS)

    event = {
        "event_id": fake.uuid4(),
        "user_id": user_id,
        "event_type": random.choice(EVENT_TYPES),
        "page": random.choice(PAGES),
        "ip_address": fake.ipv4(),
        "user_agent": fake.user_agent(),
        # timestamp theo giờ UTC, dùng ISO format để Spark dễ parse
        "event_time": datetime.now(timezone.utc).isoformat(),
        "session_id": fake.uuid4()[:8],
    }
    return event


def build_producer(bootstrap_servers: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        linger_ms=5,          # gom nhẹ message lại để tăng throughput
        acks="all",           # đảm bảo message được ghi an toàn
    )


def run(args):
    producer = build_producer(args.bootstrap_servers)

    csv_path = args.output_csv or f"output/producer_{args.mode}_{args.topic}.csv"
    os.makedirs(os.path.dirname(csv_path) or ".", exist_ok=True)
    csv_is_new = not os.path.exists(csv_path)
    csv_file = open(csv_path, mode="a", newline="", encoding="utf-8")
    csv_writer = csv.writer(csv_file)
    if csv_is_new:
        csv_writer.writerow(["recorded_at", "topic", "mode", "sent_in_window", "throughput_msg_per_s"])

    print(f">> Bắt đầu gửi vào topic '{args.topic}' | mode={args.mode} | "
          f"rate≈{args.rate} msg/s")
    print(f">> Throughput mỗi 5 giây sẽ được ghi vào file: {os.path.abspath(csv_path)}")

    sleep_interval = 1.0 / args.rate if args.rate > 0 else 0
    sent_count = 0
    window_start = time.time()
    start_time = time.time()

    try:
        while True:
            event = generate_event()

            if args.mode == "with-key":
                key = event["user_id"]      # key = user_id -> partition theo user
            else:
                key = None                  # không key -> Kafka round-robin

            producer.send(args.topic, key=key, value=event)
            sent_count += 1

            # In throughput mỗi 5 giây + ghi ra CSV để không bị mất số liệu
            now = time.time()
            if now - window_start >= 5:
                throughput = sent_count / (now - window_start)
                recorded_at = datetime.now(timezone.utc).isoformat()
                print(f"[{datetime.now().strftime('%H:%M:%S')}] "
                      f"Đã gửi tổng {sent_count} msg | "
                      f"throughput ≈ {throughput:.1f} msg/s")
                csv_writer.writerow([recorded_at, args.topic, args.mode, sent_count, f"{throughput:.2f}"])
                csv_file.flush()
                sent_count = 0
                window_start = now

            if args.duration and (now - start_time) >= args.duration:
                print(">> Đã hết thời gian chạy (--duration). Dừng producer.")
                break

            if sleep_interval:
                time.sleep(sleep_interval)

    except KeyboardInterrupt:
        print("\n>> Dừng producer theo yêu cầu người dùng (Ctrl+C).")
    finally:
        producer.flush()
        producer.close()
        csv_file.close()
        print(">> Producer đã đóng kết nối an toàn.")
        print(f">> Toàn bộ log throughput đã lưu tại: {os.path.abspath(csv_path)}")


def parse_args():
    parser = argparse.ArgumentParser(description="Kafka clickstream producer giả lập")
    parser.add_argument("--bootstrap-servers", default="localhost:9092",
                         help="Địa chỉ Kafka broker (mặc định localhost:9092)")
    parser.add_argument("--topic", required=True, help="Tên topic Kafka đích")
    parser.add_argument("--mode", choices=["no-key", "with-key"], default="no-key",
                         help="no-key: round-robin | with-key: partition theo user_id")
    parser.add_argument("--rate", type=float, default=100,
                         help="Số message/giây muốn gửi (mặc định 100)")
    parser.add_argument("--duration", type=int, default=None,
                         help="Số giây chạy trước khi tự dừng (mặc định: chạy tới khi Ctrl+C)")
    parser.add_argument("--output-csv", default=None,
                         help="Đường dẫn file CSV ghi log throughput (mặc định: output/producer_<mode>_<topic>.csv)")
    return parser.parse_args()


if __name__ == "__main__":
    run(parse_args())
