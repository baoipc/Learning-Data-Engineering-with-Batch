"""
late_event_producer.py
========================
Producer giả lập tình huống LATE DATA: một số event được gửi tới Kafka
với "event_time" (thời gian sự kiện thực tế xảy ra) đã bị TRỄ so với hiện tại
-- mô phỏng tình huống thật: network chậm, client gửi log bị delay, producer
buffer bị nghẽn v.v.

MỤC ĐÍCH: chạy song song với window_comparison_job.py để QUAN SÁT watermark
xử lý late data thế nào:
- Event trễ NHƯNG vẫn trong ngưỡng watermark -> vẫn được tính vào đúng window.
- Event trễ VƯỢT ngưỡng watermark -> Spark ÂM THẦM LOẠI BỎ (không tính),
  vì window đó đã bị "chốt" (watermark đã trôi qua).

CÁCH CHẠY:
  # Terminal 1: chạy Spark job (watermark 30 giây)
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \\
    window_comparison_job.py --topic clickstream-events \\
    --window-type tumbling --window-size "1 minute" --watermark "30 seconds"

  # Terminal 2: chạy producer bình thường (dữ liệu đúng giờ)
  python clickstream_producer.py --topic clickstream-events --mode no-key --rate 50

  # Terminal 3: chạy late producer này song song (dữ liệu bị trễ)
  python late_event_producer.py --topic clickstream-events --rate 10 \\
    --late-probability 0.5 --late-seconds-min 10 --late-seconds-max 90

  --late-seconds-max 90 > watermark 30s -> một phần event sẽ bị Spark loại bỏ,
  bạn sẽ thấy rõ trong log console của Spark job (số event_count không khớp
  với tổng số event đã gửi thực tế).
"""

import argparse
import json
import random
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer
from faker import Faker

fake = Faker()

PAGES = ["/home", "/product/123", "/cart", "/checkout", "/search"]
EVENT_TYPES = ["page_view", "click", "add_to_cart", "purchase"]
USER_IDS = [f"user_{i:04d}" for i in range(100)]


def generate_event(late_probability: float, late_min: int, late_max: int) -> dict:
    now = datetime.now(timezone.utc)

    is_late = random.random() < late_probability
    if is_late:
        delay_seconds = random.randint(late_min, late_max)
        event_time = now - timedelta(seconds=delay_seconds)
    else:
        delay_seconds = 0
        event_time = now

    event = {
        "event_id": fake.uuid4(),
        "user_id": random.choice(USER_IDS),
        "event_type": random.choice(EVENT_TYPES),
        "page": random.choice(PAGES),
        "ip_address": fake.ipv4(),
        "user_agent": fake.user_agent(),
        "event_time": event_time.isoformat(),
        "session_id": fake.uuid4()[:8],
        # field phụ, KHÔNG nằm trong schema Spark, chỉ để bạn debug bằng mắt
        # khi xem message trên Kafdrop
        "_debug_delay_seconds": delay_seconds,
        "_debug_is_late": is_late,
    }
    return event


def run(args):
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=5,
        acks="all",
    )

    print(f">> Gửi late-data test vào topic '{args.topic}' | "
          f"late_probability={args.late_probability} | "
          f"delay range=[{args.late_seconds_min}, {args.late_seconds_max}]s")

    sleep_interval = 1.0 / args.rate if args.rate > 0 else 0
    sent, late_sent = 0, 0
    start = time.time()

    try:
        while True:
            event = generate_event(
                args.late_probability, args.late_seconds_min, args.late_seconds_max
            )
            producer.send(args.topic, value=event)
            sent += 1
            if event["_debug_is_late"]:
                late_sent += 1

            if args.duration and (time.time() - start) >= args.duration:
                break
            if sleep_interval:
                time.sleep(sleep_interval)

    except KeyboardInterrupt:
        print("\n>> Dừng theo yêu cầu người dùng.")
    finally:
        producer.flush()
        producer.close()
        print(f">> Tổng đã gửi: {sent} | Trong đó late: {late_sent} "
              f"({late_sent / max(sent,1) * 100:.1f}%)")
        print(">> So sánh số này với event_count Spark in ra để thấy bao nhiêu "
              "event bị watermark loại bỏ.")


def parse_args():
    parser = argparse.ArgumentParser(description="Producer giả lập late data để test watermarking")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", required=True)
    parser.add_argument("--rate", type=float, default=10)
    parser.add_argument("--duration", type=int, default=None)
    parser.add_argument("--late-probability", type=float, default=0.5,
                         help="Xác suất 1 event bị 'trễ' (0.0 - 1.0)")
    parser.add_argument("--late-seconds-min", type=int, default=10)
    parser.add_argument("--late-seconds-max", type=int, default=90)
    return parser.parse_args()


if __name__ == "__main__":
    run(parse_args())
