"""
consumer_group_demo.py
========================
Buoc 9: Kiem tra kha nang chiu loi cua consumer group.

Chay NHIEU instance cua script nay CUNG group_id, doc tu topic co nhieu
partition (vd clickstream-events, 3 partition). Kafka se TU DONG chia deu
partition cho cac instance dang song.

Khi ban TAT (Ctrl+C) 1 instance giua chung, Kafka group coordinator se kich
hoat REBALANCE: cac partition cua instance vua tat duoc GAN LAI cho cac
instance con lai -- day chinh la bang chung he thong TU PHUC HOI ma de bai
yeu cau quan sat.

CACH CHAY (mo 3 terminal RIENG, cung venv producer):

  # Terminal 1
  python consumer_group_demo.py --topic clickstream-events \\
    --group-id demo-group --instance-name consumer-A

  # Terminal 2
  python consumer_group_demo.py --topic clickstream-events \\
    --group-id demo-group --instance-name consumer-B

  # Terminal 3
  python consumer_group_demo.py --topic clickstream-events \\
    --group-id demo-group --instance-name consumer-C

Dam bao producer (clickstream_producer.py) dang chay song song de co du
lieu cho consumer doc.

QUAN SAT:
  1. Luc ca 3 dang chay: moi consumer giu ~1 partition (topic co 3 partition).
  2. Ctrl+C tat consumer-B -> xem log cua consumer-A va consumer-C, se thay
     dong "Rebalance: DUOC GAN partitions" -- xac nhan 2 consumer con lai da
     chia lai 3 partition cho nhau.
  3. Mo Grafana dashboard (http://localhost:3000) song song de xem
     consumer lag TANG dot ngot ngay luc rebalance (vi tam thoi khong ai doc
     partition cua consumer-B) roi GIAM VE BINH THUONG sau vai giay khi
     rebalance xong -- day la bang chung true nhat cho bao cao.
"""

import argparse

from kafka import KafkaConsumer
from kafka.consumer.subscription_state import ConsumerRebalanceListener


class LoggingRebalanceListener(ConsumerRebalanceListener):
    def __init__(self, name: str):
        self.name = name

    def on_partitions_revoked(self, revoked):
        partitions = sorted([tp.partition for tp in revoked])
        print(f"[{self.name}] >> REBALANCE: bi thu hoi partitions {partitions}")

    def on_partitions_assigned(self, assigned):
        partitions = sorted([tp.partition for tp in assigned])
        print(f"[{self.name}] >> REBALANCE: duoc GAN partitions {partitions}")


def run(args):
    listener = LoggingRebalanceListener(args.instance_name)

    consumer = KafkaConsumer(
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group_id,
        auto_offset_reset="latest",
        enable_auto_commit=True,
    )
    consumer.subscribe([args.topic], listener=listener)

    print(f"[{args.instance_name}] Bat dau consume | group={args.group_id} | "
          f"topic={args.topic}")
    print(f"[{args.instance_name}] Nhan Ctrl+C de mo phong instance nay 'chet' "
          f"(vd. crash, deploy lai, mat ket noi)\n")

    count = 0
    try:
        for _ in consumer:
            count += 1
            if count % 50 == 0:
                assignment = sorted([tp.partition for tp in consumer.assignment()])
                print(f"[{args.instance_name}] Da doc {count} message | "
                      f"dang giu partitions {assignment}")
    except KeyboardInterrupt:
        print(f"\n[{args.instance_name}] Dung theo yeu cau nguoi dung "
              f"(mo phong instance nay bi tat).")
    finally:
        consumer.close()
        print(f"[{args.instance_name}] Da dong ket noi.")


def parse_args():
    parser = argparse.ArgumentParser(
        description="Demo consumer group rebalance - test fault tolerance")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", required=True)
    parser.add_argument("--group-id", required=True)
    parser.add_argument("--instance-name", required=True,
                         help="Ten de phan biet cac instance trong log (vd: consumer-A)")
    return parser.parse_args()


if __name__ == "__main__":
    run(parse_args())
