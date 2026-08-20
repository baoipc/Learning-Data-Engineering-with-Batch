"""
ha_fault_tolerance_test.py
============================
Buoc 9.3: Test HA THAT tren cum 3-broker.

Khac voi test o Buoc 9.2 (single-broker, tat la mat toan bo he thong),
script nay CHUNG MINH: khi 1 trong 3 broker chet, producer VAN gui duoc
du lieu lien tuc (co the co vai giay gian doan ngan do leader election,
nhung KHONG mat toan bo dich vu).

CACH CHAY:
  1. Dam bao cum HA dang chay: docker compose -f docker-compose.ha.yml up -d
  2. Da tao topic: bash scripts/init-topics-ha.sh
  3. Chay script nay:
     python ha_fault_tolerance_test.py --duration 120

  4. O MOT TERMINAL KHAC, giua luc script dang chay (vd sau 30s), gia lap
     loi that:
     docker stop kafka-2

     Doi ~20s quan sat script co bao loi/gian doan khong, sau do khoi dong
     lai:
     docker start kafka-2

KET QUA: script tu dem so lan gui THANH CONG va THAT BAI, tinh % uptime
thuc te, ghi vao output/ha_fault_tolerance_result.csv -- day la SO LIEU
DINH LUONG chung minh HA that (khac voi mo ta chung chung "he thong tu
phuc hoi").
"""

import argparse
import csv
import os
import time
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import KafkaError


def run(args):
    bootstrap_servers = args.bootstrap_servers.split(",")
    print(f">> Ket noi toi cac broker: {bootstrap_servers}")

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: str(v).encode("utf-8"),
        acks="all",              # cho ca min.insync.replicas xac nhan
        retries=5,                # tu dong retry khi broker tam thoi khong san sang
        retry_backoff_ms=500,
        request_timeout_ms=10000,
    )

    csv_path = args.output_csv
    os.makedirs(os.path.dirname(csv_path) or ".", exist_ok=True)
    csv_is_new = not os.path.exists(csv_path)
    csv_file = open(csv_path, "a", newline="", encoding="utf-8")
    writer = csv.writer(csv_file)
    if csv_is_new:
        writer.writerow(["timestamp", "sequence", "status", "latency_ms", "error"])

    success_count, fail_count = 0, 0
    seq = 0
    start = time.time()

    print(f">> Bat dau gui message moi giay trong {args.duration}s. "
          f"Trong luc nay, thu 'docker stop kafka-2' o terminal khac de test.\n")

    try:
        while time.time() - start < args.duration:
            seq += 1
            t0 = time.perf_counter()
            status, error_msg = "OK", ""
            try:
                future = producer.send(args.topic, value=f"ha-test-message-{seq}")
                future.get(timeout=10)  # cho xac nhan that su (khong chi queue)
                success_count += 1
            except KafkaError as e:
                status, error_msg = "FAIL", str(e)
                fail_count += 1

            latency_ms = (time.perf_counter() - t0) * 1000
            timestamp = datetime.now(timezone.utc).isoformat()

            marker = "✓" if status == "OK" else "✗ LOI"
            print(f"[{seq:04d}] {marker} | latency={latency_ms:.0f}ms"
                  + (f" | {error_msg[:60]}" if error_msg else ""))

            writer.writerow([timestamp, seq, status, f"{latency_ms:.1f}", error_msg])
            csv_file.flush()

            time.sleep(1)

    except KeyboardInterrupt:
        print("\n>> Dung theo yeu cau nguoi dung.")
    finally:
        producer.close()
        csv_file.close()

    total = success_count + fail_count
    uptime_pct = (success_count / total * 100) if total > 0 else 0

    print("\n=== KET QUA TEST HA ===")
    print(f"Tong so message: {total}")
    print(f"Thanh cong: {success_count}")
    print(f"That bai: {fail_count}")
    print(f"Uptime thuc te: {uptime_pct:.2f}%")
    print(f"\n=> Ghi bang nay vao bao cao Buoc 9 (so sanh voi single-broker: "
          f"khi kafka chet, uptime = 0% cho toi khi khoi dong lai).")
    print(f">> Chi tiet da luu: {os.path.abspath(csv_path)}")


def parse_args():
    parser = argparse.ArgumentParser(description="Test HA that tren cum 3-broker")
    parser.add_argument("--bootstrap-servers",
                         default="localhost:9092,localhost:9093,localhost:9094")
    parser.add_argument("--topic", default="clickstream-events-ha")
    parser.add_argument("--duration", type=int, default=120)
    parser.add_argument("--output-csv", default="output/ha_fault_tolerance_result.csv")
    return parser.parse_args()


if __name__ == "__main__":
    run(parse_args())
