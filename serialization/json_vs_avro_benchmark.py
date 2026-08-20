"""
json_vs_avro_benchmark.py
===========================
So sanh serialization format JSON vs Avro cho message clickstream (Buoc 6):
  - Kich thuoc message trung binh (bytes)
  - Thoi gian serialize trung binh (micro-giay)
  - Thoi gian deserialize trung binh (micro-giay)

Chay HOAN TOAN LOCAL (khong can Kafka dang chay) vi chi do serialize/deserialize
tren bo nho, khong lien quan mang.

CACH CHAY:
  pip install -r requirements.txt
  python json_vs_avro_benchmark.py --sample-size 5000

KET QUA: in ra console + ghi vao output/serialization_benchmark.csv
"""

import argparse
import csv
import io
import json
import os
import random
import time
from datetime import datetime, timezone

import fastavro
from faker import Faker

fake = Faker()

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
SCHEMA_V1_PATH = os.path.join(SCRIPT_DIR, "..", "avro_schema", "clickstream_v1.avsc")

PAGES = ["/home", "/product/123", "/cart", "/checkout", "/search"]
EVENT_TYPES = ["page_view", "click", "add_to_cart", "purchase"]


def load_avro_schema(path: str):
    with open(path) as f:
        schema_dict = json.load(f)
    return fastavro.parse_schema(schema_dict)


def generate_event() -> dict:
    return {
        "event_id": fake.uuid4(),
        "user_id": f"user_{random.randint(0, 499):04d}",
        "event_type": random.choice(EVENT_TYPES),
        "page": random.choice(PAGES),
        "ip_address": fake.ipv4(),
        "user_agent": fake.user_agent(),
        "event_time": datetime.now(timezone.utc).isoformat(),
        "session_id": fake.uuid4()[:8],
    }


def benchmark(n: int) -> dict:
    schema = load_avro_schema(SCHEMA_V1_PATH)
    events = [generate_event() for _ in range(n)]

    json_sizes, avro_sizes = [], []
    json_ser_times, avro_ser_times = [], []
    json_deser_times, avro_deser_times = [], []

    for event in events:
        # ---- JSON: serialize ----
        t0 = time.perf_counter()
        json_bytes = json.dumps(event).encode("utf-8")
        t1 = time.perf_counter()
        json_ser_times.append(t1 - t0)
        json_sizes.append(len(json_bytes))

        # ---- JSON: deserialize ----
        t0 = time.perf_counter()
        _ = json.loads(json_bytes.decode("utf-8"))
        t1 = time.perf_counter()
        json_deser_times.append(t1 - t0)

        # ---- Avro: serialize ----
        buf = io.BytesIO()
        t0 = time.perf_counter()
        fastavro.schemaless_writer(buf, schema, event)
        t1 = time.perf_counter()
        avro_ser_times.append(t1 - t0)
        avro_bytes = buf.getvalue()
        avro_sizes.append(len(avro_bytes))

        # ---- Avro: deserialize ----
        buf2 = io.BytesIO(avro_bytes)
        t0 = time.perf_counter()
        _ = fastavro.schemaless_reader(buf2, schema)
        t1 = time.perf_counter()
        avro_deser_times.append(t1 - t0)

    def avg(lst):
        return sum(lst) / len(lst)

    json_avg_size = avg(json_sizes)
    avro_avg_size = avg(avro_sizes)

    return {
        "sample_size": n,
        "json_avg_size_bytes": round(json_avg_size, 1),
        "avro_avg_size_bytes": round(avro_avg_size, 1),
        "size_reduction_pct": round((1 - avro_avg_size / json_avg_size) * 100, 1),
        "json_avg_serialize_us": round(avg(json_ser_times) * 1e6, 2),
        "avro_avg_serialize_us": round(avg(avro_ser_times) * 1e6, 2),
        "json_avg_deserialize_us": round(avg(json_deser_times) * 1e6, 2),
        "avro_avg_deserialize_us": round(avg(avro_deser_times) * 1e6, 2),
    }


def print_result(result: dict):
    print("\n=== KET QUA SO SANH JSON vs AVRO ===")
    print(f"So mau: {result['sample_size']}")
    print(f"{'Chi so':<28}{'JSON':<15}{'Avro':<15}")
    print(f"{'Kich thuoc TB (bytes)':<28}{result['json_avg_size_bytes']:<15}{result['avro_avg_size_bytes']:<15}")
    print(f"{'Serialize TB (us)':<28}{result['json_avg_serialize_us']:<15}{result['avro_avg_serialize_us']:<15}")
    print(f"{'Deserialize TB (us)':<28}{result['json_avg_deserialize_us']:<15}{result['avro_avg_deserialize_us']:<15}")
    print(f"\n=> Avro nho hon JSON khoang {result['size_reduction_pct']}% (kich thuoc message).")
    print("=> Ghi bang nay vao bao cao so sanh serialization (Buoc 6).")


def save_csv(result: dict, output_path: str):
    os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
    file_is_new = not os.path.exists(output_path)
    with open(output_path, mode="a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["recorded_at"] + list(result.keys()))
        if file_is_new:
            writer.writeheader()
        writer.writerow({"recorded_at": datetime.now(timezone.utc).isoformat(), **result})
    print(f"\n>> Da ghi ket qua vao: {os.path.abspath(output_path)}")


def parse_args():
    parser = argparse.ArgumentParser(description="So sanh JSON vs Avro serialization")
    parser.add_argument("--sample-size", type=int, default=5000)
    parser.add_argument("--output-csv", default="output/serialization_benchmark.csv")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    result = benchmark(args.sample_size)
    print_result(result)
    save_csv(result, args.output_csv)
