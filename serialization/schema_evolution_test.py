"""
schema_evolution_test.py
==========================
Buoc 7: Quan ly schema bang Schema Registry + test schema evolution.

Script nay lam 2 viec, theo dung yeu cau de bai:

PHAN A - Dang ky schema that len Schema Registry (co the chup anh man hinh
         xac nhan, hoac mo http://localhost:8081 de xem):
  1. Dang ky schema v1 cho subject "clickstream-avro-value"
  2. Kiem tra compatibility cua schema v2 so voi schema dang co (v1)
  3. Neu tuong thich -> dang ky v2 (tao version moi cho cung subject)
  4. Liet ke lai tat ca version da dang ky de xac nhan

PHAN B - Chung minh THAT (khong chi ly thuyet) rang consumer cu (dung schema
         v1, chua biet field moi) van doc duoc du lieu do producer MOI ghi
         bang schema v2 (co them field 'referrer'):
  1. "Producer moi" encode 1 event bang schema v2
  2. "Consumer cu" decode chinh du lieu do bang schema v1 (writer=v2, reader=v1)
  3. Neu decode thanh cong va KHONG co field 'referrer' trong ket qua (vi
     reader schema v1 khong biet field nay) -> xac nhan schema evolution
     KHONG lam vo consumer cu.

CACH CHAY (yeu cau Schema Registry dang chay - da co san trong docker-compose):
  pip install -r requirements.txt
  python schema_evolution_test.py

Ket qua duoc in ra console + luu vao output/schema_evolution_result.txt
de dinh kem bao cao.
"""

import io
import json
import os
from datetime import datetime, timezone

import fastavro
import requests

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
SCHEMA_V1_PATH = os.path.join(SCRIPT_DIR, "..", "avro_schema", "clickstream_v1.avsc")
SCHEMA_V2_PATH = os.path.join(SCRIPT_DIR, "..", "avro_schema", "clickstream_v2.avsc")

SCHEMA_REGISTRY_URL = "http://localhost:8081"
SUBJECT = "clickstream-avro-value"

log_lines = []


def log(msg: str):
    """In ra console VA luu lai de ghi ra file bao cao."""
    print(msg)
    log_lines.append(msg)


def load_schema_dict(path: str) -> dict:
    with open(path) as f:
        return json.load(f)


def register_schema(schema_dict: dict) -> dict:
    """Dang ky 1 schema cho subject, tra ve response JSON (co id)."""
    url = f"{SCHEMA_REGISTRY_URL}/subjects/{SUBJECT}/versions"
    payload = {"schema": json.dumps(schema_dict)}
    resp = requests.post(
        url, json=payload,
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
    )
    resp.raise_for_status()
    return resp.json()


def check_compatibility(schema_dict: dict) -> dict:
    """Kiem tra schema moi co tuong thich voi version moi nhat dang co khong."""
    url = f"{SCHEMA_REGISTRY_URL}/compatibility/subjects/{SUBJECT}/versions/latest"
    payload = {"schema": json.dumps(schema_dict)}
    resp = requests.post(
        url, json=payload,
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
    )
    resp.raise_for_status()
    return resp.json()


def list_versions() -> list:
    url = f"{SCHEMA_REGISTRY_URL}/subjects/{SUBJECT}/versions"
    resp = requests.get(url)
    resp.raise_for_status()
    return resp.json()


def part_a_register_and_check_compatibility():
    log("=" * 60)
    log("PHAN A: Dang ky schema len Schema Registry")
    log("=" * 60)

    v1_dict = load_schema_dict(SCHEMA_V1_PATH)
    v2_dict = load_schema_dict(SCHEMA_V2_PATH)

    # Buoc 1: dang ky v1
    result_v1 = register_schema(v1_dict)
    log(f"[1] Da dang ky schema v1 cho subject '{SUBJECT}' -> id={result_v1['id']}")

    # Buoc 2: kiem tra compatibility cua v2 so voi latest (v1)
    compat_result = check_compatibility(v2_dict)
    is_compatible = compat_result.get("is_compatible", False)
    log(f"[2] Kiem tra compatibility cua schema v2 (them field 'referrer' co "
        f"default) so voi v1: is_compatible = {is_compatible}")

    if not is_compatible:
        log("!! Schema v2 KHONG tuong thich -> dung lai, kiem tra lai schema.")
        return

    # Buoc 3: dang ky v2 (tao version moi)
    result_v2 = register_schema(v2_dict)
    log(f"[3] Da dang ky schema v2 -> id={result_v2['id']}")

    # Buoc 4: liet ke lai cac version
    versions = list_versions()
    log(f"[4] Danh sach version hien co cho subject '{SUBJECT}': {versions}")
    log(f"    -> Mo trinh duyet: {SCHEMA_REGISTRY_URL}/subjects/{SUBJECT}/versions "
        f"de xem/chup anh man hinh xac nhan cho bao cao.")


def part_b_prove_old_consumer_still_works():
    log("\n" + "=" * 60)
    log("PHAN B: Chung minh consumer cu van doc duoc du lieu schema moi")
    log("=" * 60)

    v1_schema = fastavro.parse_schema(load_schema_dict(SCHEMA_V1_PATH))
    v2_schema = fastavro.parse_schema(load_schema_dict(SCHEMA_V2_PATH))

    # "Producer moi": ghi 1 event bang schema v2 (co field 'referrer')
    new_event = {
        "event_id": "evt-demo-001",
        "user_id": "user_0001",
        "event_type": "click",
        "page": "/checkout",
        "ip_address": "192.168.1.1",
        "user_agent": "demo-agent",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "session_id": "sess1234",
        "referrer": "https://google.com",   # field CHI CO trong v2
    }

    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, v2_schema, new_event)
    payload = buf.getvalue()
    log(f"[1] 'Producer moi' da ghi event bang schema v2 (co field 'referrer'): "
        f"{len(payload)} bytes")

    # "Consumer cu": doc bang schema v1 (KHONG biet field 'referrer')
    # writer_schema=v2 (schema THAT da dung de ghi), reader_schema=v1 (schema
    # cua consumer cu) -- day la co che "schema resolution" cua Avro.
    buf2 = io.BytesIO(payload)
    decoded = fastavro.schemaless_reader(buf2, v2_schema, v1_schema)
    log(f"[2] 'Consumer cu' (dung schema v1) doc duoc: {decoded}")

    if "referrer" not in decoded:
        log("[3] XAC NHAN: field 'referrer' KHONG xuat hien trong ket qua consumer "
            "cu -> dung nhu ky vong, vi consumer cu khong biet field nay ton tai.")
        log("=> SCHEMA EVOLUTION THANH CONG: them field moi co default value "
            "KHONG lam vo consumer cu (backward compatible).")
    else:
        log("!! Bat thuong: consumer cu lai thay field 'referrer' -- kiem tra lai code.")


def save_report(output_path: str):
    os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        f.write(f"Bao cao Schema Evolution - {datetime.now(timezone.utc).isoformat()}\n\n")
        f.write("\n".join(log_lines))
    print(f"\n>> Da luu bao cao vao: {os.path.abspath(output_path)}")


if __name__ == "__main__":
    try:
        part_a_register_and_check_compatibility()
    except requests.exceptions.ConnectionError:
        log("!! Khong ket noi duoc Schema Registry tai " + SCHEMA_REGISTRY_URL)
        log("   Kiem tra: docker compose ps (service 'schema-registry' phai dang Up)")
    part_b_prove_old_consumer_still_works()
    save_report("output/schema_evolution_result.txt")
