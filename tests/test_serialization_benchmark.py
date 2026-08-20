"""
test_serialization_benchmark.py
=================================
Unit test cho logic benchmark JSON vs Avro.

Y NGHIA: hau het portfolio ca nhan chi co script "chay tay va nhin so".
Co unit test the hien ban BIET code cua minh dung, khong chi "co ve chay
duoc" -- day la diem khac biet ro rang khi phong van.

CACH CHAY:
  cd tests
  pip install pytest
  pytest -v test_serialization_benchmark.py
"""

import io
import json
import os
import sys

import fastavro

# Them thu muc serialization/ vao path de import duoc module can test
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(SCRIPT_DIR, "..", "serialization"))

from json_vs_avro_benchmark import generate_event, load_avro_schema, SCHEMA_V1_PATH  # noqa: E402


def test_generate_event_has_required_fields():
    """Event sinh ra phai co du 8 field theo dung schema."""
    event = generate_event()
    required_fields = {
        "event_id", "user_id", "event_type", "page",
        "ip_address", "user_agent", "event_time", "session_id",
    }
    assert required_fields.issubset(event.keys())


def test_avro_encode_decode_roundtrip():
    """Encode roi decode lai bang Avro phai ra dung du lieu ban dau."""
    schema = load_avro_schema(SCHEMA_V1_PATH)
    event = generate_event()

    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, schema, event)
    buf.seek(0)
    decoded = fastavro.schemaless_reader(buf, schema)

    assert decoded["event_id"] == event["event_id"]
    assert decoded["user_id"] == event["user_id"]
    assert decoded["event_type"] == event["event_type"]


def test_avro_smaller_than_json():
    """Avro PHAI nho hon JSON cho cung 1 event -- day la ly do chinh dung Avro.
    Neu test nay fail, nghia la co bug trong logic serialize."""
    schema = load_avro_schema(SCHEMA_V1_PATH)
    event = generate_event()

    json_bytes = json.dumps(event).encode("utf-8")

    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, schema, event)
    avro_bytes = buf.getvalue()

    assert len(avro_bytes) < len(json_bytes), (
        f"Avro ({len(avro_bytes)} bytes) phai nho hon JSON "
        f"({len(json_bytes)} bytes) nhung khong dung nhu ky vong"
    )


def test_schema_v1_is_valid_avro_schema():
    """Schema v1 phai la 1 Avro schema hop le (parse khong loi).

    Luu y: fastavro.parse_schema() chuan hoa 'name' thanh dang full-qualified
    (namespace + name, vd. 'com.example.streaming.ClickstreamEvent') thay vi
    giu nguyen ten ngan trong file .avsc goc -- day la hanh vi DUNG cua
    fastavro, khong phai bug. Assertion ban dau (so sanh voi 'ClickstreamEvent'
    khong namespace) sai vi chua tung duoc chay qua CI de phat hien."""
    schema = load_avro_schema(SCHEMA_V1_PATH)
    assert schema is not None
    assert schema["name"] == "com.example.streaming.ClickstreamEvent"
