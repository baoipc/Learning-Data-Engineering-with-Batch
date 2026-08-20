"""
test_api.py
============
Test cho api/main.py bang FastAPI TestClient + 1 SQLite database tam thoi
(khong dung database that -- test doc lap, chay duoc trong CI khong can Docker).

CACH CHAY:
    cd tests
    pytest -v test_api.py
"""

import os
import sqlite3
import sys
import tempfile

import pytest

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(SCRIPT_DIR, "..", "api"))


@pytest.fixture
def client_with_temp_db():
    """Tao 1 DB SQLite tam voi vai dong mau, tro PIPELINE_DB_PATH toi do,
    roi import app SAU KHI da set bien moi truong (main.py doc DB_PATH luc import)."""
    with tempfile.TemporaryDirectory() as tmp_dir:
        db_path = os.path.join(tmp_dir, "test_pipeline.db")
        conn = sqlite3.connect(db_path)
        conn.execute(
            "CREATE TABLE window_results (window_type TEXT, group_key TEXT, "
            "period_start TEXT, period_end TEXT, event_count INTEGER)"
        )
        conn.execute(
            "INSERT INTO window_results VALUES ('tumbling', NULL, '2026-01-01T00:00:00Z', "
            "'2026-01-01T00:01:00Z', 300)"
        )
        conn.execute(
            "INSERT INTO window_results VALUES ('tumbling', NULL, '2026-01-01T00:01:00Z', "
            "'2026-01-01T00:02:00Z', 1500)"
        )
        conn.commit()
        conn.close()

        os.environ["PIPELINE_DB_PATH"] = db_path

        # Import (hoac reload neu module da duoc import boi test khac trong cung session)
        import importlib
        if "main" in sys.modules:
            importlib.reload(sys.modules["main"])
        else:
            import main  # noqa: F401
        main_module = sys.modules["main"]
        main_module.DB_PATH = db_path  # dam bao dung db_path ngay ca khi module da cache truoc do

        from fastapi.testclient import TestClient
        yield TestClient(main_module.app)


def test_health_reports_db_found(client_with_temp_db):
    resp = client_with_temp_db.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["db_found"] is True


def test_get_windows_returns_rows(client_with_temp_db):
    resp = client_with_temp_db.get("/windows")
    assert resp.status_code == 200
    rows = resp.json()
    assert len(rows) == 2
    assert rows[0]["window_type"] == "tumbling"


def test_get_windows_filters_by_window_type(client_with_temp_db):
    resp = client_with_temp_db.get("/windows", params={"window_type": "sliding"})
    assert resp.status_code == 200
    assert resp.json() == []


def test_windows_summary_computes_aggregates(client_with_temp_db):
    resp = client_with_temp_db.get("/windows/summary")
    assert resp.status_code == 200
    summary = resp.json()
    assert summary[0]["count"] == 2
    assert summary[0]["max"] == 1500


def test_serialization_endpoint_404_when_table_missing(client_with_temp_db):
    resp = client_with_temp_db.get("/serialization")
    assert resp.status_code == 404
