"""
test_sink_loader.py
=====================
Unit test cho sink/load_results_to_db.py -- kiem tra logic nap CSV vao
SQLite dung, kha ca khi thieu file (khong duoc crash, chi bao 0 dong).

CACH CHAY:
    cd tests
    pytest -v test_sink_loader.py
"""

import csv
import os
import sqlite3
import sys
import tempfile

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(SCRIPT_DIR, "..", "sink"))

from load_results_to_db import load_all  # noqa: E402


def _make_fake_project(tmp_dir: str):
    """Tao 1 cay thu muc gia lap streaming-project/ voi vai file CSV mau."""
    win_dir = os.path.join(tmp_dir, "spark_jobs", "output")
    os.makedirs(win_dir, exist_ok=True)
    with open(os.path.join(win_dir, "tumbling_results.csv"), "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["recorded_at", "batch_id", "window_type", "group_key", "period_start", "period_end", "event_count"])
        writer.writerow(["2026-01-01T00:00:00Z", 0, "tumbling", "", "2026-01-01T00:00:00Z", "2026-01-01T00:01:00Z", 100])
        writer.writerow(["2026-01-01T00:01:00Z", 1, "tumbling", "", "2026-01-01T00:01:00Z", "2026-01-01T00:02:00Z", 110])
    return tmp_dir


def test_load_all_reads_existing_csv_into_sqlite():
    with tempfile.TemporaryDirectory() as tmp_dir:
        _make_fake_project(tmp_dir)
        db_path = os.path.join(tmp_dir, "test.db")

        summary = load_all(tmp_dir, db_path)

        assert summary["window_results"] == 2
        conn = sqlite3.connect(db_path)
        rows = conn.execute("SELECT event_count FROM window_results ORDER BY event_count").fetchall()
        conn.close()
        assert rows == [(100,), (110,)]


def test_load_all_handles_missing_sources_without_crashing():
    with tempfile.TemporaryDirectory() as tmp_dir:
        # Thu muc rong hoan toan -- khong co CSV nao
        db_path = os.path.join(tmp_dir, "test.db")

        summary = load_all(tmp_dir, db_path)

        # Tat ca nguon khong bat buoc -> tra ve 0 dong, khong raise loi
        assert all(count == 0 for count in summary.values())
