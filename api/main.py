"""
main.py (api/)
===============
Backend REST API doc du lieu tu SQLite warehouse (sink/pipeline_results.db,
xem sink/load_results_to_db.py) va expose ra ngoai qua HTTP.

Day la phan "Backend Engineer" cua project: bien ket qua pipeline (dang nam
o CSV/SQLite noi bo) thanh 1 service co the goi tu ben ngoai (dashboard
frontend, service khac, hoac chinh Looker/Grafana qua JSON datasource).

CACH CHAY:
    cd api
    python -m venv venv && source venv/bin/activate
    pip install -r requirements.txt

    # Buoc 1: nap du lieu vao DB (neu chua lam)
    python ../sink/load_results_to_db.py

    # Buoc 2: chay API
    uvicorn main:app --reload --port 8000

    # Xem Swagger UI tu sinh: http://localhost:8000/docs

BIEN MOI TRUONG:
    PIPELINE_DB_PATH   duong dan file SQLite (mac dinh: ../sink/pipeline_results.db)
"""

import os
import sqlite3
from contextlib import contextmanager
from typing import List, Optional

import pandas as pd
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

DB_PATH = os.environ.get(
    "PIPELINE_DB_PATH",
    os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "sink", "pipeline_results.db")),
)

app = FastAPI(
    title="Streaming Pipeline Results API",
    description="Query ket qua tong hop tu Kafka+Spark streaming pipeline (window aggregation, "
                 "serialization benchmark, anomaly detection).",
    version="1.0.0",
)


@contextmanager
def get_connection():
    if not os.path.exists(DB_PATH):
        raise HTTPException(
            status_code=503,
            detail=f"Chua co database tai {DB_PATH}. Chay 'python sink/load_results_to_db.py' truoc.",
        )
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()


def _table_exists(conn: sqlite3.Connection, table_name: str) -> bool:
    row = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name=?", (table_name,)
    ).fetchone()
    return row is not None


# ---------------------------------------------------------------- schemas --

class WindowResult(BaseModel):
    window_type: str
    group_key: Optional[str] = None
    period_start: str
    period_end: str
    event_count: int


class SerializationBenchmark(BaseModel):
    format: str
    sample_size: int
    avg_size_bytes: float
    avg_serialize_us: float
    avg_deserialize_us: float


class AnomalyRecord(BaseModel):
    period_start: str
    period_end: str
    event_count: int
    flagged_by: str


class HealthResponse(BaseModel):
    status: str
    db_path: str
    db_found: bool


# ----------------------------------------------------------------- routes --

@app.get("/health", response_model=HealthResponse)
def health():
    """Kiem tra API + database co san sang khong (dung cho readiness probe)."""
    return HealthResponse(status="ok", db_path=DB_PATH, db_found=os.path.exists(DB_PATH))


@app.get("/windows", response_model=List[WindowResult])
def get_windows(
    window_type: Optional[str] = Query(None, description="Loc theo tumbling/sliding/session"),
    limit: int = Query(100, ge=1, le=1000),
):
    """Tra ve ket qua window aggregation tu Spark job. Loc duoc theo window_type,
    gioi han so dong tra ve qua 'limit' (tranh keo qua nhieu du lieu 1 lan)."""
    with get_connection() as conn:
        if not _table_exists(conn, "window_results"):
            raise HTTPException(status_code=404, detail="Chua co du lieu window_results. Chay Spark job + sink truoc.")
        query = "SELECT window_type, group_key, period_start, period_end, event_count FROM window_results"
        params: list = []
        if window_type:
            query += " WHERE window_type = ?"
            params.append(window_type)
        query += " ORDER BY period_start LIMIT ?"
        params.append(limit)
        df = pd.read_sql_query(query, conn, params=params)
    return df.to_dict(orient="records")


@app.get("/windows/summary")
def get_windows_summary():
    """Thong ke nhanh: trung binh/min/max event_count theo tung window_type -
    dung de dua nhanh 1 bang so lieu vao bao cao, khong can mo CSV thu cong."""
    with get_connection() as conn:
        if not _table_exists(conn, "window_results"):
            raise HTTPException(status_code=404, detail="Chua co du lieu window_results.")
        df = pd.read_sql_query("SELECT window_type, event_count FROM window_results", conn)
    if df.empty:
        return []
    summary = (
        df.groupby("window_type")["event_count"]
        .agg(count="count", avg="mean", min="min", max="max")
        .reset_index()
    )
    return summary.round(2).to_dict(orient="records")


@app.get("/serialization", response_model=List[SerializationBenchmark])
def get_serialization_benchmark():
    """Tra ve ket qua so sanh JSON vs Avro (Buoc 6)."""
    with get_connection() as conn:
        if not _table_exists(conn, "serialization_benchmark"):
            raise HTTPException(status_code=404, detail="Chua co du lieu serialization_benchmark.")
        df = pd.read_sql_query(
            "SELECT format, sample_size, avg_size_bytes, avg_serialize_us, avg_deserialize_us "
            "FROM serialization_benchmark", conn,
        )
    return df.to_dict(orient="records")


@app.get("/anomalies", response_model=List[AnomalyRecord])
def get_anomalies(only_flagged: bool = Query(True, description="Chi tra ve dong co flagged_by khac rong")):
    """Tra ve ket qua tu ml/anomaly_detector.py (Buoc 11)."""
    with get_connection() as conn:
        if not _table_exists(conn, "anomalies"):
            raise HTTPException(status_code=404, detail="Chua co du lieu anomalies. Chay ml/anomaly_detector.py truoc.")
        query = "SELECT period_start, period_end, event_count, flagged_by FROM anomalies"
        if only_flagged:
            query += " WHERE flagged_by != ''"
        df = pd.read_sql_query(query, conn)
    return df.to_dict(orient="records")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
