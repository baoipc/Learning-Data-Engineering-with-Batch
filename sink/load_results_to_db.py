"""
load_results_to_db.py
======================
Sink layer: gom toan bo CSV output cua pipeline (producer throughput,
Spark window results, serialization benchmark, ML anomaly flags) va nap
vao 1 SQLite database co the query bang SQL that.

TAI SAO CAN FILE NAY:
Truoc gio moi ket qua chi la CSV nam rai rac trong producer/output/,
spark_jobs/output/, serialization/output/. Muon so sanh/tong hop phai
mo tung file bang tay. File nay dong vai tro "load" trong ELT: bien log
thanh 1 warehouse local co the JOIN, GROUP BY, hoi bang SQL -- va la
nguon du lieu chung cho api/main.py (Buoc 10) va scripts/generate_report.py
(Buoc 12).

CACH CHAY:
    cd sink
    python -m venv venv && source venv/bin/activate
    pip install -r requirements.txt
    python load_results_to_db.py

    # Chi định project root khac (mac dinh: thu muc cha cua sink/):
    python load_results_to_db.py --project-root /path/to/streaming-project

    # Query thu:
    sqlite3 pipeline_results.db "SELECT window_type, AVG(event_count) FROM window_results GROUP BY window_type;"
"""

import argparse
import glob
import os
import sqlite3

import pandas as pd

DEFAULT_DB_NAME = "pipeline_results.db"

# Moi entry: (ten bang, glob pattern tim CSV tinh tu project_root, co bat buoc ton tai khong)
SOURCES = [
    ("producer_throughput", "producer/output/producer_*.csv", False),
    ("window_results", "spark_jobs/output/*_results.csv", False),
    ("serialization_benchmark", "serialization/output/serialization_benchmark.csv", False),
    ("anomalies", "ml/output/anomalies.csv", False),
]


def _read_csvs(pattern: str) -> pd.DataFrame:
    """Doc va gop tat ca file CSV khop pattern thanh 1 DataFrame.
    Neu khong file nao ton tai, tra ve DataFrame rong (khong loi)."""
    paths = sorted(glob.glob(pattern))
    frames = []
    for p in paths:
        try:
            df = pd.read_csv(p)
            df["_source_file"] = os.path.basename(p)
            frames.append(df)
        except pd.errors.EmptyDataError:
            continue
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def load_all(project_root: str, db_path: str) -> dict:
    """Nap toan bo CSV tim duoc vao SQLite. Tra ve dict {ten_bang: so_dong_da_nap}
    de report lai cho nguoi dung / de unit test kiem tra."""
    conn = sqlite3.connect(db_path)
    summary = {}
    try:
        for table_name, rel_pattern, required in SOURCES:
            pattern = os.path.join(project_root, rel_pattern)
            df = _read_csvs(pattern)
            if df.empty:
                if required:
                    raise FileNotFoundError(f"Khong tim thay du lieu bat buoc cho '{table_name}' ({pattern})")
                summary[table_name] = 0
                continue
            df.to_sql(table_name, conn, if_exists="replace", index=False)
            summary[table_name] = len(df)
        conn.commit()
    finally:
        conn.close()
    return summary


def main():
    parser = argparse.ArgumentParser(description="Nap CSV output cua pipeline vao SQLite")
    parser.add_argument(
        "--project-root",
        default=os.path.abspath(os.path.join(os.path.dirname(__file__), "..")),
        help="Thu muc goc streaming-project/ (mac dinh: thu muc cha cua sink/)",
    )
    parser.add_argument(
        "--db-path",
        default=os.path.join(os.path.dirname(__file__), DEFAULT_DB_NAME),
        help="Duong dan file SQLite dau ra",
    )
    args = parser.parse_args()

    summary = load_all(args.project_root, args.db_path)

    print(f">> Da nap vao {os.path.abspath(args.db_path)}:")
    for table_name, row_count in summary.items():
        status = f"{row_count} dong" if row_count > 0 else "KHONG CO DU LIEU (chua chay buoc tao ra CSV nay)"
        print(f"   - {table_name}: {status}")


if __name__ == "__main__":
    main()
