"""
generate_report.py
====================
Gom toan bo ket qua dinh luong cua pipeline (throughput producer, so sanh
window type, JSON vs Avro, anomaly detection) tu SQLite warehouse
(sink/pipeline_results.db) thanh 1 file REPORT.md duy nhat.

TAI SAO CAN FILE NAY:
Phan "Demo bat buoc" cua de bai doi hoi nhieu bang so lieu rieng le
(cleaning before/after, full vs incremental, star vs OBT, partition vs
cluster...). Voi project streaming nay cung vay: so lieu nam rai rac o
producer/output, spark_jobs/output, serialization/output, ml/output.
Script nay tao 1 bao cao tong hop DUY NHAT de dua thang vao CV/portfolio
hoac trinh bay khi phong van, khong phai mo tung CSV.

CACH CHAY:
    # Buoc 1 - dam bao da co du lieu trong DB:
    python sink/load_results_to_db.py

    # Buoc 2 - sinh report:
    python scripts/generate_report.py
    # Ket qua: REPORT.md o thu muc goc project
"""

import argparse
import os
import sqlite3
from datetime import datetime, timezone

import pandas as pd


def _table_exists(conn: sqlite3.Connection, table_name: str) -> bool:
    row = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name=?", (table_name,)
    ).fetchone()
    return row is not None


def _df_to_markdown_table(df: pd.DataFrame) -> str:
    """Chuyen DataFrame thanh bang markdown, khong can cai them thu vien
    'tabulate' (tu render tay de giam dependency)."""
    if df.empty:
        return "_(chưa có dữ liệu)_\n"
    headers = list(df.columns)
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|"]
    for _, row in df.iterrows():
        lines.append("| " + " | ".join(str(v) for v in row.tolist()) + " |")
    return "\n".join(lines) + "\n"


def generate_report(db_path: str) -> str:
    """Tra ve noi dung REPORT.md dang string. Tach rieng khoi main() de
    de unit test (khong can ghi file that)."""
    conn = sqlite3.connect(db_path)
    sections = []

    sections.append(f"# Báo cáo tổng hợp Streaming Pipeline\n\n_Sinh tự động lúc {datetime.now(timezone.utc).isoformat()}_\n")

    # --- Window comparison ---
    sections.append("## 1. So sánh window type (tumbling / sliding / session)\n")
    if _table_exists(conn, "window_results"):
        df = pd.read_sql_query(
            "SELECT window_type, COUNT(*) as so_window, "
            "ROUND(AVG(event_count),1) as event_count_tb, "
            "MIN(event_count) as min, MAX(event_count) as max "
            "FROM window_results GROUP BY window_type", conn,
        )
        sections.append(_df_to_markdown_table(df))
    else:
        sections.append("_(chưa chạy Spark job — xem README Bước 4)_\n")

    # --- Serialization ---
    sections.append("\n## 2. JSON vs Avro\n")
    if _table_exists(conn, "serialization_benchmark"):
        df = pd.read_sql_query(
            "SELECT recorded_at, sample_size, "
            "json_avg_size_bytes, avro_avg_size_bytes, size_reduction_pct, "
            "json_avg_serialize_us, avro_avg_serialize_us, "
            "json_avg_deserialize_us, avro_avg_deserialize_us "
            "FROM serialization_benchmark ORDER BY recorded_at DESC", conn,
        )
        sections.append(_df_to_markdown_table(df))
        if not df.empty:
            latest = df.iloc[0]
            sections.append(
                f"\n→ Avro nhỏ hơn JSON khoảng **{latest['size_reduction_pct']:.1f}%** "
                f"trên tập mẫu {int(latest['sample_size'])} bản ghi (lần đo gần nhất).\n"
            )
    else:
        sections.append("_(chưa chạy benchmark — xem README Bước 6)_\n")

    # --- Anomalies ---
    sections.append("\n## 3. Anomaly detection (ML)\n")
    if _table_exists(conn, "anomalies"):
        df = pd.read_sql_query(
            "SELECT period_start, period_end, event_count, flagged_by "
            "FROM anomalies WHERE flagged_by != ''", conn,
        )
        total = pd.read_sql_query("SELECT COUNT(*) as c FROM anomalies", conn)["c"].iloc[0]
        sections.append(f"Tổng {total} window, phát hiện {len(df)} anomaly:\n\n")
        sections.append(_df_to_markdown_table(df))
    else:
        sections.append("_(chưa chạy ml/anomaly_detector.py — xem README Bước 11)_\n")

    # --- Producer throughput ---
    sections.append("\n## 4. Throughput producer\n")
    if _table_exists(conn, "producer_throughput"):
        df = pd.read_sql_query(
            "SELECT mode, ROUND(AVG(throughput_msg_per_s),1) as throughput_tb_msg_s, COUNT(*) as so_lan_do "
            "FROM producer_throughput GROUP BY mode", conn,
        )
        sections.append(_df_to_markdown_table(df))
    else:
        sections.append("_(chưa chạy producer — xem README Bước 2-3)_\n")

    conn.close()
    return "\n".join(sections)


def main():
    parser = argparse.ArgumentParser(description="Sinh REPORT.md tong hop tu SQLite warehouse")
    parser.add_argument(
        "--db-path",
        default=os.path.join(os.path.dirname(__file__), "..", "sink", "pipeline_results.db"),
    )
    parser.add_argument(
        "--output",
        default=os.path.join(os.path.dirname(__file__), "..", "REPORT.md"),
    )
    args = parser.parse_args()

    if not os.path.exists(args.db_path):
        print(f"!! Chua co database tai {args.db_path}. Chay 'python sink/load_results_to_db.py' truoc.")
        return

    content = generate_report(args.db_path)
    with open(args.output, "w", encoding="utf-8") as f:
        f.write(content)
    print(f">> Da sinh bao cao: {os.path.abspath(args.output)}")


if __name__ == "__main__":
    main()
