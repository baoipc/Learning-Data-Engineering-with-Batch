"""
anomaly_detector.py
====================
Phat hien bat thuong (anomaly) tren chuoi thoi gian event_count sinh ra
tu Spark window job (Buoc 4). Day la phan "AI Engineer" cua project:
lay dau ra cua pipeline streaming lam input cho 1 model/phuong phap ML,
thay vi chi dung/ghi log.

VI SAO CHON 2 PHUONG PHAP SONG SONG (khong chi 1):
- Z-score (thong ke, khong can train): de giai thich, chay duoc ngay tren
  it du lieu, phu hop lam baseline / canh bao nhanh trong production that.
- IsolationForest (khong giam sat, tu sklearn): khong gia dinh phan phoi
  chuan nhu z-score, phu hop khi traffic co nhieu mau hinh phuc tap hon
  (vd. nhieu mua cao diem trong ngay). Chay ca 2 de so sanh - dung dinh
  huong nghien cuu IDS/anomaly detection: khong bao gio chi tin 1 model.

CACH CHAY:
    cd ml
    python -m venv venv && source venv/bin/activate
    pip install -r requirements.txt
    python anomaly_detector.py --input ../spark_jobs/output/tumbling_results.csv

Ket qua in ra console va ghi vao ml/output/anomalies.csv (cot 'method' phan
biet anomaly do z-score hay IsolationForest phat hien, co the trung nhau).
"""

import argparse
import os

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest


def compute_zscore_anomalies(df: pd.DataFrame, column: str = "event_count", threshold: float = 3.0) -> pd.Series:
    """Danh dau anomaly bang z-score: |x - mean| / std > threshold.
    Tra ve Series bool cung index voi df. An toan khi std = 0 (khong co
    bien thien -> khong co anomaly, tranh chia cho 0)."""
    values = df[column].astype(float)
    std = values.std()
    if std == 0 or pd.isna(std):
        return pd.Series(False, index=df.index)
    z = (values - values.mean()) / std
    return z.abs() > threshold


def compute_isolation_forest_anomalies(df: pd.DataFrame, column: str = "event_count",
                                        contamination: float = 0.05, random_state: int = 42) -> pd.Series:
    """Danh dau anomaly bang IsolationForest (khong giam sat).
    contamination: ty le du lieu ky vong la bat thuong (mac dinh 5%)."""
    if len(df) < 10:
        # IsolationForest can du du lieu de co y nghia thong ke; du it thi bo qua
        return pd.Series(False, index=df.index)
    X = df[[column]].astype(float).values
    model = IsolationForest(contamination=contamination, random_state=random_state)
    preds = model.fit_predict(X)  # -1 = anomaly, 1 = binh thuong
    return pd.Series(preds == -1, index=df.index)


def detect(df: pd.DataFrame, column: str = "event_count",
           zscore_threshold: float = 3.0, contamination: float = 0.05) -> pd.DataFrame:
    """Chay ca 2 phuong phap, tra ve DataFrame goc + 2 cot bool +
    1 cot 'flagged_by' liet ke phuong phap nao bat duoc dong do."""
    result = df.copy()
    result["is_anomaly_zscore"] = compute_zscore_anomalies(df, column, zscore_threshold)
    result["is_anomaly_isoforest"] = compute_isolation_forest_anomalies(df, column, contamination)

    def _flagged_by(row):
        methods = []
        if row["is_anomaly_zscore"]:
            methods.append("zscore")
        if row["is_anomaly_isoforest"]:
            methods.append("isoforest")
        return ",".join(methods)

    result["flagged_by"] = result.apply(_flagged_by, axis=1)
    return result


def main():
    parser = argparse.ArgumentParser(description="Phat hien anomaly tren Spark window output")
    parser.add_argument("--input", required=True, help="CSV dau vao (vd. spark_jobs/output/tumbling_results.csv)")
    parser.add_argument("--column", default="event_count")
    parser.add_argument("--zscore-threshold", type=float, default=3.0)
    parser.add_argument("--contamination", type=float, default=0.05)
    parser.add_argument("--output-csv", default=None,
                         help="Mac dinh: ml/output/anomalies.csv")
    args = parser.parse_args()

    df = pd.read_csv(args.input)
    if df.empty:
        print(f"!! File dau vao rong: {args.input}")
        return

    result = detect(df, args.column, args.zscore_threshold, args.contamination)
    anomalies = result[result["flagged_by"] != ""]

    output_csv = args.output_csv or os.path.join(os.path.dirname(__file__), "output", "anomalies.csv")
    os.makedirs(os.path.dirname(output_csv) or ".", exist_ok=True)
    result.to_csv(output_csv, index=False)

    print(f">> Tong {len(df)} dong, phat hien {len(anomalies)} anomaly.")
    if not anomalies.empty:
        cols_to_show = [c for c in ["period_start", "period_end", args.column, "flagged_by"] if c in anomalies.columns]
        print(anomalies[cols_to_show].to_string(index=False))
    print(f">> Ket qua day du da ghi vao: {os.path.abspath(output_csv)}")


if __name__ == "__main__":
    main()
