"""
test_anomaly_detector.py
==========================
Unit test cho ml/anomaly_detector.py bang du lieu tong hop (synthetic) co
chen san 1 diem bat thuong ro rang -- kiem tra ca 2 phuong phap (z-score,
IsolationForest) deu bat duoc no.

CACH CHAY:
    cd tests
    pytest -v test_anomaly_detector.py
"""

import os
import sys

import pandas as pd

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(SCRIPT_DIR, "..", "ml"))

from anomaly_detector import (  # noqa: E402
    compute_zscore_anomalies,
    compute_isolation_forest_anomalies,
    detect,
)


def _make_series_with_spike(n=40, baseline=300, spike_index=20, spike_value=1500):
    values = [baseline + (i % 5) for i in range(n)]  # bien thien nho, khong random de test on dinh
    values[spike_index] = spike_value
    return pd.DataFrame({"event_count": values})


def test_zscore_flags_injected_spike():
    df = _make_series_with_spike()
    flags = compute_zscore_anomalies(df, threshold=3.0)
    assert flags.iloc[20] is True or bool(flags.iloc[20]) is True
    # Cac diem baseline khong bi flag nham
    assert not flags.iloc[0]
    assert not flags.iloc[39]


def test_zscore_handles_zero_variance_without_crashing():
    df = pd.DataFrame({"event_count": [100, 100, 100, 100]})
    flags = compute_zscore_anomalies(df)
    assert not flags.any()


def test_isolation_forest_flags_injected_spike():
    df = _make_series_with_spike()
    flags = compute_isolation_forest_anomalies(df, contamination=0.05)
    assert bool(flags.iloc[20]) is True


def test_isolation_forest_skips_tiny_datasets():
    df = pd.DataFrame({"event_count": [100, 105, 110]})
    flags = compute_isolation_forest_anomalies(df)
    assert not flags.any()


def test_detect_combines_both_methods_in_flagged_by_column():
    df = _make_series_with_spike()
    result = detect(df)
    spike_row = result.iloc[20]
    assert "zscore" in spike_row["flagged_by"]
    assert "isoforest" in spike_row["flagged_by"]
