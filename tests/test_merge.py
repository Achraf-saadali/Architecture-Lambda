"""Fusion et comparaison batch/speed."""
import pandas as pd
from lambda_arch.datasets import RETAIL
from lambda_arch.serving_layer import merge

def frame(rows):
    df = pd.DataFrame(rows, columns=["window_start", "country", "events", "units", "revenue", "cancelled_events"])
    df["window_start"] = pd.to_datetime(df["window_start"])
    return df
T0, T1, T2 = "2024-01-01 10:00", "2024-01-01 10:01", "2024-01-01 10:02"

def test_latest_speed_keeps_newest_version_per_key():
    log = frame([(T0, "UK", 5, 5, 50, 0), (T0, "UK", 8, 8, 80, 0)])
    log["updated_at"] = pd.to_datetime(["2024-01-01 10:00:05", "2024-01-01 10:00:10"])
    latest = merge.latest_speed(log, RETAIL)
    assert len(latest) == 1 and latest.iloc[0]["events"] == 8

def test_merge_uses_batch_before_cutoff_and_speed_after():
    batch = frame([(T0, "UK", 10, 10, 100, 0)])
    speed = frame([(T0, "UK", 9, 9, 90, 0), (T1, "UK", 4, 4, 40, 0), (T2, "UK", 2, 2, 20, 0)])
    merged = merge.merge_views(batch, speed, pd.Timestamp(T1), RETAIL)
    assert merged.groupby("source")["events"].sum().to_dict() == {"batch": 10, "speed": 6}

def test_compare_flags_events_missed_by_speed_layer():
    batch = frame([(T0, "UK", 10, 10, 100, 0), (T0, "DE", 5, 5, 50, 0)])
    speed = frame([(T0, "UK", 9, 9, 90, 0)])
    comparison = merge.compare(batch, speed, RETAIL)
    metrics = merge.consistency_metrics(comparison, RETAIL)
    assert comparison["events_diff"].sum() == 6 and metrics["events_missing"] == 6
