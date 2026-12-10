"""Fusion et comparaison batch/speed (logique du serving layer)."""
import pandas as pd

from lambda_arch.datasets import TAXI
from lambda_arch.serving_layer import merge


def frame(rows):
    cols = ["window_start", "pu_location_id", "events", "revenue", "distance", "tips"]
    df = pd.DataFrame(rows, columns=cols)
    df["passengers"] = 0  # mesure ajoutée au registre ; non pertinente pour ces tests
    df["window_start"] = pd.to_datetime(df["window_start"])
    return df


T0, T1, T2 = "2024-01-01 10:00", "2024-01-01 10:01", "2024-01-01 10:02"


def test_latest_speed_keeps_newest_version_per_key():
    log = frame([(T0, 1, 5, 50, 5, 1), (T0, 1, 8, 80, 8, 2)])
    log["updated_at"] = pd.to_datetime(["2024-01-01 10:00:05", "2024-01-01 10:00:10"])
    latest = merge.latest_speed(log, TAXI)
    assert len(latest) == 1 and latest.iloc[0]["events"] == 8


def test_merge_uses_batch_before_cutoff_and_speed_after():
    batch = frame([(T0, 1, 10, 100, 10, 1)])
    speed = frame([(T0, 1, 9, 90, 9, 1), (T1, 1, 4, 40, 4, 1), (T2, 1, 2, 20, 2, 0)])
    merged = merge.merge_views(batch, speed, pd.Timestamp(T1), TAXI)
    by_source = merged.groupby("source")["events"].sum().to_dict()
    assert by_source == {"batch": 10, "speed": 6}  # la fenêtre T0 vient du batch, pas du speed


def test_merge_without_batch_returns_speed_only():
    speed = frame([(T0, 1, 3, 30, 3, 0)])
    merged = merge.merge_views(pd.DataFrame(), speed, None, TAXI)
    assert list(merged["source"]) == ["speed"]


def test_compare_flags_events_missed_by_speed_layer():
    batch = frame([(T0, 1, 10, 100, 10, 1), (T0, 2, 5, 50, 5, 0)])
    speed = frame([(T0, 1, 9, 90, 9, 1)])  # un événement tardif perdu, une zone absente
    cmp_ = merge.compare(batch, speed, TAXI)
    assert cmp_["events_diff"].sum() == 6
    metrics = merge.consistency_metrics(cmp_, TAXI)
    assert metrics["windows_compared"] == 1
    assert metrics["windows_with_diff"] == 1
    assert metrics["events_missing"] == 6
    assert metrics["missing_pct"] == 40.0


def test_compare_is_empty_without_batch():
    assert merge.compare(pd.DataFrame(), frame([(T0, 1, 1, 1, 1, 1)]), TAXI).empty
