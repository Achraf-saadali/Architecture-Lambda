import pandas as pd

from lambda_arch.datasets import RETAIL, TAXI
from lambda_arch.serving_layer.metrics import change_rate, per_window, rolling


def test_taxi_derived_metrics_use_additive_facts():
    frame = pd.DataFrame([{
        "window_start": "2026-01-01 00:00", "pu_location_id": 1,
        "events": 2, "revenue": 20.0, "distance": 6.0,
        "tips": 4.0, "passengers": 3,
    }])
    row = per_window(frame, TAXI).iloc[0]
    assert row["average_fare"] == 10.0
    assert row["average_distance"] == 3.0
    assert row["tip_rate"] == 20.0
    assert row["passengers_per_trip"] == 1.5


def test_retail_derived_metrics_use_additive_facts():
    frame = pd.DataFrame([{
        "window_start": "2026-01-01 00:00", "country": "UK",
        "events": 4, "units": 8, "revenue": 20.0, "cancelled_events": 1,
    }])
    row = per_window(frame, RETAIL).iloc[0]
    assert row["average_line_value"] == 5.0
    assert row["average_unit_price"] == 2.5
    assert row["cancellation_rate"] == 25.0
    assert row["units_per_event"] == 2.0


def test_trend_helpers_do_not_duplicate_metric_formulas():
    frame = pd.DataFrame({
        "window_start": pd.date_range("2026-01-01", periods=3, freq="min"),
        "events": [10, 20, 30],
    })
    assert rolling(frame, "events", window=2)["rolling"].tolist() == [10.0, 15.0, 25.0]
    assert change_rate(frame)["change_rate"].tolist() == [100.0, 50.0]
