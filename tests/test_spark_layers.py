"""Spark aggregation, cutoff, reconciliation and publication tests."""
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

pytest.importorskip("pyspark")

from lambda_arch.batch_layer import batch_job
from lambda_arch.common.aggregation import windowed_aggregate
from lambda_arch.datasets import RETAIL
from lambda_arch.serving_layer import reader

BASE = datetime(2024, 3, 1, 12, 0, 20, tzinfo=timezone.utc)


def make_events(spark, n=300):
    rows = [
        (f"e{i}", BASE + timedelta(seconds=i), "United Kingdom", 2, 10.0, 1.0)
        for i in range(n)
    ]
    rows.append(rows[0])  # duplicate event_id must not be counted twice
    return spark.createDataFrame(
        rows,
        "event_id string, event_time timestamp, country string, quantity int, "
        "unit_price double, cancelled_events double",
    )


def test_windowed_aggregate_matches_expected(spark):
    events = make_events(spark).dropDuplicates(["event_id"])
    result = windowed_aggregate(events, RETAIL, "1 minute").toPandas()
    assert int(result["events"].sum()) == 300
    assert result["revenue"].sum() == 6000.0


def test_cutoff_is_start_of_latest_open_window(spark):
    events = make_events(spark).dropDuplicates(["event_id"])
    cutoff = batch_job.compute_cutoff(events, "1 minute")
    assert cutoff == datetime(2024, 3, 1, 12, 5, tzinfo=timezone.utc)


def test_batch_process_publishes_only_closed_windows(spark, settings):
    result = batch_job.process(spark, settings, make_events(spark))
    minute = reader.read_batch_minute(settings, RETAIL)
    watermark = reader.read_watermark(settings)

    # The latest minute (12:05) is still open; only 12:00 through 12:04 are complete.
    assert result["raw_events"] == 300
    assert result["complete_events"] == 280
    assert watermark is not None
    assert int(minute["events"].sum()) == 280
    assert (pd.to_datetime(minute["window_end"]) <= watermark["cutoff"]).all()
    assert (pd.to_datetime(minute["window_start"]) < watermark["cutoff"]).all()



def test_batch_process_does_not_publish_when_no_window_is_closed(spark, settings):
    events = make_events(spark, n=1)
    with pytest.raises(ValueError, match="No complete event-time windows"):
        batch_job.process(spark, settings, events)
    assert not settings.batch_minute_dir().exists()
