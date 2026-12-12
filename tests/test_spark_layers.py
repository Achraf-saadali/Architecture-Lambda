"""Agrégation Spark, cutoff, réconciliation et publication retail."""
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
    rows = [(f"e{i}", BASE + timedelta(seconds=i), "United Kingdom", 2, 10.0, 1.0) for i in range(n)]
    rows.append(rows[0])
    return spark.createDataFrame(rows, "event_id string, event_time timestamp, country string, quantity int, unit_price double, cancelled_events double")

def test_windowed_aggregate_matches_expected(spark):
    events = make_events(spark).dropDuplicates(["event_id"])
    result = windowed_aggregate(events, RETAIL, "1 minute").toPandas()
    assert int(result["events"].sum()) == 300 and result["revenue"].sum() == 3000.0

def test_batch_process_publishes_complete_windows_only(spark, settings):
    result = batch_job.process(spark, settings, make_events(spark))
    minute = reader.read_batch_minute(settings, RETAIL)
    watermark = reader.read_watermark(settings)
    assert result["raw_events"] == 300 and watermark is not None
    assert (pd.to_datetime(minute["window_start"]) < watermark["cutoff"]).all()
