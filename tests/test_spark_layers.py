"""Logique Spark partagée : agrégation, cutoff, réconciliation et publication.

Ces tests exécutent un vrai Spark local. Le transport Kafka et le format Avro
(connecteurs externes) ne sont pas couverts ici : ils sont validés par la
stack Docker (voir README).
"""
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

pytest.importorskip("pyspark")

from lambda_arch.batch_layer import batch_job
from lambda_arch.common.aggregation import windowed_aggregate
from lambda_arch.datasets import TAXI
from lambda_arch.serving_layer import reader

BASE = datetime(2024, 3, 1, 12, 0, 20, tzinfo=timezone.utc)


def make_events(spark, n=300):
    rows = []
    for i in range(n):
        rows.append((f"e{i}", BASE + timedelta(seconds=i), 1 + i % 3, 2.0, 10.0, 1.0, 1))
    # doublon Kafka (livraison "au moins une fois") : doit être éliminé par le batch
    rows.append(rows[0])
    return spark.createDataFrame(
        rows, "event_id string, event_time timestamp, pu_location_id int, "
              "trip_distance double, total_amount double, tip_amount double, passenger_count int")


def test_windowed_aggregate_matches_pandas(spark):
    events = make_events(spark).dropDuplicates(["event_id"])
    result = windowed_aggregate(events, TAXI, "1 minute").toPandas()
    pdf = events.toPandas()
    pdf["window_start"] = pdf["event_time"].dt.floor("min")
    expected = pdf.groupby(["window_start", "pu_location_id"]).agg(
        events=("event_id", "count"), revenue=("total_amount", "sum")).reset_index()
    merged = result.merge(expected, on=["window_start", "pu_location_id"], suffixes=("", "_exp"))
    assert len(merged) == len(expected) == len(result)
    assert (merged["events"] == merged["events_exp"]).all()
    assert merged["revenue"].sub(merged["revenue_exp"]).abs().max() < 1e-9


def test_batch_process_publishes_complete_windows_only(spark, settings):
    result = batch_job.process(spark, TAXI, settings, make_events(spark))
    minute = reader.read_batch_minute(settings, TAXI)
    wm = reader.read_watermark(settings, "taxi")

    assert result["raw_events"] == 300  # doublon éliminé
    assert wm is not None and pd.Timestamp(wm["cutoff"]) == pd.Timestamp(result["cutoff"]).tz_localize(None)
    assert (pd.to_datetime(minute["window_start"]) < wm["cutoff"]).all()  # jamais la minute en cours
    assert minute["events"].sum() < 300  # la dernière minute est laissée à la speed layer
    hourly = reader.read_batch_hourly(settings, TAXI)
    assert hourly["events"].sum() == minute["events"].sum()  # le cumul horaire se réconcilie


def test_batch_process_is_idempotent(spark, settings):
    first = batch_job.process(spark, TAXI, settings, make_events(spark))
    again = batch_job.process(spark, TAXI, settings, make_events(spark))
    assert first == again
    assert not list(settings.batch_minute_dir("taxi").parent.glob("*.old"))
