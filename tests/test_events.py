"""Chaîne d'ingestion : source -> événement -> Avro -> relecture identique."""
import random
from datetime import datetime, timezone

import pytest

pytest.importorskip("fastavro")

from lambda_arch.datasets import RETAIL, TAXI
from lambda_arch.ingestion import sources
from lambda_arch.ingestion.events import build_event, decode, encode, parsed_schema, partition_key


def test_taxi_roundtrip(tmp_path):
    path = sources.generate_synthetic_taxi(tmp_path / "taxi.parquet", 200)
    rows = list(sources.iter_taxi_rows(path))
    assert rows, "le jeu synthétique doit produire des lignes valides"
    event = build_event(rows[0], datetime.now(timezone.utc))
    schema = parsed_schema(TAXI)
    back = decode(schema, encode(schema, event))
    assert back["event_id"] == event["event_id"]
    assert back["pu_location_id"] == event["pu_location_id"]
    assert partition_key(TAXI, event) == str(event["pu_location_id"]).encode()


def test_retail_roundtrip(tmp_path):
    path = sources.generate_synthetic_retail(tmp_path / "retail.csv", 200)
    rows = list(sources.iter_retail_rows(path))
    assert len(rows) == 200
    event = build_event(rows[0], datetime.now(timezone.utc))
    schema = parsed_schema(RETAIL)
    back = decode(schema, encode(schema, event))
    assert back["country"] == event["country"]
    assert back["quantity"] == event["quantity"]


def test_late_events_are_shifted_into_the_past():
    now = datetime.now(timezone.utc)
    rng = random.Random(0)
    row = {"pu_location_id": 1}
    late = [build_event(row, now, late_ratio=1.0, rng=rng)["event_time"] for _ in range(20)]
    assert all((now - t).total_seconds() >= 90 for t in late)
    on_time = build_event(row, now, late_ratio=0.0)["event_time"]
    assert on_time == now
