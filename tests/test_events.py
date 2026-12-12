"""Chaîne d'ingestion : source -> événement -> Avro -> relecture."""
import random
from datetime import datetime, timezone
import pytest
pytest.importorskip("fastavro")
from lambda_arch.datasets import RETAIL
from lambda_arch.ingestion import sources
from lambda_arch.ingestion.events import build_event, decode, encode, parsed_schema, partition_key

def retail_file(path):
    path.write_text("InvoiceNo,StockCode,Description,Quantity,InvoiceDate,UnitPrice,CustomerID,Country\n"
                    "536365,85123A,WHITE HANGING HEART T-LIGHT HOLDER,6,2010-12-01 08:26:00,2.55,17850,United Kingdom\n", encoding="utf-8")
    return path

def test_retail_encoding(tmp_path):
    rows = list(sources.iter_retail_rows(retail_file(tmp_path / "retail.csv")))
    assert len(rows) == 1
    event = build_event(rows[0], datetime.now(timezone.utc))
    schema = parsed_schema(RETAIL)
    back = decode(schema, encode(schema, event))
    assert back["country"] == event["country"] and back["quantity"] == event["quantity"]
    assert partition_key(RETAIL, event) == b"United Kingdom"

def test_late_events_are_shifted_into_the_past():
    now = datetime.now(timezone.utc)
    late = [build_event({"country": "UK"}, now, late_ratio=1.0, rng=random.Random(i))["event_time"] for i in range(20)]
    assert all((now - timestamp).total_seconds() >= 90 for timestamp in late)
    assert build_event({"country": "UK"}, now, late_ratio=0.0)["event_time"] == now
