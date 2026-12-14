"""Serving consistency task regression tests."""
import pandas as pd

from lambda_arch.config import Settings
from lambda_arch.datasets import RETAIL
from lambda_arch.serving_layer import consistency, merge, reader


def test_consistency_record_passes_dataset_to_reader_functions(tmp_path, monkeypatch):
    settings = Settings(
        kafka_bootstrap="localhost:29092",
        data_dir=tmp_path,
        spark_master="local[2]",
        window_duration="1 minute",
        watermark="1 minute",
        speed_trigger="3 seconds",
        archive_trigger="3 seconds",
        starting_offsets="earliest",
    )
    monkeypatch.setattr(Settings, "from_env", classmethod(lambda cls: settings))

    empty = pd.DataFrame()
    observed = []

    def read_batch(actual_settings, ds):
        observed.append(("batch", ds))
        return empty

    def read_speed(actual_settings, ds):
        observed.append(("speed", ds))
        return empty

    monkeypatch.setattr(reader, "read_batch_minute", read_batch)
    monkeypatch.setattr(reader, "read_speed_log", read_speed)
    monkeypatch.setattr(reader, "read_watermark", lambda actual_settings: None)
    monkeypatch.setattr(merge, "latest_speed", lambda frame, ds: frame)
    monkeypatch.setattr(merge, "compare", lambda batch, speed, ds: empty)
    monkeypatch.setattr(
        merge,
        "consistency_metrics",
        lambda comparison, ds: {
            "windows_compared": 0,
            "windows_with_diff": 0,
            "events_batch": 0,
            "events_speed": 0,
            "events_missing": 0,
            "missing_pct": 0.0,
            "revenue_batch": 0.0,
            "revenue_speed": 0.0,
        },
    )
    monkeypatch.setattr(
        pd.DataFrame,
        "to_parquet",
        lambda self, path, **kwargs: None,
    )

    result = consistency.record()

    assert observed == [("batch", RETAIL), ("speed", RETAIL)]
    assert result["dataset"] == "retail"
    assert result["windows_compared"] == 0
