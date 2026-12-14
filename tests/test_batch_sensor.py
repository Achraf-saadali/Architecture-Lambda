"""Airflow readiness-sensor tests."""
import os

from lambda_arch.batch_layer import validate
from lambda_arch.config import Settings


def test_raw_available_waits_until_a_full_window_has_elapsed(tmp_path, monkeypatch):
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

    raw_dir = settings.raw_dir()
    raw_dir.mkdir(parents=True)
    avro_file = raw_dir / "part-00000.avro"
    avro_file.write_bytes(b"test")
    os.utime(avro_file, (950, 950))

    monkeypatch.setattr(validate.time, "time", lambda: 1000)
    assert validate.raw_available() is False  # only 50 seconds old

    monkeypatch.setattr(validate.time, "time", lambda: 1011)
    assert validate.raw_available() is True  # 61 seconds old
