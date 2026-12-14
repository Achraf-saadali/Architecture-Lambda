"""Compute and persist batch/speed consistency for Online Retail."""
from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd

from lambda_arch.config import Settings
from lambda_arch.datasets import RETAIL
from lambda_arch.serving_layer import merge, reader


def record() -> dict:
    settings = Settings.from_env()

    # Reader APIs require the dataset definition to determine dimension and facts.
    batch = reader.read_batch_minute(settings, RETAIL)
    speed_log = reader.read_speed_log(settings, RETAIL)
    speed = merge.latest_speed(speed_log, RETAIL)

    metrics = merge.consistency_metrics(
        merge.compare(batch, speed, RETAIL),
        RETAIL,
    )
    watermark = reader.read_watermark(settings)
    row = {
        "dataset": RETAIL.name,
        "run_at": pd.Timestamp(datetime.now(timezone.utc)).tz_localize(None),
        "cutoff": watermark["cutoff"] if watermark else pd.NaT,
        **metrics,
    }

    out_dir = settings.consistency_dir()
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = row["run_at"].strftime("%Y%m%dT%H%M%S%f")
    target = out_dir / f"retail_{stamp}.parquet"
    pd.DataFrame([row]).to_parquet(
        target,
        index=False,
        use_deprecated_int96_timestamps=True,
    )
    return row


if __name__ == "__main__":
    print({
        key: (str(value) if isinstance(value, pd.Timestamp) else value)
        for key, value in record().items()
    })
