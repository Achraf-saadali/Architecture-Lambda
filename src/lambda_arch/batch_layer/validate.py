"""Checks executed by Airflow around the batch job."""
from __future__ import annotations

import logging
import time

import numpy as np
import pandas as pd

from lambda_arch.config import Settings
from lambda_arch.datasets import RETAIL

log = logging.getLogger("validate")


def _duration_seconds(value: str) -> int:
    """Parse the simple Spark durations configured by this project."""
    parts = value.strip().lower().split()
    if len(parts) != 2:
        raise ValueError(f"Unsupported window duration: {value!r}")
    amount = int(parts[0])
    unit = parts[1].rstrip("s")
    factors = {"second": 1, "minute": 60, "hour": 3600, "day": 86400}
    if amount <= 0 or unit not in factors:
        raise ValueError(f"Unsupported window duration: {value!r}")
    return amount * factors[unit]


def raw_available() -> bool:
    """Wait until the archive has existed for at least one event-time window.

    The first Avro file can arrive only seconds after startup. Running the batch
    job immediately would produce no closed windows and could replace a valid
    previous batch with an empty view. Since this producer continuously appends
    immutable Avro micro-batch files, the oldest file's age is a lightweight
    readiness proxy for the first complete window.
    """
    settings = Settings.from_env()
    raw = settings.raw_dir()
    files = list(raw.glob("*.avro")) if raw.exists() else []
    if not files:
        return False
    oldest_file_time = min(path.stat().st_mtime for path in files)
    return (time.time() - oldest_file_time) >= _duration_seconds(settings.window_duration)


def _validate_hourly_rollup(minute: pd.DataFrame, hourly: pd.DataFrame) -> list[str]:
    problems: list[str] = []
    if minute.empty:
        return problems
    if hourly.empty:
        return ["vue horaire vide alors que la vue minute contient des lignes"]

    required = {"hour_start", RETAIL.dimension, *RETAIL.measure_names}
    missing = required.difference(hourly.columns)
    if missing:
        return [f"colonnes absentes de la vue horaire : {sorted(missing)}"]

    minute_copy = minute.copy()
    minute_copy["hour_start"] = pd.to_datetime(minute_copy["window_start"]).dt.floor("h")
    expected = (
        minute_copy.groupby(["hour_start", RETAIL.dimension], as_index=False)[RETAIL.measure_names]
        .sum()
        .sort_values(["hour_start", RETAIL.dimension])
        .reset_index(drop=True)
    )
    actual = hourly.copy()
    actual["hour_start"] = pd.to_datetime(actual["hour_start"])
    actual = actual.sort_values(["hour_start", RETAIL.dimension]).reset_index(drop=True)

    keys = ["hour_start", RETAIL.dimension]
    if expected[keys].to_dict("records") != actual[keys].to_dict("records"):
        return ["les clés de la vue horaire ne correspondent pas au rollup minute"]

    for measure in RETAIL.measure_names:
        if not np.allclose(
            pd.to_numeric(expected[measure]).to_numpy(dtype=float),
            pd.to_numeric(actual[measure]).to_numpy(dtype=float),
            rtol=1e-9,
            atol=1e-8,
            equal_nan=False,
        ):
            problems.append(f"rollup horaire incohérent pour {measure}")
    return problems


def validate_batch_views() -> None:
    from lambda_arch.serving_layer import reader

    settings = Settings.from_env()
    minute = reader.read_parquet_dir(settings.batch_minute_dir())
    hourly = reader.read_parquet_dir(settings.batch_hourly_dir())
    watermark = reader.read_watermark(settings)
    problems: list[str] = []

    if watermark is None:
        problems.append("curseur cutoff absent")

    if minute.empty:
        problems.append("vue minute vide")
    else:
        required = {
            "window_start", "window_end", RETAIL.dimension, *RETAIL.measure_names
        }
        missing = required.difference(minute.columns)
        if missing:
            problems.append(f"colonnes absentes de la vue minute : {sorted(missing)}")
        else:
            if minute[RETAIL.key_columns].isna().any().any():
                problems.append("clé de fenêtre nulle")
            if minute[["window_start", "window_end"]].isna().any().any():
                problems.append("borne de fenêtre nulle")
            if minute.duplicated(RETAIL.key_columns).any():
                problems.append("doublons sur la clé fenêtre/dimension")
            if minute[RETAIL.measure_names].isna().any().any():
                problems.append("mesure agrégée nulle")

            starts = pd.to_datetime(minute["window_start"])
            ends = pd.to_datetime(minute["window_end"])
            if (ends <= starts).any():
                problems.append("fenêtre de durée nulle ou négative")

            if watermark is not None:
                cutoff = watermark["cutoff"]
                if (starts >= cutoff).any() or (ends > cutoff).any():
                    problems.append("la vue contient une fenêtre non terminée après le cutoff")
                if int(pd.to_numeric(minute["events"]).sum()) > watermark["raw_events"]:
                    problems.append("les événements agrégés dépassent le nombre d'événements bruts")

    if not minute.empty:
        problems.extend(_validate_hourly_rollup(minute, hourly))

    if problems:
        raise ValueError("Validation batch retail : " + "; ".join(problems))
    log.info("Validation batch retail : OK (%d lignes minute)", len(minute))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    validate_batch_views()
