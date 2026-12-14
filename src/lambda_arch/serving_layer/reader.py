"""Pandas readers for the published Parquet views."""
from __future__ import annotations

from pathlib import Path

import pandas as pd

from lambda_arch.config import Settings
from lambda_arch.datasets import Dataset


def read_parquet_dir(path: Path) -> pd.DataFrame:
    """Read a Parquet dataset; distinguish missing data from corrupt data."""
    path = Path(path)
    if not path.exists():
        return pd.DataFrame()
    if not path.is_dir():
        raise NotADirectoryError(f"Expected a Parquet directory, got: {path}")

    parquet_files = list(path.glob("*.parquet"))
    if not parquet_files:
        # Spark writes a _SUCCESS marker even for an empty output.
        if (path / "_SUCCESS").exists():
            return pd.DataFrame()
        raise ValueError(f"Parquet directory has no data files or _SUCCESS marker: {path}")

    try:
        return pd.read_parquet(path)
    except Exception as exc:
        raise RuntimeError(f"Unable to read Parquet dataset at {path}: {exc}") from exc


def _with_measures(df: pd.DataFrame, ds: Dataset) -> pd.DataFrame:
    if df.empty:
        return df
    out = df.copy()
    for measure in ds.measure_names:
        if measure not in out:
            out[measure] = 0
    return out


def read_batch_minute(settings: Settings, ds: Dataset) -> pd.DataFrame:
    return _with_measures(read_parquet_dir(settings.batch_minute_dir()), ds)


def read_batch_hourly(settings: Settings, ds: Dataset) -> pd.DataFrame:
    return _with_measures(read_parquet_dir(settings.batch_hourly_dir()), ds)


def read_speed_log(settings: Settings, ds: Dataset) -> pd.DataFrame:
    return _with_measures(read_parquet_dir(settings.speed_minute_dir()), ds)


def read_watermark(settings: Settings) -> dict | None:
    df = read_parquet_dir(settings.watermark_dir())
    if df.empty:
        return None

    required = {"cutoff", "run_at", "raw_events", "minute_rows"}
    missing = required.difference(df.columns)
    if missing:
        raise ValueError(f"Watermark is missing required columns: {sorted(missing)}")
    if len(df) != 1:
        raise ValueError(f"Expected exactly one watermark row, found {len(df)}")

    row = df.iloc[0]
    if pd.isna(row["cutoff"]) or pd.isna(row["run_at"]):
        raise ValueError("Watermark cutoff/run_at must not be null")
    return {
        "cutoff": pd.Timestamp(row["cutoff"]),
        "run_at": pd.Timestamp(row["run_at"]),
        "raw_events": int(row["raw_events"]),
        "minute_rows": int(row["minute_rows"]),
    }


def read_consistency(settings: Settings) -> pd.DataFrame:
    df = read_parquet_dir(settings.consistency_dir())
    if df.empty:
        return df
    return df[df["dataset"] == "retail"].sort_values("run_at")
