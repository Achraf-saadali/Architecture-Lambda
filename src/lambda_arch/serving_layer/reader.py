"""Lecture pandas des vues Parquet retail."""
from __future__ import annotations
import pandas as pd
from lambda_arch.config import Settings
from lambda_arch.datasets import Dataset

def read_parquet_dir(path) -> pd.DataFrame:
    if not path.exists(): return pd.DataFrame()
    try: return pd.read_parquet(path)
    except Exception: return pd.DataFrame()

def _with_measures(df: pd.DataFrame, ds: Dataset) -> pd.DataFrame:
    if df.empty: return df
    out = df.copy()
    for measure in ds.measure_names:
        if measure not in out: out[measure] = 0
    return out

def read_batch_minute(settings: Settings, ds: Dataset) -> pd.DataFrame:
    return _with_measures(read_parquet_dir(settings.batch_minute_dir()), ds)

def read_batch_hourly(settings: Settings, ds: Dataset) -> pd.DataFrame:
    return _with_measures(read_parquet_dir(settings.batch_hourly_dir()), ds)

def read_speed_log(settings: Settings, ds: Dataset) -> pd.DataFrame:
    return _with_measures(read_parquet_dir(settings.speed_minute_dir()), ds)

def read_watermark(settings: Settings) -> dict | None:
    df = read_parquet_dir(settings.watermark_dir())
    if df.empty: return None
    row = df.iloc[0]
    return {"cutoff": pd.Timestamp(row["cutoff"]), "run_at": pd.Timestamp(row["run_at"]), "raw_events": int(row["raw_events"]), "minute_rows": int(row["minute_rows"])}

def read_consistency(settings: Settings) -> pd.DataFrame:
    df = read_parquet_dir(settings.consistency_dir())
    if df.empty: return df
    return df[df["dataset"] == "retail"].sort_values("run_at")
