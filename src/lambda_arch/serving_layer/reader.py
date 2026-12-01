"""Lecture des vues Parquet (utilisée par Airflow, Streamlit et les tests).

Les vues sont lues directement avec pandas/pyarrow : le tableau de bord n'a
besoin ni de Spark ni de Hive. Hive et Zeppelin interrogent les *mêmes* fichiers
via des tables externes (voir hive/hive_ddl.sql).
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from lambda_arch.config import Settings
from lambda_arch.datasets import Dataset


def read_parquet_dir(path: Path) -> pd.DataFrame:
    """DataFrame vide si le dossier n'existe pas encore ou est en cours de bascule."""
    if not path.exists():
        return pd.DataFrame()
    try:
        return pd.read_parquet(path)
    except Exception:  # dossier sans fichier Parquet, lecture concurrente d'une publication
        return pd.DataFrame()


def read_batch_minute(settings: Settings, ds: Dataset) -> pd.DataFrame:
    return read_parquet_dir(settings.batch_minute_dir(ds.name))


def read_batch_hourly(settings: Settings, ds: Dataset) -> pd.DataFrame:
    return read_parquet_dir(settings.batch_hourly_dir(ds.name))


def read_speed_log(settings: Settings, ds: Dataset) -> pd.DataFrame:
    """Journal brut des mises à jour (plusieurs versions par fenêtre)."""
    return read_parquet_dir(settings.speed_minute_dir(ds.name))


def read_watermark(settings: Settings, dataset: str) -> dict | None:
    df = read_parquet_dir(settings.watermark_dir(dataset))
    if df.empty:
        return None
    row = df.iloc[0]
    return {
        "cutoff": pd.Timestamp(row["cutoff"]),
        "run_at": pd.Timestamp(row["run_at"]),
        "raw_events": int(row["raw_events"]),
        "minute_rows": int(row["minute_rows"]),
    }


def read_consistency(settings: Settings, dataset: str) -> pd.DataFrame:
    df = read_parquet_dir(settings.consistency_dir())
    if df.empty:
        return df
    return df[df["dataset"] == dataset].sort_values("run_at")
