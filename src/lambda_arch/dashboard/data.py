"""Accès aux données du tableau de bord (lecture Parquet + petit cache)."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from lambda_arch.config import Settings
from lambda_arch.datasets import Dataset
from lambda_arch.serving_layer import merge, reader
from lambda_arch.serving_layer.metrics import per_window as metric_per_window


def settings() -> Settings:
    return Settings.from_env()


def utc_now() -> pd.Timestamp:
    return pd.Timestamp.now(tz="UTC").tz_localize(None)


@st.cache_data(ttl=2, show_spinner=False)
def load(dataset_name: str, data_dir: str) -> dict:
    """Charge toutes les vues d'un jeu de données. Le cache de 2 s évite de relire
    les fichiers à chaque interaction tout en restant "temps réel" pour l'œil."""
    from lambda_arch.datasets import DATASETS

    s, ds = settings(), DATASETS[dataset_name]
    batch = reader.read_batch_minute(s, ds)
    speed_log = reader.read_speed_log(s, ds)
    speed = merge.latest_speed(speed_log, ds)
    wm = reader.read_watermark(s, dataset_name)
    cutoff = wm["cutoff"] if wm else None
    comparison = merge.compare(batch, speed, ds)
    return {
        "batch": batch,
        "hourly": reader.read_batch_hourly(s, ds),
        "speed": speed,
        "speed_log_rows": len(speed_log),
        "watermark": wm,
        "merged": merge.merge_views(batch, speed, cutoff, ds),
        "comparison": comparison,
        "metrics": merge.consistency_metrics(comparison, ds),
        "history": reader.read_consistency(s, dataset_name),
    }


def per_window(df: pd.DataFrame, ds: Dataset) -> pd.DataFrame:
    """Somme les dimensions par fenêtre et calcule une fois les indicateurs dérivés."""
    return metric_per_window(df, ds)


def age_text(seconds: float) -> str:
    seconds = max(0, int(seconds))
    if seconds < 60:
        return f"{seconds} s"
    if seconds < 3600:
        return f"{seconds // 60} min {seconds % 60:02d} s"
    return f"{seconds // 3600} h {(seconds % 3600) // 60:02d} min"
