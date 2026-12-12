"""Accès aux données du tableau de bord."""
from __future__ import annotations
import pandas as pd
import streamlit as st
from lambda_arch.config import Settings
from lambda_arch.datasets import RETAIL, Dataset
from lambda_arch.serving_layer import merge, reader
from lambda_arch.serving_layer.metrics import per_window as metric_per_window

def settings() -> Settings: return Settings.from_env()
def utc_now() -> pd.Timestamp: return pd.Timestamp.now(tz="UTC").tz_localize(None)
@st.cache_data(ttl=2, show_spinner=False)
def load(_dataset_name: str = "retail", data_dir: str = "") -> dict:
    s = settings(); batch = reader.read_batch_minute(s, RETAIL); speed_log = reader.read_speed_log(s, RETAIL); speed = merge.latest_speed(speed_log, RETAIL); wm = reader.read_watermark(s); cutoff = wm["cutoff"] if wm else None; comparison = merge.compare(batch, speed, RETAIL)
    return {"batch": batch, "hourly": reader.read_batch_hourly(s, RETAIL), "speed": speed, "speed_log_rows": len(speed_log), "watermark": wm, "merged": merge.merge_views(batch, speed, cutoff, RETAIL), "comparison": comparison, "metrics": merge.consistency_metrics(comparison, RETAIL), "history": reader.read_consistency(s)}
def per_window(df: pd.DataFrame, ds: Dataset) -> pd.DataFrame: return metric_per_window(df, ds)
def age_text(seconds: float) -> str:
    seconds = max(0, int(seconds))
    if seconds < 60: return f"{seconds} s"
    if seconds < 3600: return f"{seconds // 60} min {seconds % 60:02d} s"
    return f"{seconds // 3600} h {(seconds % 3600) // 60:02d} min"
