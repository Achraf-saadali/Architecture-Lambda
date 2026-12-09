"""Derived serving metrics shared by every dashboard layer.

Speed and batch publish the same additive facts. This module derives ratios and
trend indicators once after reading those facts, so the dashboard never
reimplements metric formulas per layer.
"""

from __future__ import annotations

import pandas as pd

from lambda_arch.datasets import Dataset


def add_derived(df: pd.DataFrame, ds: Dataset) -> pd.DataFrame:
    """Add the registry-defined ratios without changing additive source facts."""
    out = df.copy()
    for metric in ds.derived_metrics:
        denominator = pd.to_numeric(out[metric.denominator], errors="coerce")
        numerator = pd.to_numeric(out[metric.numerator], errors="coerce")
        out[metric.name] = numerator.div(denominator.where(denominator.ne(0)))
        if metric.percent:
            out[metric.name] = out[metric.name] * 100.0
    return out


def per_window(df: pd.DataFrame, ds: Dataset) -> pd.DataFrame:
    """Roll dimension rows up to one row per time window, then derive ratios."""
    if df.empty:
        return df.copy()
    out = df.groupby("window_start", as_index=False)[ds.measure_names].sum()
    out["window_start"] = pd.to_datetime(out["window_start"])
    return add_derived(out.sort_values("window_start").reset_index(drop=True), ds)


def rolling(df: pd.DataFrame, column: str, window: int = 5) -> pd.DataFrame:
    """Return a compact trend frame with a centered rolling mean."""
    if df.empty or column not in df:
        return pd.DataFrame()
    out = df[["window_start", column]].copy().sort_values("window_start")
    out["rolling"] = out[column].rolling(window=window, min_periods=1).mean()
    return out


def change_rate(df: pd.DataFrame, column: str = "events") -> pd.DataFrame:
    """Calculate period-over-period percentage change for an additive fact."""
    if df.empty or column not in df:
        return pd.DataFrame()
    out = df[["window_start", column]].copy().sort_values("window_start")
    previous = pd.to_numeric(out[column]).shift(1)
    out["change_rate"] = (pd.to_numeric(out[column]).sub(previous)).div(previous.abs().where(previous.ne(0))) * 100.0
    return out.dropna(subset=["change_rate"])
