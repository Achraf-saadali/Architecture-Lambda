"""Serving layer : fusion des vues batch et speed, et comparaison des deux.

Ces fonctions pandas reproduisent exactement les vues Hive de
hive/hive_ddl.sql (lambda_serving.*_merged et *_comparison). Le tableau de bord
Streamlit s'appuie sur elles ; Zeppelin interroge les vues Hive équivalentes.

Règle de fusion (le cœur de la Lambda) :

        temps ------------------------------------------------------->
        |<------- vue BATCH (exacte) ------->|<-- vue SPEED (approx.) -->
                                           cutoff

Pour une fenêtre donnée, on prend toujours la meilleure source disponible : le
batch dès qu'il a rattrapé la fenêtre, la speed layer pour l'instant présent.
"""

from __future__ import annotations

import pandas as pd

from lambda_arch.datasets import Dataset


def latest_speed(speed_log: pd.DataFrame, ds: Dataset) -> pd.DataFrame:
    """Garde, pour chaque clé (fenêtre, dimension), la version la plus récente.

    Le journal speed est append-only : une fenêtre y apparaît à chaque micro-lot
    qui l'a modifiée. La dernière version écrase les précédentes."""
    if speed_log.empty:
        return speed_log
    ordered = speed_log.sort_values("updated_at")
    return ordered.drop_duplicates(ds.key_columns, keep="last").reset_index(drop=True)


def merge_views(batch: pd.DataFrame, speed: pd.DataFrame, cutoff: pd.Timestamp | None,
                ds: Dataset) -> pd.DataFrame:
    """Vue unifiée avec une colonne `source` ('batch' ou 'speed')."""
    cols = ds.key_columns + ds.measure_names
    parts = []
    if not batch.empty:
        parts.append(batch[cols].assign(source="batch"))
    if not speed.empty:
        recent = speed if cutoff is None else speed[pd.to_datetime(speed["window_start"]) >= cutoff]
        if not recent.empty:
            parts.append(recent[cols].assign(source="speed"))
    if not parts:
        return pd.DataFrame(columns=cols + ["source"])
    return pd.concat(parts, ignore_index=True).sort_values("window_start").reset_index(drop=True)


def compare(batch: pd.DataFrame, speed: pd.DataFrame, ds: Dataset) -> pd.DataFrame:
    """Compare, fenêtre par fenêtre, ce que la speed layer avait calculé avec la
    valeur exacte du batch. Seules les fenêtres déjà couvertes par le batch sont
    comparables. Colonnes : <mesure>_batch, <mesure>_speed, <mesure>_diff."""
    if batch.empty:
        return pd.DataFrame()
    keys, measures = ds.key_columns, ds.measure_names
    speed_cols = keys + measures
    right = speed[speed_cols] if not speed.empty else pd.DataFrame(columns=speed_cols)
    out = batch[keys + measures].merge(right, on=keys, how="left", suffixes=("_batch", "_speed"))
    for m in measures:
        out[f"{m}_speed"] = out[f"{m}_speed"].fillna(0.0)
        out[f"{m}_diff"] = out[f"{m}_batch"] - out[f"{m}_speed"]
    return out


def consistency_metrics(comparison: pd.DataFrame, ds: Dataset) -> dict:
    """Indicateurs de cohérence entre les deux couches."""
    if comparison.empty:
        return {"windows_compared": 0, "windows_with_diff": 0, "events_batch": 0, "events_speed": 0,
                "events_missing": 0, "missing_pct": 0.0, "revenue_batch": 0.0, "revenue_speed": 0.0}
    per_window = comparison.groupby("window_start")[["events_batch", "events_speed"]].sum()
    batch_total = int(comparison["events_batch"].sum())
    speed_total = int(comparison["events_speed"].sum())
    missing = batch_total - speed_total
    return {
        "windows_compared": int(len(per_window)),
        "windows_with_diff": int((per_window["events_batch"] != per_window["events_speed"]).sum()),
        "events_batch": batch_total,
        "events_speed": speed_total,
        "events_missing": missing,
        "missing_pct": round(100.0 * missing / batch_total, 3) if batch_total else 0.0,
        "revenue_batch": float(comparison["revenue_batch"].sum()),
        "revenue_speed": float(comparison["revenue_speed"].sum()),
    }
