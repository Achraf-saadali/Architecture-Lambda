"""Contrôles légers exécutés par Airflow autour du job batch."""
from __future__ import annotations
import logging
import pandas as pd
from lambda_arch.config import Settings
from lambda_arch.datasets import RETAIL
log = logging.getLogger("validate")

def raw_available() -> bool:
    raw = Settings.from_env().raw_dir()
    return raw.exists() and any(raw.glob("*.avro"))

def validate_batch_views() -> None:
    from lambda_arch.serving_layer import reader
    settings = Settings.from_env()
    minute = reader.read_parquet_dir(settings.batch_minute_dir())
    watermark = reader.read_watermark(settings)
    problems = []
    if minute.empty: problems.append("vue minute vide")
    else:
        if minute[RETAIL.key_columns].isna().any().any(): problems.append("clé de fenêtre nulle")
        if minute.duplicated(RETAIL.key_columns).any(): problems.append("doublons sur la clé")
        if watermark is None: problems.append("curseur cutoff absent")
        elif (pd.to_datetime(minute["window_start"]) >= watermark["cutoff"]).any(): problems.append("fenêtre postérieure au cutoff")
    if problems: raise ValueError("Validation batch retail : " + ", ".join(problems))
    log.info("Validation batch retail : OK (%d lignes)", len(minute))

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    validate_batch_views()
