"""Contrôles légers exécutés par Airflow autour du job batch (sans Spark)."""

from __future__ import annotations

import logging
import sys

from lambda_arch.config import Settings
from lambda_arch.datasets import DATASETS, Dataset

log = logging.getLogger("validate")


def raw_available(dataset: str) -> bool:
    """Vrai si le master dataset contient au moins un fichier Avro (capteur Airflow)."""
    raw = Settings.from_env().raw_dir(dataset)
    return raw.exists() and any(raw.glob("*.avro"))


def validate_batch_views(dataset: str) -> None:
    """Échoue (exception) si les vues batch ne respectent pas leur contrat."""
    import pandas as pd

    from lambda_arch.serving_layer import reader

    settings = Settings.from_env()
    ds: Dataset = DATASETS[dataset]
    minute = reader.read_parquet_dir(settings.batch_minute_dir(dataset))
    wm = reader.read_watermark(settings, dataset)

    problems: list[str] = []
    if minute.empty:
        problems.append("vue minute vide")
    else:
        if minute[ds.key_columns].isna().any().any():
            problems.append("clé de fenêtre nulle")
        if minute.duplicated(ds.key_columns).any():
            problems.append("doublons sur la clé (fenêtre, dimension)")
        if wm is None:
            problems.append("curseur cutoff absent")
        elif (pd.to_datetime(minute["window_start"]) >= wm["cutoff"]).any():
            problems.append("fenêtre postérieure au cutoff")
    if problems:
        raise ValueError(f"Validation batch {dataset} : " + ", ".join(problems))
    log.info("Validation batch %s : OK (%d lignes)", dataset, len(minute))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    validate_batch_views(sys.argv[1])
