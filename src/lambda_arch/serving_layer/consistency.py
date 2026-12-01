"""Calcule et historise la cohérence batch / speed (tâche finale du DAG Airflow).

    python -m lambda_arch.serving_layer.consistency --dataset taxi

Chaque exécution ajoute une ligne à views/serving/consistency/ : on obtient une
série temporelle qui montre à quel point la speed layer s'écarte du batch.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone

import pandas as pd

from lambda_arch.config import Settings
from lambda_arch.datasets import DATASETS
from lambda_arch.serving_layer import merge, reader


def record(dataset: str) -> dict:
    settings = Settings.from_env()
    ds = DATASETS[dataset]
    batch = reader.read_batch_minute(settings, ds)
    speed = merge.latest_speed(reader.read_speed_log(settings, ds), ds)
    metrics = merge.consistency_metrics(merge.compare(batch, speed, ds), ds)

    wm = reader.read_watermark(settings, dataset)
    row = {
        "dataset": dataset,
        "run_at": pd.Timestamp(datetime.now(timezone.utc)).tz_localize(None),
        "cutoff": wm["cutoff"] if wm else pd.NaT,
        **metrics,
    }
    out_dir = settings.consistency_dir()
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = row["run_at"].strftime("%Y%m%dT%H%M%S%f")
    # INT96 : format de timestamp relu sans surprise par Hive.
    pd.DataFrame([row]).to_parquet(out_dir / f"{dataset}_{stamp}.parquet", index=False,
                                   use_deprecated_int96_timestamps=True)
    return row


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", choices=list(DATASETS), required=True)
    args = parser.parse_args()
    row = record(args.dataset)
    print({k: (str(v) if isinstance(v, pd.Timestamp) else v) for k, v in row.items()})


if __name__ == "__main__":
    main()
