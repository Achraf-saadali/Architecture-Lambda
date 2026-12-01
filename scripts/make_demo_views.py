"""Génère des vues Parquet de DÉMONSTRATION pour tester le tableau de bord seul.

    python scripts/make_demo_views.py

Attention : ces données ne proviennent ni de Kafka ni de Spark. Elles imitent le
format exact des vues réelles (mêmes dossiers, mêmes colonnes) afin de voir et de
développer l'interface sans lancer toute l'infrastructure. Pour le vrai pipeline,
utilisez `make up` puis `make producer`.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from lambda_arch.config import Settings
from lambda_arch.datasets import DATASETS, Dataset

RNG = np.random.default_rng(3)


def _write(df: pd.DataFrame, path, name: str = "part-0.parquet") -> None:
    path.mkdir(parents=True, exist_ok=True)
    for old in path.glob("*.parquet"):
        old.unlink()
    df.to_parquet(path / name, index=False, use_deprecated_int96_timestamps=True)


def simulate(ds: Dataset, s: Settings, minutes: int = 120) -> None:
    now = pd.Timestamp.now(tz="UTC").tz_localize(None).floor("min")
    starts = pd.date_range(now - pd.Timedelta(minutes=minutes), now, freq="min")
    dims = list(range(1, 13)) if ds.name == "taxi" else ["United Kingdom", "Germany", "France", "EIRE", "Spain"]
    weights = RNG.dirichlet(np.ones(len(dims)) * 0.7)

    rows = []
    for t in starts:
        load = 40 + 25 * np.sin(t.minute / 9.5)
        for dim, w in zip(dims, weights):
            n = int(RNG.poisson(load * w * 3))
            if n == 0:
                continue
            avg = 18.0 if ds.name == "taxi" else 12.0
            row = {"window_start": t, "window_end": t + pd.Timedelta(minutes=1), ds.dimension: dim, "events": n,
                   "revenue": float(n * avg * RNG.uniform(0.9, 1.1))}
            if ds.name == "taxi":
                row.update(distance=float(n * RNG.uniform(2, 3.4)), tips=float(n * RNG.uniform(1.5, 3)))
            else:
                row.update(units=int(n * RNG.integers(3, 9)))
            rows.append(row)
    truth = pd.DataFrame(rows)[["window_start", "window_end", ds.dimension, *ds.measure_names]]

    # Speed layer : manque ~3 % des événements (événements tardifs ignorés par le watermark).
    speed = truth.copy()
    keep = RNG.uniform(0.95, 1.0, len(speed))
    for m in ds.measure_names:
        speed[m] = (speed[m] * keep).round(0 if m in ("events", "units") else 2)
    speed["events"] = speed["events"].astype("int64")
    speed["updated_at"] = speed["window_end"] + pd.Timedelta(seconds=8)
    speed["micro_batch_id"] = np.arange(len(speed)) // 20
    # Les fenêtres récentes ont plusieurs versions dans le journal append-only.
    stale = speed[speed["window_start"] >= now - pd.Timedelta(minutes=2)].copy()
    stale["events"] = (stale["events"] * 0.6).astype("int64")
    stale["updated_at"] -= pd.Timedelta(seconds=5)
    speed_log = pd.concat([stale, speed], ignore_index=True)
    speed_log = speed_log[speed_log["window_start"] <= now]
    _write(speed_log, s.speed_minute_dir(ds.name))

    # Batch layer : valeurs exactes, jusqu'au cutoff.
    cutoff = now - pd.Timedelta(minutes=6)
    batch = truth[truth["window_start"] < cutoff].reset_index(drop=True)
    _write(batch, s.batch_minute_dir(ds.name))
    hourly = batch.assign(hour_start=batch["window_start"].dt.floor("h")).groupby(
        ["hour_start", ds.dimension], as_index=False)[ds.measure_names].sum()
    _write(hourly, s.batch_hourly_dir(ds.name))
    wm = pd.DataFrame([{"cutoff": cutoff, "run_at": now - pd.Timedelta(minutes=3),
                        "raw_events": int(batch["events"].sum() * 1.02), "minute_rows": len(batch)}])
    _write(wm, s.watermark_dir(ds.name))

    # Historique de cohérence : un point par recalcul.
    hist = []
    for k in range(14):
        hist.append({"dataset": ds.name, "run_at": now - pd.Timedelta(minutes=10 * (13 - k)), "cutoff": cutoff,
                     "windows_compared": 60 + 4 * k, "windows_with_diff": 40 + 3 * k,
                     "events_batch": 20000 + 900 * k, "events_speed": 19400 + 880 * k,
                     "events_missing": 600 + 20 * k, "missing_pct": round(float(RNG.uniform(2.2, 3.4)), 3),
                     "revenue_batch": 3.4e5, "revenue_speed": 3.3e5})
    out = s.consistency_dir()
    out.mkdir(parents=True, exist_ok=True)
    for old in out.glob(f"{ds.name}_*.parquet"):
        old.unlink()
    pd.DataFrame(hist).to_parquet(out / f"{ds.name}_demo.parquet", index=False, use_deprecated_int96_timestamps=True)


if __name__ == "__main__":
    settings = Settings.from_env()
    for dataset in DATASETS.values():
        simulate(dataset, settings)
    print(f"Vues de démonstration écrites dans {settings.data_dir / 'views'}")
