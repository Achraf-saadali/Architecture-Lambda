"""Lecture des jeux de données sources et générateurs synthétiques.

Deux jeux de données réels, un flux simulé :

    NYC TLC Trip Record Data  (fichier Parquet mensuel "yellow_tripdata_YYYY-MM")
    UCI Online Retail         (fichier "Online Retail.xlsx" ou sa version CSV)

Ces fichiers sont statiques. La simulation de flux consiste à les relire ligne
par ligne et à les publier dans Kafka à cadence réglable (voir producer.py).

Le mode synthétique produit des fichiers au même schéma, sans téléchargement :
il sert aux démonstrations hors ligne et aux tests.
"""

from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator

import numpy as np
import pandas as pd

TAXI_COLUMNS = [
    "VendorID", "tpep_pickup_datetime", "passenger_count", "trip_distance",
    "PULocationID", "DOLocationID", "payment_type", "fare_amount",
    "tip_amount", "total_amount",
]
RETAIL_COLUMNS = [
    "InvoiceNo", "StockCode", "Description", "Quantity",
    "InvoiceDate", "UnitPrice", "CustomerID", "Country",
]


def _clean_int(value) -> int | None:
    """Convertit en int en gérant les NaN/None fréquents dans les fichiers TLC."""
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return None
    return int(value)


def _utc(ts) -> datetime:
    ts = pd.Timestamp(ts)
    ts = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
    return ts.to_pydatetime()


# --------------------------------------------------------------------------- #
# NYC TLC
# --------------------------------------------------------------------------- #
def iter_taxi_rows(path: Path, batch_size: int = 20_000) -> Iterator[dict]:
    """Lit un fichier TLC par paquets (le fichier peut dépasser la mémoire) et
    écarte les lignes aberrantes : le but est un flux propre, pas un nettoyage
    exhaustif des données TLC."""
    import pyarrow.parquet as pq

    pf = pq.ParquetFile(path)
    for batch in pf.iter_batches(batch_size=batch_size, columns=TAXI_COLUMNS):
        for r in batch.to_pylist():
            pickup, dist, total = r["tpep_pickup_datetime"], r["trip_distance"], r["total_amount"]
            pu, do = _clean_int(r["PULocationID"]), _clean_int(r["DOLocationID"])
            if pickup is None or pu is None or do is None or dist is None or total is None:
                continue
            if not (0 <= dist < 200 and 0 < total < 1000):
                continue
            yield {
                "source_time": _utc(pickup),
                "vendor_id": _clean_int(r["VendorID"]),
                "passenger_count": _clean_int(r["passenger_count"]),
                "trip_distance": float(dist),
                "pu_location_id": pu,
                "do_location_id": do,
                "payment_type": _clean_int(r["payment_type"]),
                "fare_amount": float(r["fare_amount"] or 0.0),
                "tip_amount": float(r["tip_amount"] or 0.0),
                "total_amount": float(total),
            }


def generate_synthetic_taxi(path: Path, n_rows: int = 50_000, seed: int = 7) -> Path:
    """Fichier Parquet au schéma TLC (colonnes utiles uniquement)."""
    rng = np.random.default_rng(seed)
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    pickups = pd.to_datetime(start) + pd.to_timedelta(np.sort(rng.integers(0, 31 * 86400, n_rows)), unit="s")
    distance = np.round(rng.gamma(2.0, 1.6, n_rows), 2)
    fare = np.round(3.0 + distance * 2.8 + rng.normal(0, 1.2, n_rows).clip(-2, 6), 2).clip(3)
    tip = np.round(fare * rng.choice([0, 0.1, 0.15, 0.2], n_rows, p=[0.25, 0.2, 0.3, 0.25]), 2)
    # Zones pondérées : quelques zones très actives, comme à Manhattan.
    weights = rng.dirichlet(np.ones(60) * 0.6)
    zones = rng.choice(np.arange(1, 61), n_rows, p=weights)
    df = pd.DataFrame({
        "VendorID": rng.choice([1, 2], n_rows),
        "tpep_pickup_datetime": pickups,
        "passenger_count": rng.choice([1, 2, 3, 4], n_rows, p=[0.7, 0.18, 0.07, 0.05]).astype(float),
        "trip_distance": distance,
        "PULocationID": zones,
        "DOLocationID": rng.integers(1, 61, n_rows),
        "payment_type": rng.choice([1, 2], n_rows, p=[0.75, 0.25]),
        "fare_amount": fare,
        "tip_amount": tip,
        "total_amount": np.round(fare + tip + 0.5, 2),
    })
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)
    return path


# --------------------------------------------------------------------------- #
# UCI Online Retail
# --------------------------------------------------------------------------- #
def _read_retail_frame(path: Path) -> pd.DataFrame:
    if path.suffix.lower() in {".xlsx", ".xls"}:
        df = pd.read_excel(path, dtype={"InvoiceNo": str, "StockCode": str})
    else:
        df = pd.read_csv(path, dtype={"InvoiceNo": str, "StockCode": str, "CustomerID": str}, encoding="utf-8")
    df["InvoiceDate"] = pd.to_datetime(df["InvoiceDate"])
    return df.sort_values("InvoiceDate", kind="stable")


def iter_retail_rows(path: Path) -> Iterator[dict]:
    """Relit les lignes de facture dans l'ordre chronologique d'origine."""
    df = _read_retail_frame(path)
    for r in df.itertuples(index=False):
        if pd.isna(r.Quantity) or pd.isna(r.UnitPrice) or pd.isna(r.InvoiceDate) or pd.isna(r.Country):
            continue
        customer = None if pd.isna(r.CustomerID) else str(r.CustomerID).removesuffix(".0")
        yield {
            "source_time": _utc(r.InvoiceDate),
            "invoice_no": str(r.InvoiceNo),
            "stock_code": str(r.StockCode),
            "description": None if pd.isna(r.Description) else str(r.Description),
            "quantity": int(r.Quantity),
            "unit_price": float(r.UnitPrice),
            "customer_id": customer,
            "country": str(r.Country),
        }


def generate_synthetic_retail(path: Path, n_rows: int = 30_000, seed: int = 11) -> Path:
    """CSV au schéma UCI Online Retail, avec quelques annulations (quantités < 0)."""
    rng = np.random.default_rng(seed)
    countries = ["United Kingdom", "Germany", "France", "EIRE", "Spain", "Netherlands", "Belgium", "Switzerland"]
    probs = [0.82, 0.04, 0.04, 0.03, 0.02, 0.02, 0.02, 0.01]
    start = datetime(2010, 12, 1, 8, 0)
    dates = pd.to_datetime(start) + pd.to_timedelta(np.sort(rng.integers(0, 90 * 86400, n_rows)), unit="s")
    quantity = rng.integers(1, 25, n_rows)
    cancelled = rng.random(n_rows) < 0.02
    quantity = np.where(cancelled, -quantity, quantity)
    invoice = np.array([f"{'C' if c else ''}{536000 + i // 3}" for i, c in enumerate(cancelled)])
    df = pd.DataFrame({
        "InvoiceNo": invoice,
        "StockCode": rng.integers(10000, 10400, n_rows).astype(str),
        "Description": "ARTICLE " + rng.integers(1, 400, n_rows).astype(str),
        "Quantity": quantity,
        "InvoiceDate": dates,
        "UnitPrice": np.round(rng.gamma(2.0, 1.4, n_rows) + 0.2, 2),
        "CustomerID": rng.integers(12000, 18000, n_rows).astype(str),
        "Country": rng.choice(countries, n_rows, p=probs),
    })
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False)
    return path


def jitter_seconds(rng, low: float, high: float) -> timedelta:
    return timedelta(seconds=float(rng.uniform(low, high)))
