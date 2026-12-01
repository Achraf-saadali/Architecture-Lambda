"""Téléchargement des jeux de données publics.

    python -m lambda_arch.ingestion.download --taxi-month 2024-01 --retail

Sources :
    NYC TLC : https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
    UCI     : https://archive.ics.uci.edu/dataset/352/online+retail
"""

from __future__ import annotations

import argparse
import io
import zipfile
from pathlib import Path

import requests

from lambda_arch.config import Settings

TLC_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
UCI_URL = "https://archive.ics.uci.edu/static/public/352/online+retail.zip"


def download_taxi(month: str, target: Path) -> None:
    url = TLC_URL.format(month=month)
    print(f"Téléchargement : {url}")
    with requests.get(url, stream=True, timeout=60) as resp:
        resp.raise_for_status()
        target.parent.mkdir(parents=True, exist_ok=True)
        with open(target, "wb") as fh:
            for chunk in resp.iter_content(chunk_size=1 << 20):
                fh.write(chunk)
    print(f"-> {target}")


def download_retail(target: Path) -> None:
    import pandas as pd

    print(f"Téléchargement : {UCI_URL}")
    resp = requests.get(UCI_URL, timeout=120)
    resp.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
        name = next(n for n in zf.namelist() if n.lower().endswith(".xlsx"))
        df = pd.read_excel(zf.open(name), dtype={"InvoiceNo": str, "StockCode": str, "CustomerID": str})
    target.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(target, index=False)  # CSV : relu beaucoup plus vite que le .xlsx par le producteur
    print(f"-> {target} ({len(df):,} lignes)")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--taxi-month", help="mois TLC au format AAAA-MM, ex. 2024-01")
    parser.add_argument("--retail", action="store_true", help="télécharge UCI Online Retail")
    args = parser.parse_args()
    source_dir = Settings.from_env().data_dir / "source"
    if args.taxi_month:
        download_taxi(args.taxi_month, source_dir / "yellow_tripdata.parquet")
    if args.retail:
        download_retail(source_dir / "online_retail.csv")
    if not args.taxi_month and not args.retail:
        parser.print_help()


if __name__ == "__main__":
    main()
