"""Téléchargement du fichier public UCI Online Retail."""
from __future__ import annotations
import io
import zipfile
from pathlib import Path
import requests
from lambda_arch.config import Settings

UCI_URL = "https://archive.ics.uci.edu/static/public/352/online+retail.zip"

def download_retail(target: Path) -> Path:
    print(f"Téléchargement : {UCI_URL}")
    try:
        response = requests.get(UCI_URL, timeout=120)
        response.raise_for_status()
        with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
            name = next(name for name in archive.namelist() if name.lower().endswith(".xlsx"))
            import pandas as pd
            frame = pd.read_excel(archive.open(name), dtype={"InvoiceNo": str, "StockCode": str, "CustomerID": str})
    except Exception as exc:
        raise RuntimeError(f"Impossible de télécharger Online Retail depuis {UCI_URL}: {exc}") from exc
    target.parent.mkdir(parents=True, exist_ok=True)
    frame.to_csv(target, index=False)
    print(f"-> {target} ({target.stat().st_size} octets)")
    return target

def main() -> None:
    download_retail(Settings.from_env().data_dir / "source" / "online_retail.csv")

if __name__ == "__main__":
    main()
