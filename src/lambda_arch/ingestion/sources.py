"""Lecture du fichier réel UCI Online Retail et conversion en événements."""
from __future__ import annotations
from pathlib import Path
from typing import Iterator
import pandas as pd

RETAIL_COLUMNS = ["InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate", "UnitPrice", "CustomerID", "Country"]

def _utc(ts):
    ts = pd.Timestamp(ts)
    ts = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
    return ts.to_pydatetime()

def _read_retail_frame(path: Path) -> pd.DataFrame:
    if path.suffix.lower() in {".xlsx", ".xls"}:
        df = pd.read_excel(path, dtype={"InvoiceNo": str, "StockCode": str, "CustomerID": str})
    else:
        df = pd.read_csv(path, dtype={"InvoiceNo": str, "StockCode": str, "CustomerID": str}, encoding="utf-8")
    missing = [column for column in RETAIL_COLUMNS if column not in df.columns]
    if missing:
        raise ValueError(f"Fichier Online Retail invalide, colonnes absentes : {', '.join(missing)}")
    df["InvoiceDate"] = pd.to_datetime(df["InvoiceDate"], errors="coerce")
    return df.sort_values("InvoiceDate", kind="stable")

def iter_retail_rows(path: Path) -> Iterator[dict]:
    """Relit les lignes de facture dans l'ordre chronologique d'origine."""
    for row in _read_retail_frame(path).itertuples(index=False):
        if pd.isna(row.Quantity) or pd.isna(row.UnitPrice) or pd.isna(row.InvoiceDate) or pd.isna(row.Country):
            continue
        customer = None if pd.isna(row.CustomerID) else str(row.CustomerID).removesuffix(".0")
        yield {"source_time": _utc(row.InvoiceDate), "invoice_no": str(row.InvoiceNo),
               "stock_code": str(row.StockCode), "description": None if pd.isna(row.Description) else str(row.Description),
               "quantity": int(row.Quantity), "unit_price": float(row.UnitPrice), "customer_id": customer,
               "country": str(row.Country)}
