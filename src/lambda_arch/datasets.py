"""Registre unique du dataset Online Retail et de ses agrégations."""

from __future__ import annotations

import json
from dataclasses import dataclass
from importlib import resources

@dataclass(frozen=True)
class DerivedMetric:
    name: str
    label: str
    numerator: str
    denominator: str
    percent: bool = False

@dataclass(frozen=True)
class Dataset:
    name: str
    title: str
    topic: str
    schema_file: str
    dimension: str
    dimension_label: str
    measures: tuple[tuple[str, str], ...]
    labels: tuple[tuple[str, str], ...]
    derived_metrics: tuple[DerivedMetric, ...]
    currency: str
    @property
    def measure_names(self) -> list[str]:
        return [alias for alias, _ in self.measures]
    @property
    def key_columns(self) -> list[str]:
        return ["window_start", self.dimension]
    def label(self, column: str) -> str:
        return dict(self.labels).get(column, column)
    def avro_schema(self) -> str:
        return load_schema(self.schema_file)

def load_schema(schema_file: str) -> str:
    return resources.files("lambda_arch.schemas").joinpath(schema_file).read_text(encoding="utf-8")

def schema_fields(schema_file: str) -> list[str]:
    return [field["name"] for field in json.loads(load_schema(schema_file))["fields"]]

RETAIL = Dataset(
    name="retail", title="UCI Online Retail - lignes de facture", topic="retail_events",
    schema_file="retail_event.avsc", dimension="country", dimension_label="Pays",
    measures=(("events", "count(1)"), ("units", "sum(quantity)"),
              ("revenue", "sum(quantity * unit_price)"),
              ("cancelled_events", "sum(CASE WHEN quantity < 0 THEN 1 ELSE 0 END)")),
    labels=(("events", "Lignes de facture"), ("units", "Unités vendues"),
            ("revenue", "Chiffre d'affaires"), ("cancelled_events", "Lignes annulées")),
    derived_metrics=(
        DerivedMetric("average_line_value", "Valeur moyenne par ligne", "revenue", "events"),
        DerivedMetric("average_unit_price", "Prix moyen par unité", "revenue", "units"),
        DerivedMetric("cancellation_rate", "Taux d'annulation", "cancelled_events", "events", percent=True),
        DerivedMetric("units_per_event", "Unités par ligne", "units", "events"),
    ), currency="GBP",
)
DATASETS: dict[str, Dataset] = {RETAIL.name: RETAIL}
