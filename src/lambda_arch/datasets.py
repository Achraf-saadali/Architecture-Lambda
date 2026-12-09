"""Registre des jeux de données : l'unique endroit où l'on décrit *quoi* agréger.

Pourquoi un registre ? Le principal piège d'une architecture Lambda est la
duplication de logique : si la speed layer et la batch layer calculent les
indicateurs avec deux codes différents, leurs résultats divergent et la
comparaison n'a plus de sens. Ici, les dimensions et les mesures sont déclarées
une fois, puis réutilisées par :

    - speed_layer/streaming_job.py   (Spark Structured Streaming)
    - batch_layer/batch_job.py       (Spark batch)
    - serving_layer/merge.py         (fusion et comparaison avec pandas)
    - dashboard/                     (libellés affichés)

Ce module n'importe volontairement ni Spark ni Streamlit.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from importlib import resources


@dataclass(frozen=True)
class DerivedMetric:
    """A ratio derived from additive aggregates shared by every layer."""

    name: str
    label: str
    numerator: str
    denominator: str
    percent: bool = False


@dataclass(frozen=True)
class Dataset:
    name: str  # identifiant court : "taxi" ou "retail"
    title: str  # libellé d'affichage
    topic: str  # topic Kafka
    schema_file: str  # contrat Avro (dans lambda_arch/schemas)
    dimension: str  # colonne de ventilation, en plus de la fenêtre temporelle
    dimension_label: str
    # (alias, expression SQL Spark). Toutes les mesures sont additives :
    # on peut donc les recombiner (minute -> heure) sans perdre d'exactitude.
    measures: tuple[tuple[str, str], ...]
    labels: tuple[tuple[str, str], ...]  # alias -> libellé affiché
    derived_metrics: tuple[DerivedMetric, ...]
    currency: str

    @property
    def measure_names(self) -> list[str]:
        return [alias for alias, _ in self.measures]

    @property
    def key_columns(self) -> list[str]:
        """Clé d'une ligne de vue : une fenêtre, pour une valeur de dimension."""
        return ["window_start", self.dimension]

    def label(self, column: str) -> str:
        return dict(self.labels).get(column, column)

    def avro_schema(self) -> str:
        """Contenu JSON du contrat Avro, passé tel quel à Spark (from_avro)."""
        return load_schema(self.schema_file)


def load_schema(schema_file: str) -> str:
    return resources.files("lambda_arch.schemas").joinpath(schema_file).read_text(encoding="utf-8")


def schema_fields(schema_file: str) -> list[str]:
    return [f["name"] for f in json.loads(load_schema(schema_file))["fields"]]


TAXI = Dataset(
    name="taxi",
    title="NYC TLC - courses de taxi",
    topic="taxi_trips",
    schema_file="trip_event.avsc",
    dimension="pu_location_id",
    dimension_label="Zone de départ",
    measures=(
        ("events", "count(1)"),
        ("revenue", "sum(total_amount)"),
        ("distance", "sum(trip_distance)"),
        ("tips", "sum(tip_amount)"),
        ("passengers", "sum(coalesce(passenger_count, 0))"),
    ),
    labels=(
        ("events", "Courses"),
        ("revenue", "Montant total"),
        ("distance", "Distance (miles)"),
        ("tips", "Pourboires"),
        ("passengers", "Passagers"),
    ),
    derived_metrics=(
        DerivedMetric("average_fare", "Tarif moyen par course", "revenue", "events"),
        DerivedMetric("average_distance", "Distance moyenne par course", "distance", "events"),
        DerivedMetric("tip_rate", "Taux de pourboire", "tips", "revenue", percent=True),
        DerivedMetric("passengers_per_trip", "Passagers par course", "passengers", "events"),
    ),
    currency="USD",
)

RETAIL = Dataset(
    name="retail",
    title="UCI Online Retail - lignes de facture",
    topic="retail_events",
    schema_file="retail_event.avsc",
    dimension="country",
    dimension_label="Pays",
    measures=(
        ("events", "count(1)"),
        ("units", "sum(quantity)"),
        ("revenue", "sum(quantity * unit_price)"),
        ("cancelled_events", "sum(CASE WHEN quantity < 0 THEN 1 ELSE 0 END)"),
    ),
    labels=(
        ("events", "Lignes de facture"),
        ("units", "Unités vendues"),
        ("revenue", "Chiffre d'affaires"),
        ("cancelled_events", "Lignes annulées"),
    ),
    derived_metrics=(
        DerivedMetric("average_line_value", "Valeur moyenne par ligne", "revenue", "events"),
        DerivedMetric("average_unit_price", "Prix moyen par unité", "revenue", "units"),
        DerivedMetric("cancellation_rate", "Taux d'annulation", "cancelled_events", "events", percent=True),
        DerivedMetric("units_per_event", "Unités par ligne", "units", "events"),
    ),
    currency="GBP",
)

DATASETS: dict[str, Dataset] = {TAXI.name: TAXI, RETAIL.name: RETAIL}
