"""Construction et sérialisation Avro d'un événement.

Deux notions de temps coexistent, et c'est essentiel en architecture Lambda :

    source_time : date d'origine de la donnée dans le fichier (2023, 2011...)
    event_time  : instant où l'événement est *émis* dans Kafka (temps du flux)

Les fenêtres des deux couches se basent sur `event_time`. En rejouant des
fichiers historiques à "l'heure actuelle", on obtient un flux qui se comporte
comme un vrai flux temps réel, tout en conservant la date d'origine.

Événements tardifs : une petite fraction des événements reçoit volontairement
un `event_time` ancien (retard réseau simulé). La speed layer, bornée par son
watermark, les ignore ; le batch layer, qui relit tout l'historique, les
compte. C'est précisément cet écart que le tableau de bord met en évidence.
"""

from __future__ import annotations

import io
import json
import random
import uuid
from datetime import datetime, timedelta, timezone

from lambda_arch.datasets import Dataset


def build_event(row: dict, now: datetime, late_ratio: float = 0.0,
                max_delay_s: float = 180.0, min_delay_s: float = 90.0,
                rng: random.Random | None = None) -> dict:
    """Ajoute event_id et event_time à une ligne source."""
    rng = rng or random
    event_time = now
    if late_ratio > 0 and rng.random() < late_ratio:
        event_time = now - timedelta(seconds=rng.uniform(min_delay_s, max_delay_s))
    return {"event_id": uuid.uuid4().hex, "event_time": event_time, **row}


def partition_key(ds: Dataset, event: dict) -> bytes:
    """Clé Kafka = dimension : les événements d'une même zone/pays restent ordonnés."""
    return str(event[ds.dimension]).encode("utf-8")


def parsed_schema(ds: Dataset):
    import fastavro

    return fastavro.parse_schema(json.loads(ds.avro_schema()))


def encode(schema, event: dict) -> bytes:
    """Avro binaire "sans en-tête" : seul le contrat (fichier .avsc) décrit le format.

    Un Schema Registry serait la solution de production ; il est volontairement
    omis ici pour garder la chaîne lisible. Spark décode avec le même .avsc.
    """
    import fastavro

    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, schema, event)
    return buffer.getvalue()


def decode(schema, payload: bytes) -> dict:
    import fastavro

    return fastavro.schemaless_reader(io.BytesIO(payload), schema)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)
