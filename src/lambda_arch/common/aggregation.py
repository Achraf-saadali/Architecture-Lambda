"""Agrégation par fenêtre : le code *unique* utilisé par les deux couches.

C'est la réponse au problème classique de la Lambda : "écrire la logique deux
fois". Ici, `windowed_aggregate` est appelée telle quelle :

    - en streaming par speed_layer/streaming_job.py (DataFrame non borné)
    - en batch par batch_layer/batch_job.py (DataFrame borné relu depuis Avro)

Spark gère ces deux modes avec la même API, ce qui est l'argument principal en
faveur de Structured Streaming pour une architecture Lambda.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lambda_arch.datasets import Dataset


def windowed_aggregate(events: DataFrame, ds: Dataset, window_duration: str) -> DataFrame:
    """Agrège les événements par fenêtre de temps événement et par dimension.

    Colonnes en sortie : window_start, window_end, <dimension>, <mesures...>
    """
    measures = [F.expr(expression).alias(alias) for alias, expression in ds.measures]
    return (
        events.groupBy(F.window("event_time", window_duration).alias("w"), F.col(ds.dimension))
        .agg(*measures)
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            ds.dimension,
            *ds.measure_names,
        )
    )
