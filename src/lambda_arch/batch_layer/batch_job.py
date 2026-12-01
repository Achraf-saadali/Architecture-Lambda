"""Batch layer : recalcul complet des vues depuis le master dataset.

    python -m lambda_arch.batch_layer.batch_job --dataset taxi

Principe Lambda : le master dataset (événements bruts, immuables) est la seule
source de vérité. Les vues batch sont *jetables* : on les recalcule en entier à
chaque exécution plutôt que de les mettre à jour. C'est plus lent que la speed
layer, mais le résultat est exact et reproductible.

Étapes :
    1. lire le master dataset Avro (la table Hive externe lambda_raw.<dataset>_events
       pointe sur ce même dossier) ;
    2. dédoublonner sur event_id (Kafka garantit "au moins une fois") ;
    3. ne garder que les fenêtres COMPLÈTES, en fixant un `cutoff` ;
    4. calculer les vues minute et heure avec le MÊME code que la speed layer ;
    5. contrôler l'exactitude (les totaux doivent se réconcilier) ;
    6. publier les vues Parquet et le curseur `cutoff` consommé par le serving layer.
"""

from __future__ import annotations

import argparse
import logging
import shutil
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StructField, StructType, TimestampType

from lambda_arch.common.aggregation import windowed_aggregate
from lambda_arch.common.fs import publish_directory
from lambda_arch.common.spark import build_spark
from lambda_arch.config import Settings
from lambda_arch.datasets import DATASETS, Dataset

log = logging.getLogger("batch_layer")


def read_master_dataset(spark: SparkSession, ds: Dataset, settings: Settings) -> DataFrame:
    return spark.read.format("avro").load(str(settings.raw_dir(ds.name)))


def compute_cutoff(events: DataFrame) -> datetime | None:
    """Début de la minute contenant le dernier événement observé.

    Toute fenêtre qui se termine avant le cutoff est complète. On exclut la
    minute en cours : elle est encore alimentée par la speed layer. Le cutoff
    est la frontière de fusion entre les deux couches.
    """
    latest = events.agg(F.max("event_time")).first()[0]
    if latest is None:
        return None
    return latest.replace(second=0, microsecond=0)


def hourly_rollup(minute_view: DataFrame, ds: Dataset) -> DataFrame:
    """Vue analytique à l'heure, obtenue en re-sommant la vue minute.
    Possible parce que toutes les mesures sont additives (voir datasets.py)."""
    return minute_view.groupBy(
        F.date_trunc("hour", "window_start").alias("hour_start"), ds.dimension
    ).agg(*[F.sum(m).alias(m) for m in ds.measure_names])


def write_view(df: DataFrame, final_dir) -> None:
    """Écrit dans un dossier temporaire puis publie (lecteurs jamais perturbés)."""
    tmp = final_dir.with_name(final_dir.name + ".tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    df.coalesce(1).write.mode("overwrite").parquet(str(tmp))
    publish_directory(tmp, final_dir)


def process(spark: SparkSession, ds: Dataset, settings: Settings, events: DataFrame) -> dict:
    """Cœur du traitement batch, indépendant de la source (testable sans Avro)."""
    events = events.dropDuplicates(["event_id"]).cache()
    cutoff = compute_cutoff(events)
    if cutoff is None:
        raise SystemExit(f"Master dataset vide pour {ds.name} : lancez d'abord la speed layer et le producteur.")

    complete = events.where(F.col("event_time") < F.lit(cutoff))
    minute_view = windowed_aggregate(complete, ds, settings.window_duration).cache()

    # Contrôle qualité : la somme des événements des fenêtres doit égaler le
    # nombre d'événements bruts retenus. Une divergence trahirait un bug de logique.
    raw_complete = complete.count()
    in_view = minute_view.agg(F.sum("events")).first()[0] or 0
    if raw_complete != in_view:
        raise SystemExit(f"Réconciliation en échec : {raw_complete} événements bruts, {in_view} dans la vue.")

    minute_rows = minute_view.count()
    raw_total = events.count()
    write_view(minute_view, settings.batch_minute_dir(ds.name))
    write_view(hourly_rollup(minute_view, ds), settings.batch_hourly_dir(ds.name))

    # Curseur de fusion. Il est publié EN DERNIER : tant qu'il n'est pas à jour,
    # le serving layer continue d'utiliser l'ancien couple (vue, cutoff).
    schema = StructType([
        StructField("cutoff", TimestampType(), False),
        StructField("run_at", TimestampType(), False),
        StructField("raw_events", LongType(), False),
        StructField("minute_rows", LongType(), False),
    ])
    watermark = spark.createDataFrame(
        [(cutoff.replace(tzinfo=timezone.utc), datetime.now(timezone.utc), int(raw_total), int(minute_rows))],
        schema,
    )
    write_view(watermark, settings.watermark_dir(ds.name))
    log.info("%s : %d événements, %d fenêtres, cutoff=%s", ds.name, raw_complete, minute_rows, cutoff)
    return {"cutoff": cutoff, "raw_events": raw_total, "minute_rows": minute_rows}


def run(dataset: str) -> None:
    ds = DATASETS[dataset]
    settings = Settings.from_env()
    spark = build_spark(f"lambda-batch-{dataset}", settings)
    process(spark, ds, settings, read_master_dataset(spark, ds, settings))
    spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Recalcul batch des vues depuis le master dataset.")
    parser.add_argument("--dataset", choices=list(DATASETS), required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    run(args.dataset)


if __name__ == "__main__":
    main()
