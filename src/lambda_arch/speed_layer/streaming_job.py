"""Speed layer + archivage du master dataset (Spark Structured Streaming).

    spark-submit / python -m lambda_arch.speed_layer.streaming_job --datasets taxi retail

Ce job lit Kafka une seule fois par jeu de données et alimente DEUX chemins,
ce qui est le principe même de l'architecture Lambda :

    Kafka --+--> (1) SPEED : agrégats par fenêtre -> journal Parquet   (latence : secondes)
            |
            +--> (2) ARCHIVE : événements bruts   -> master dataset Avro (lu ensuite par le batch)

Remarque de vocabulaire : l'énoncé parle de "Spark Streaming". Nous utilisons
son successeur recommandé, *Structured Streaming* (API DataFrame). L'ancienne
API DStream est dépréciée et ne permet pas de réutiliser le code batch.
"""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.avro.functions import from_avro

from lambda_arch.common.aggregation import windowed_aggregate
from lambda_arch.common.spark import build_spark
from lambda_arch.config import Settings
from lambda_arch.datasets import DATASETS, Dataset

log = logging.getLogger("speed_layer")


def read_events(spark: SparkSession, ds: Dataset, settings: Settings) -> DataFrame:
    """Kafka (octets Avro) -> DataFrame typé selon le contrat .avsc."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
        .option("subscribe", ds.topic)
        .option("startingOffsets", settings.starting_offsets)
        # Un topic recréé ou purgé ne doit pas faire tomber le job.
        .option("failOnDataLoss", "false")
        .load()
    )
    decoded = raw.select(
        # PERMISSIVE : un message illisible devient NULL au lieu d'arrêter le flux.
        from_avro(F.col("value"), ds.avro_schema(), {"mode": "PERMISSIVE"}).alias("e")
    ).select("e.*")
    return decoded.where(F.col("event_id").isNotNull())


def start_speed_query(spark: SparkSession, ds: Dataset, settings: Settings):
    """Chemin (1) : agrégats par fenêtre, publiés sous forme de journal de mises à jour.

    Mode "update" : à chaque micro-lot, Spark ne renvoie que les fenêtres dont
    les valeurs ont changé. On les ajoute à un journal Parquet *append-only*
    (jamais de réécriture, donc pas de verrou ni de lecture incohérente). Le
    serving layer conserve, pour chaque clé, la version la plus récente.
    """
    events = read_events(spark, ds, settings)
    # Le watermark borne l'état conservé par Spark : un événement plus vieux que
    # (plus grand event_time vu - watermark) est ignoré. Compromis latence / exactitude.
    windowed = windowed_aggregate(
        events.withWatermark("event_time", settings.watermark), ds, settings.window_duration
    )
    target = str(settings.speed_minute_dir(ds.name))

    def write_micro_batch(batch_df: DataFrame, micro_batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        (
            batch_df.withColumn("updated_at", F.current_timestamp())
            .withColumn("micro_batch_id", F.lit(micro_batch_id).cast("long"))
            .coalesce(1)
            .write.mode("append")
            .parquet(target)
        )

    return (
        windowed.writeStream.queryName(f"speed_{ds.name}")
        .outputMode("update")
        .foreachBatch(write_micro_batch)
        .option("checkpointLocation", str(settings.checkpoint_dir(f"speed_{ds.name}")))
        .trigger(processingTime=settings.speed_trigger)
        .start()
    )


def start_archive_query(spark: SparkSession, ds: Dataset, settings: Settings):
    """Chemin (2) : master dataset immuable, en Avro.

    On écrit avec `avroSchema` = le même contrat .avsc que Kafka : Hive pourra
    donc lire ces fichiers avec le schéma d'origine (timestamp-millis inclus).
    Aucun watermark ici : tout événement, même tardif, est conservé.
    """
    events = read_events(spark, ds, settings)
    return (
        events.writeStream.queryName(f"archive_{ds.name}")
        .format("avro")
        .option("avroSchema", ds.avro_schema())
        .option("path", str(settings.raw_dir(ds.name)))
        .option("checkpointLocation", str(settings.checkpoint_dir(f"archive_{ds.name}")))
        .outputMode("append")
        .trigger(processingTime=settings.archive_trigger)
        .start()
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Speed layer et archivage Avro (Structured Streaming).")
    parser.add_argument("--datasets", nargs="+", choices=list(DATASETS), default=list(DATASETS))
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    settings = Settings.from_env()
    spark = build_spark("lambda-speed-layer", settings, kafka=True)

    for name in args.datasets:
        ds = DATASETS[name]
        start_speed_query(spark, ds, settings)
        start_archive_query(spark, ds, settings)
        log.info("Requêtes démarrées pour %s (topic %s)", ds.name, ds.topic)

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
