"""Création de la SparkSession partagée par la speed layer et la batch layer."""

from __future__ import annotations

from pyspark.sql import SparkSession

from lambda_arch.config import Settings

SPARK_VERSION = "3.5.1"
SCALA_SUFFIX = "2.12"

# Connecteurs téléchargés depuis Maven Central au premier lancement.
AVRO_PACKAGE = f"org.apache.spark:spark-avro_{SCALA_SUFFIX}:{SPARK_VERSION}"
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_{SCALA_SUFFIX}:{SPARK_VERSION}"


def build_spark(app_name: str, settings: Settings, kafka: bool = False) -> SparkSession:
    packages = [AVRO_PACKAGE] + ([KAFKA_PACKAGE] if kafka else [])
    spark = (
        SparkSession.builder.appName(app_name)
        .master(settings.spark_master)
        .config("spark.jars.packages", ",".join(packages))
        # Les fenêtres temporelles doivent être découpées de la même façon partout :
        # on impose UTC à la speed layer, à la batch layer et aux lecteurs Parquet.
        .config("spark.sql.session.timeZone", "UTC")
        # Volumes modestes : 200 partitions de shuffle (défaut) ralentiraient inutilement.
        .config("spark.sql.shuffle.partitions", "4")
        # INT96 reste le format de timestamp Parquet le plus compatible avec Hive.
        .config("spark.sql.parquet.outputTimestampType", "INT96")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
