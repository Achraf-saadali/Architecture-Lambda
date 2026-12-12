"""Recalcul exact de la vue batch Online Retail depuis le master Avro."""
from __future__ import annotations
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
from lambda_arch.datasets import RETAIL
log = logging.getLogger("batch_layer")

def read_master_dataset(spark: SparkSession, settings: Settings) -> DataFrame:
    return spark.read.format("avro").load(str(settings.raw_dir()))

def compute_cutoff(events: DataFrame) -> datetime | None:
    latest = events.agg(F.max("event_time")).first()[0]
    return None if latest is None else latest.replace(second=0, microsecond=0)

def hourly_rollup(minute_view: DataFrame) -> DataFrame:
    return minute_view.groupBy(F.date_trunc("hour", "window_start").alias("hour_start"), RETAIL.dimension).agg(*[F.sum(m).alias(m) for m in RETAIL.measure_names])

def write_view(df: DataFrame, final_dir) -> None:
    tmp = final_dir.with_name(final_dir.name + ".tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    df.coalesce(1).write.mode("overwrite").parquet(str(tmp))
    publish_directory(tmp, final_dir)

def process(spark: SparkSession, settings: Settings, events: DataFrame) -> dict:
    events = events.dropDuplicates(["event_id"]).cache()
    cutoff = compute_cutoff(events)
    if cutoff is None:
        raise SystemExit("Master dataset vide : démarrez le producteur.")
    complete = events.where(F.col("event_time") < F.lit(cutoff))
    minute_view = windowed_aggregate(complete, RETAIL, settings.window_duration).cache()
    raw_complete = complete.count()
    in_view = minute_view.agg(F.sum("events")).first()[0] or 0
    if raw_complete != in_view:
        raise SystemExit(f"Réconciliation en échec : {raw_complete} événements bruts, {in_view} dans la vue.")
    minute_rows, raw_total = minute_view.count(), events.count()
    write_view(minute_view, settings.batch_minute_dir())
    write_view(hourly_rollup(minute_view), settings.batch_hourly_dir())
    schema = StructType([StructField("cutoff", TimestampType(), False), StructField("run_at", TimestampType(), False), StructField("raw_events", LongType(), False), StructField("minute_rows", LongType(), False)])
    watermark = spark.createDataFrame([(cutoff.replace(tzinfo=timezone.utc), datetime.now(timezone.utc), int(raw_total), int(minute_rows))], schema)
    write_view(watermark, settings.watermark_dir())
    log.info("retail : %d événements, %d fenêtres, cutoff=%s", raw_complete, minute_rows, cutoff)
    return {"cutoff": cutoff, "raw_events": raw_total, "minute_rows": minute_rows}

def run() -> None:
    settings = Settings.from_env()
    spark = build_spark("lambda-batch-retail", settings)
    process(spark, settings, read_master_dataset(spark, settings))
    spark.stop()

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    run()
