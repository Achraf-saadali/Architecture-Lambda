"""Speed layer et archivage Avro pour le topic Online Retail."""
from __future__ import annotations
import logging
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.avro.functions import from_avro
from lambda_arch.common.aggregation import windowed_aggregate
from lambda_arch.common.spark import build_spark
from lambda_arch.config import Settings
from lambda_arch.datasets import RETAIL
log = logging.getLogger("speed_layer")

def read_events(spark: SparkSession, settings: Settings) -> DataFrame:
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", settings.kafka_bootstrap).option("subscribe", RETAIL.topic).option("startingOffsets", settings.starting_offsets).option("failOnDataLoss", "false").load())
    return raw.select(from_avro(F.col("value"), RETAIL.avro_schema(), {"mode": "PERMISSIVE"}).alias("e")).select("e.*").where(F.col("event_id").isNotNull())

def start_speed_query(spark: SparkSession, settings: Settings):
    events = read_events(spark, settings)
    windowed = windowed_aggregate(events.withWatermark("event_time", settings.watermark), RETAIL, settings.window_duration)
    target = str(settings.speed_minute_dir())
    def write_micro_batch(batch_df: DataFrame, micro_batch_id: int) -> None:
        if batch_df.isEmpty(): return
        batch_df.withColumn("updated_at", F.current_timestamp()).withColumn("micro_batch_id", F.lit(micro_batch_id).cast("long")).coalesce(1).write.mode("append").parquet(target)
    return (windowed.writeStream.queryName("speed_retail").outputMode("update").foreachBatch(write_micro_batch).option("checkpointLocation", str(settings.checkpoint_dir("speed_retail"))).trigger(processingTime=settings.speed_trigger).start())

def start_archive_query(spark: SparkSession, settings: Settings):
    return (read_events(spark, settings).writeStream.queryName("archive_retail").format("avro").option("avroSchema", RETAIL.avro_schema()).option("path", str(settings.raw_dir())).option("checkpointLocation", str(settings.checkpoint_dir("archive_retail"))).outputMode("append").trigger(processingTime=settings.archive_trigger).start())

def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    settings = Settings.from_env(); spark = build_spark("lambda-speed-layer", settings, kafka=True)
    start_speed_query(spark, settings); start_archive_query(spark, settings)
    log.info("Requêtes retail démarrées sur %s avec un trigger de %s", RETAIL.topic, settings.speed_trigger)
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()
