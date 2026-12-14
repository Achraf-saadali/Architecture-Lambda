"""Exact recomputation of the Online Retail batch view from the Avro master."""
from __future__ import annotations

import logging
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path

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
    """Read all archived Avro event files from the master dataset directory."""
    raw_dir = settings.raw_dir()
    if not raw_dir.exists() or not any(raw_dir.glob("*.avro")):
        raise FileNotFoundError(f"No Avro master-dataset files found in {raw_dir}")
    return spark.read.format("avro").load(str(raw_dir))


def compute_cutoff(events: DataFrame, window_duration: str = "1 minute") -> datetime | None:
    """Return the start of the latest event-time window.

    Only windows strictly before this boundary are complete candidates for the
    batch layer. Events at or after the boundary remain served by the speed
    layer. This avoids publishing a partially populated current window.
    """
    latest = events.agg(F.max("event_time").alias("latest")).first()["latest"]
    if latest is None:
        return None

    # Event time is normalized to UTC by the shared Spark session. Derive the
    # boundary from Spark's window function so non-minute durations also work.
    row = (
        events.select(F.window(F.col("event_time"), window_duration).alias("w"))
        .agg(F.max(F.col("w.start")).alias("window_start"))
        .first()
    )
    if row["window_start"] is None:
        return None
    return row["window_start"].replace(tzinfo=timezone.utc) + _duration(window_duration)


def _duration(value: str) -> timedelta:
    """Parse the simple Spark durations used by this project (e.g. '1 minute')."""
    parts = value.strip().lower().split()
    if len(parts) != 2:
        raise ValueError(f"Unsupported window duration: {value!r}")
    amount = int(parts[0])
    unit = parts[1].rstrip("s")
    factors = {
        "second": timedelta(seconds=amount),
        "minute": timedelta(minutes=amount),
        "hour": timedelta(hours=amount),
        "day": timedelta(days=amount),
    }
    if unit not in factors or amount <= 0:
        raise ValueError(f"Unsupported window duration: {value!r}")
    return factors[unit]


def hourly_rollup(minute_view: DataFrame) -> DataFrame:
    """Aggregate minute facts to hour/country additive facts."""
    return minute_view.groupBy(
        F.date_trunc("hour", "window_start").alias("hour_start"),
        RETAIL.dimension,
    ).agg(*[F.sum(m).alias(m) for m in RETAIL.measure_names])


def write_view(df: DataFrame, final_dir: Path) -> None:
    """Write a complete view to a sibling temporary directory then publish it."""
    tmp = final_dir.with_name(final_dir.name + ".tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    try:
        df.write.mode("overwrite").parquet(str(tmp))
        publish_directory(tmp, final_dir)
    except Exception:
        shutil.rmtree(tmp, ignore_errors=True)
        raise


def _assert_required_columns(events: DataFrame) -> None:
    required = {
        "event_id", "event_time", RETAIL.dimension,
        "quantity", "unit_price",
    }
    missing = required.difference(events.columns)
    if missing:
        raise ValueError(f"Master dataset is missing columns: {sorted(missing)}")


def process(spark: SparkSession, settings: Settings, events: DataFrame) -> dict:
    """Recompute complete event-time windows and publish their watermark."""
    _assert_required_columns(events)

    # Reject invalid records rather than silently excluding them from totals.
    invalid = events.where(
        F.col("event_id").isNull()
        | F.col("event_time").isNull()
        | F.col(RETAIL.dimension).isNull()
        | F.col("quantity").isNull()
        | F.col("unit_price").isNull()
    )
    invalid_count = invalid.count()
    if invalid_count:
        raise ValueError(f"Master dataset contains {invalid_count} invalid events")

    events = events.dropDuplicates(["event_id"]).cache()
    try:
        cutoff = compute_cutoff(events, settings.window_duration)
        if cutoff is None:
            raise ValueError("Master dataset contains no valid events")

        complete = events.where(F.col("event_time") < F.lit(cutoff))
        minute_view = windowed_aggregate(complete, RETAIL, settings.window_duration).cache()
        try:
            raw_complete = complete.count()
            in_view = minute_view.agg(F.coalesce(F.sum("events"), F.lit(0))).first()[0]
            if raw_complete != int(in_view):
                raise ValueError(
                    f"Event reconciliation failed: {raw_complete} raw events, {in_view} in minute view"
                )

            minute_rows = minute_view.count()
            raw_total = events.count()
            hourly_view = hourly_rollup(minute_view)

            # Validate the additive totals before publishing either view.
            hourly_total = hourly_view.agg(
                F.coalesce(F.sum("events"), F.lit(0)),
                F.coalesce(F.sum("units"), F.lit(0)),
                F.coalesce(F.sum("revenue"), F.lit(0.0)),
                F.coalesce(F.sum("cancelled_events"), F.lit(0)),
            ).first()
            minute_total = minute_view.agg(
                F.coalesce(F.sum("events"), F.lit(0)),
                F.coalesce(F.sum("units"), F.lit(0)),
                F.coalesce(F.sum("revenue"), F.lit(0.0)),
                F.coalesce(F.sum("cancelled_events"), F.lit(0)),
            ).first()
            if any(a != b for a, b in zip(hourly_total, minute_total)):
                raise ValueError("Hourly/minute aggregate reconciliation failed")

            write_view(minute_view, settings.batch_minute_dir())
            write_view(hourly_view, settings.batch_hourly_dir())

            schema = StructType([
                StructField("cutoff", TimestampType(), False),
                StructField("run_at", TimestampType(), False),
                StructField("raw_events", LongType(), False),
                StructField("minute_rows", LongType(), False),
            ])
            watermark = spark.createDataFrame(
                [(
                    cutoff.replace(tzinfo=None),
                    datetime.now(timezone.utc).replace(tzinfo=None),
                    int(raw_total),
                    int(minute_rows),
                )],
                schema,
            )
            write_view(watermark, settings.watermark_dir())
            log.info(
                "Retail batch: %d complete events, %d windows, cutoff=%s",
                raw_complete, minute_rows, cutoff,
            )
            return {"cutoff": cutoff, "raw_events": raw_total, "minute_rows": minute_rows}
        finally:
            minute_view.unpersist()
    finally:
        events.unpersist()


def run() -> None:
    settings = Settings.from_env()
    spark = build_spark("lambda-batch-retail", settings)
    try:
        process(spark, settings, read_master_dataset(spark, settings))
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    run()
