"""Exact recomputation of the Online Retail batch view from the Avro master."""
from __future__ import annotations

import logging
import shutil
from datetime import datetime, timezone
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
    """Read archived Avro events from the master dataset directory."""
    raw_dir = settings.raw_dir()
    if not raw_dir.exists() or not any(raw_dir.glob("*.avro")):
        raise FileNotFoundError(f"No Avro master-dataset files found in {raw_dir}")
    return spark.read.format("avro").load(str(raw_dir))


def compute_cutoff(events: DataFrame, window_duration: str = "1 minute") -> datetime | None:
    """Return the start of the latest event-time window.

    The latest window is still potentially receiving events, so the batch
    layer only publishes windows strictly before its start. The cutoff is
    derived with Spark's own window expression, keeping it aligned with the
    configured duration instead of assuming every window is one minute.
    """
    row = (
        events.select(F.window(F.col("event_time"), window_duration).alias("w"))
        .agg(F.max(F.col("w.start")).alias("latest_window_start"))
        .first()
    )
    latest_start = row["latest_window_start"]
    if latest_start is None:
        return None
    # Spark session timezone is fixed to UTC in common.spark.build_spark().
    return latest_start.replace(tzinfo=timezone.utc)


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
        # Do not coalesce to a single output file: keep Spark's normal parallelism.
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
    """Recompute complete event-time windows and publish the watermark."""
    _assert_required_columns(events)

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

    # The archive is append-only and may be replayed; event_id makes each
    # archived event count exactly once in the batch recomputation.
    events = events.dropDuplicates(["event_id"]).cache()
    try:
        cutoff = compute_cutoff(events, settings.window_duration)
        if cutoff is None:
            raise ValueError("Master dataset contains no valid events")

        complete = events.where(F.col("event_time") < F.lit(cutoff))
        minute_view = windowed_aggregate(
            complete, RETAIL, settings.window_duration
        ).cache()
        try:
            complete_events = complete.count()
            if complete_events == 0:
                raise ValueError(
                    "No complete event-time windows are available yet; "
                    "wait for the current window to close before publishing batch views"
                )

            in_view = minute_view.agg(
                F.coalesce(F.sum("events"), F.lit(0))
            ).first()[0]
            if complete_events != int(in_view):
                raise ValueError(
                    f"Event reconciliation failed: {complete_events} raw events, "
                    f"{in_view} in minute view"
                )

            minute_rows = minute_view.count()
            raw_total = events.count()
            hourly_view = hourly_rollup(minute_view)

            # Check all additive facts before publishing the batch views.
            measure_exprs = [
                F.coalesce(F.sum(name), F.lit(0)).alias(name)
                for name in RETAIL.measure_names
            ]
            minute_totals = minute_view.agg(*measure_exprs).first().asDict()
            hourly_totals = hourly_view.agg(*measure_exprs).first().asDict()
            for measure in RETAIL.measure_names:
                left, right = minute_totals[measure], hourly_totals[measure]
                if measure == "revenue":
                    left_float = float(left)
                    right_float = float(right)
                    tolerance = max(
                        1e-6,
                        1e-12 * max(abs(left_float), abs(right_float)),
                    )
                    equal = abs(left_float - right_float) <= tolerance
                else:
                    equal = int(left) == int(right)
                if not equal:
                    raise ValueError(
                        f"Hourly/minute aggregate reconciliation failed for {measure}: "
                        f"{left} != {right}"
                    )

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
            # Publish the watermark last: it is the serving layer's boundary
            # between the exact batch data and the speed data.
            write_view(watermark, settings.watermark_dir())

            log.info(
                "Retail batch: %d complete events (%d archived), %d windows, cutoff=%s",
                complete_events, raw_total, minute_rows, cutoff,
            )
            return {
                "cutoff": cutoff,
                "raw_events": raw_total,
                "complete_events": complete_events,
                "minute_rows": minute_rows,
            }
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
