import shutil
import pytest

from lambda_arch.config import Settings


@pytest.fixture
def settings(tmp_path):
    return Settings(
        kafka_bootstrap="localhost:29092", data_dir=tmp_path, spark_master="local[2]",
        window_duration="1 minute", watermark="1 minute", speed_trigger="5 seconds",
        archive_trigger="30 seconds", starting_offsets="earliest",
    )


@pytest.fixture(scope="session")
def spark():
    """SparkSession locale sans connecteurs : les tests couvrent la logique
    d'agrégation, pas le transport Kafka ni le format Avro."""
    if shutil.which("java") is None:
        pytest.skip("Java est requis pour les tests Spark")
    pyspark = pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]").appName("tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
