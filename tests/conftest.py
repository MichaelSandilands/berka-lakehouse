"""Fixtures shared by every test."""

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from berka_lakehouse.local import with_delta


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    """Start one small local Spark session, with Delta Lake, for the whole test run.

    Tables made with saveAsTable or toTable go in a temporary folder, never the project.
    """
    warehouse = tmp_path_factory.mktemp("warehouse")
    session = with_delta(
        SparkSession.builder.master("local[1]")
        .appName("berka-lakehouse-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", str(warehouse))
        # Delta reads its log with 50 tasks by default; tiny test tables need one.
        .config("spark.databricks.delta.snapshotPartitions", "1")
    ).getOrCreate()
    yield session
    session.stop()
