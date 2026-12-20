"""Fixtures shared by every test."""

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from berka_lakehouse.local import with_delta


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """Start one small local Spark session, with Delta Lake, for the whole test run."""
    session = with_delta(
        SparkSession.builder.master("local[1]")
        .appName("berka-lakehouse-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
    ).getOrCreate()
    yield session
    session.stop()
