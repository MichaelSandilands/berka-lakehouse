"""Spark with Delta Lake on your own machine. Databricks starts its own session."""

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def with_delta(builder: SparkSession.Builder) -> SparkSession.Builder:
    """Add Delta Lake to a session builder: its SQL commands, its catalog and its Java code.

    The first session downloads Delta's Java libraries from Maven Central into ~/.ivy2.5.2.
    Later sessions use that copy.
    """
    builder = builder.config(
        "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
    ).config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
    return configure_spark_with_delta_pip(builder)
