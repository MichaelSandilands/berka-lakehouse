"""Change Delta tables safely: undo a bad change, and upsert without needless rewrites."""

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def restore_before(spark: SparkSession, path: str, bad_version: int) -> DataFrame:
    """Put a table back as it was just before a bad version. History keeps the bad version."""
    if bad_version < 1:
        raise ValueError("there is nothing before version 0: it created the table")
    return DeltaTable.forPath(spark, path).restoreToVersion(bad_version - 1)
