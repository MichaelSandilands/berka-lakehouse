"""Change Delta tables safely: undo a bad change, and upsert without needless rewrites."""

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def restore_before(spark: SparkSession, path: str, bad_version: int) -> DataFrame:
    """Put a table back as it was just before a bad version. History keeps the bad version."""
    if bad_version < 1:
        raise ValueError("there is nothing before version 0: it created the table")
    return DeltaTable.forPath(spark, path).restoreToVersion(bad_version - 1)


# The columns an upsert compares. account_id is the key, so it is never updated.
ACCOUNT_VALUES = ("district_id", "frequency", "date")


def upsert_accounts(spark: SparkSession, path: str, changes: DataFrame) -> DataFrame:
    """Insert new accounts and update changed ones. Rows that already match are left alone.

    Returns MERGE's counts: num_affected_rows, num_updated_rows, num_deleted_rows and
    num_inserted_rows.
    """
    # <=> is equality that treats two NULLs as equal, so a value becoming NULL is a change.
    changed = " OR ".join(f"NOT (t.{c} <=> c.{c})" for c in ACCOUNT_VALUES)
    return (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(changes.alias("c"), "t.account_id = c.account_id")
        .whenMatchedUpdateAll(condition=changed)
        .whenNotMatchedInsertAll()
        .execute()
    )
