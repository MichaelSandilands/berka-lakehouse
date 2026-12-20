"""Tests for upsert_accounts."""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.testing import assertDataFrameEqual

from berka_lakehouse.raw import ACCOUNT_SCHEMA
from berka_lakehouse.tables import upsert_accounts

ACCOUNTS = [
    (576, 55, "POPLATEK MESICNE", "930101"),
    (704, 55, "POPLATEK MESICNE", "930101"),
]
CHANGES = [
    (576, 55, "POPLATEK TYDNE", "930101"),  # changed
    (704, 55, "POPLATEK MESICNE", "930101"),  # the same as now
    (99001, 1, "POPLATEK MESICNE", "981231"),  # new
]


def make_table(spark: SparkSession, folder: Path) -> str:
    path = str(folder / "account")
    spark.createDataFrame(ACCOUNTS, ACCOUNT_SCHEMA).write.format("delta").save(path)
    return path


def read(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("delta").load(path)


def test_upsert_inserts_new_rows_and_updates_changed_ones(
    spark: SparkSession, tmp_path: Path
) -> None:
    path = make_table(spark, tmp_path)
    changes = spark.createDataFrame(CHANGES, ACCOUNT_SCHEMA)

    result = upsert_accounts(spark, path, changes).first()

    assert result is not None
    assert (result.num_updated_rows, result.num_inserted_rows) == (1, 1)
    assertDataFrameEqual(read(spark, path), changes)


def test_upsert_twice_changes_nothing_the_second_time(
    spark: SparkSession, tmp_path: Path
) -> None:
    path = make_table(spark, tmp_path)
    changes = spark.createDataFrame(CHANGES, ACCOUNT_SCHEMA)
    upsert_accounts(spark, path, changes)

    result = upsert_accounts(spark, path, changes).first()

    assert result is not None
    assert (result.num_updated_rows, result.num_inserted_rows) == (0, 0)
    assertDataFrameEqual(read(spark, path), changes)


def test_upsert_sees_a_value_becoming_null(spark: SparkSession, tmp_path: Path) -> None:
    path = make_table(spark, tmp_path)
    changes = spark.createDataFrame([(704, 55, None, "930101")], ACCOUNT_SCHEMA)

    result = upsert_accounts(spark, path, changes).first()

    assert result is not None
    assert result.num_updated_rows == 1
