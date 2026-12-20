"""Tests for restore_before."""

from pathlib import Path

import pytest
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.testing import assertDataFrameEqual

from berka_lakehouse.raw import ACCOUNT_SCHEMA
from berka_lakehouse.tables import restore_before

ACCOUNTS = [
    (576, 55, "POPLATEK MESICNE", "930101"),
    (704, 55, "POPLATEK MESICNE", "930101"),
]


def make_table(spark: SparkSession, folder: Path) -> str:
    path = str(folder / "account")
    spark.createDataFrame(ACCOUNTS, ACCOUNT_SCHEMA).write.format("delta").save(path)
    return path


def test_restore_before_undoes_a_bad_update(
    spark: SparkSession, tmp_path: Path
) -> None:
    path = make_table(spark, tmp_path)
    # The bad update: no condition, so every account changes. It becomes version 1.
    DeltaTable.forPath(spark, path).update(set={"frequency": "'POPLATEK TYDNE'"})

    restore_before(spark, path, bad_version=1)

    expected = spark.createDataFrame(ACCOUNTS, ACCOUNT_SCHEMA)
    assertDataFrameEqual(spark.read.format("delta").load(path), expected)
    last = DeltaTable.forPath(spark, path).history(1).first()
    assert last is not None
    assert (last.version, last.operation) == (2, "RESTORE")


def test_restore_before_refuses_version_0(spark: SparkSession, tmp_path: Path) -> None:
    path = make_table(spark, tmp_path)

    with pytest.raises(ValueError, match="nothing before version 0"):
        restore_before(spark, path, bad_version=0)
