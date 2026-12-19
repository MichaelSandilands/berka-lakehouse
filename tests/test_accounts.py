"""Tests for berka_lakehouse.accounts."""

from pyspark.sql import SparkSession
from pyspark.testing import assertDataFrameEqual

from berka_lakehouse.accounts import with_frequency_label

ACCOUNTS = "account_id INT, district_id INT, frequency STRING, date INT"
LABELLED = ACCOUNTS + ", frequency_label STRING"


def test_with_frequency_label_translates_each_code(spark: SparkSession) -> None:
    accounts = spark.createDataFrame(
        [
            (576, 55, "POPLATEK MESICNE", 930101),
            (2087, 7, "POPLATEK TYDNE", 930108),
            (1539, 1, "POPLATEK PO OBRATU", 930103),
        ],
        ACCOUNTS,
    )
    expected = spark.createDataFrame(
        [
            (576, 55, "POPLATEK MESICNE", 930101, "monthly"),
            (2087, 7, "POPLATEK TYDNE", 930108, "weekly"),
            (1539, 1, "POPLATEK PO OBRATU", 930103, "after transaction"),
        ],
        LABELLED,
    )

    assertDataFrameEqual(with_frequency_label(accounts), expected)


def test_with_frequency_label_leaves_unknown_codes_empty(spark: SparkSession) -> None:
    accounts = spark.createDataFrame([(1, 1, "POPLATEK ROCNE", 930101)], ACCOUNTS)
    expected = spark.createDataFrame([(1, 1, "POPLATEK ROCNE", 930101, None)], LABELLED)

    assertDataFrameEqual(with_frequency_label(accounts), expected)
