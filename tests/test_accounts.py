"""Tests for berka_lakehouse.accounts."""

from pyspark.sql import SparkSession
from pyspark.testing import assertDataFrameEqual

from berka_lakehouse.accounts import accounts_per_district, with_frequency_label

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


def test_accounts_per_district_counts_each_district(spark: SparkSession) -> None:
    accounts = spark.createDataFrame(
        [
            (576, 55, "POPLATEK MESICNE", 930101),
            (704, 55, "POPLATEK MESICNE", 930101),
            (2087, 7, "POPLATEK TYDNE", 930108),
        ],
        ACCOUNTS,
    )
    expected = spark.createDataFrame(
        [(55, 2), (7, 1)], "district_id INT, accounts BIGINT"
    )

    assertDataFrameEqual(accounts_per_district(accounts), expected)
