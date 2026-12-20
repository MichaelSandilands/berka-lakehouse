"""Tests for with_running_balance."""

from datetime import date
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.testing import assertDataFrameEqual

from berka_lakehouse.trans import with_running_balance

TRANS = "trans_id INT, account_id INT, trans_date DATE, direction STRING, amount DECIMAL(15,2)"
RUNNING = TRANS + ", running_balance DECIMAL(25,2)"


def test_with_running_balance_signs_amounts_per_account(spark: SparkSession) -> None:
    trans = spark.createDataFrame(
        [
            (3, 576, date(1993, 1, 31), "credit", Decimal("20.10")),
            (1, 576, date(1993, 1, 1), "credit", Decimal("900.00")),
            (2, 576, date(1993, 1, 11), "debit", Decimal("100.00")),
            (7, 704, date(1993, 1, 1), "credit", Decimal("500.00")),
        ],
        TRANS,
    )
    expected = spark.createDataFrame(
        [
            (1, 576, date(1993, 1, 1), "credit", Decimal("900.00"), Decimal("900.00")),
            (2, 576, date(1993, 1, 11), "debit", Decimal("100.00"), Decimal("800.00")),
            (3, 576, date(1993, 1, 31), "credit", Decimal("20.10"), Decimal("820.10")),
            (7, 704, date(1993, 1, 1), "credit", Decimal("500.00"), Decimal("500.00")),
        ],
        RUNNING,
    )

    assertDataFrameEqual(with_running_balance(trans), expected)


def test_with_running_balance_orders_one_day_by_trans_id(spark: SparkSession) -> None:
    trans = spark.createDataFrame(
        [
            (5, 1, date(1995, 8, 31), "debit", Decimal("14.60")),
            (4, 1, date(1995, 8, 31), "credit", Decimal("37.20")),
            (3, 1, date(1995, 8, 1), "credit", Decimal("100.00")),
        ],
        TRANS,
    )
    expected = spark.createDataFrame(
        [
            (3, 1, date(1995, 8, 1), "credit", Decimal("100.00"), Decimal("100.00")),
            (4, 1, date(1995, 8, 31), "credit", Decimal("37.20"), Decimal("137.20")),
            (5, 1, date(1995, 8, 31), "debit", Decimal("14.60"), Decimal("122.60")),
        ],
        RUNNING,
    )

    assertDataFrameEqual(with_running_balance(trans), expected)
