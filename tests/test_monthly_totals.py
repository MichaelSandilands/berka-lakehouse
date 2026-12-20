"""Tests for monthly_totals."""

from datetime import date
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.testing import assertDataFrameEqual

from berka_lakehouse.trans import monthly_totals

TRANS = "trans_date DATE, direction STRING, amount DECIMAL(15,2)"
TOTALS = "month DATE, money_in DECIMAL(25,2), money_out DECIMAL(25,2)"


def test_monthly_totals_adds_money_in_and_out_per_month(spark: SparkSession) -> None:
    trans = spark.createDataFrame(
        [
            (date(1993, 1, 1), "credit", Decimal("900.00")),
            (date(1993, 1, 31), "credit", Decimal("20.10")),
            (date(1993, 1, 15), "debit", Decimal("100.00")),
            (date(1993, 2, 11), "debit", Decimal("50.00")),
        ],
        TRANS,
    )
    expected = spark.createDataFrame(
        [
            (date(1993, 1, 1), Decimal("920.10"), Decimal("100.00")),
            (date(1993, 2, 1), Decimal("0.00"), Decimal("50.00")),
        ],
        TOTALS,
    )

    assertDataFrameEqual(monthly_totals(trans), expected)
