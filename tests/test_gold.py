"""Tests for berka_lakehouse.gold."""

import datetime as dt
from collections.abc import Sequence
from decimal import Decimal
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from berka_lakehouse.build import SILVER_TABLES
from berka_lakehouse.gold import (
    build_gold,
    gold_loan_book,
    gold_loan_portfolio,
    gold_monthly_volumes,
)

JAN_1993 = dt.date(1993, 1, 1)

DISTRICTS = [
    (
        1,
        "Hl.m. Praha",
        "Prague",
        1204953,
        12541,
        Decimal("0.29"),
        Decimal("0.43"),
        85677,
        99107,
    ),
    (
        2,
        "Benesov",
        "central Bohemia",
        88884,
        8507,
        Decimal("1.67"),
        Decimal("1.85"),
        2159,
        2674,
    ),
]


def silver(
    spark: SparkSession, name: str, rows: Sequence[tuple[Any, ...]]
) -> DataFrame:
    """Rows as a silver table holds them, without the lineage columns gold doesn't use."""
    return spark.createDataFrame(rows, SILVER_TABLES[name])


def loan(
    loan_id: int, account_id: int, status: str, amount: str = "1000.00"
) -> tuple[Any, ...]:
    """A 10-month loan granted in January 1993."""
    return (
        loan_id,
        account_id,
        JAN_1993,
        Decimal(amount),
        10,
        Decimal(amount) / 10,
        status,
    )


def test_loan_book_has_one_row_per_loan_with_its_owner(spark: SparkSession) -> None:
    book = gold_loan_book(
        silver(spark, "loan", [loan(1000, 10, "running, on track")]),
        silver(spark, "account", [(10, 1, "monthly", JAN_1993)]),
        silver(spark, "disp", [(1, 100, 10, "owner"), (2, 101, 10, "authorised user")]),
        silver(
            spark,
            "client",
            [
                (100, "female", dt.date(1960, 1, 2), 1),
                (101, "male", dt.date(1955, 7, 8), 1),
            ],
        ),
        silver(spark, "district", DISTRICTS),
    )

    rows = book.collect()
    assert len(rows) == 1
    assert (rows[0].loan_id, rows[0].region, rows[0].gender, rows[0].birth_date) == (
        1000,
        "Prague",
        "female",
        dt.date(1960, 1, 2),
    )
    assert book.columns == [
        "loan_id",
        "account_id",
        "granted_on",
        "amount",
        "duration_months",
        "loan_status",
        "district_name",
        "region",
        "birth_date",
        "gender",
    ]


def test_loan_book_takes_the_region_from_the_account_not_the_owner(
    spark: SparkSession,
) -> None:
    book = gold_loan_book(
        silver(spark, "loan", [loan(1000, 10, "running, on track")]),
        silver(spark, "account", [(10, 1, "monthly", JAN_1993)]),
        silver(spark, "disp", [(1, 100, 10, "owner")]),
        silver(spark, "client", [(100, "male", dt.date(1970, 3, 4), 2)]),
        silver(spark, "district", DISTRICTS),
    )

    assert [r.district_name for r in book.collect()] == ["Hl.m. Praha"]


def test_portfolio_counts_loans_money_and_bad_loans_per_district(
    spark: SparkSession,
) -> None:
    portfolio = gold_loan_portfolio(
        silver(
            spark,
            "loan",
            [
                loan(1, 10, "finished, paid", "1000.00"),
                loan(2, 10, "finished, not paid", "2000.00"),
                loan(3, 11, "running, in debt", "3000.00"),
            ],
        ),
        silver(
            spark,
            "account",
            [(10, 1, "monthly", JAN_1993), (11, 1, "weekly", JAN_1993)],
        ),
        silver(spark, "district", DISTRICTS),
    )

    rows = portfolio.collect()
    assert [
        (r.district_name, r.loans, r.amount, r.bad_loans, r.bad_loan_share)
        for r in rows
    ] == [("Hl.m. Praha", 3, Decimal("6000.00"), 2, Decimal("0.6667"))]


def test_portfolio_leaves_out_districts_without_loans(spark: SparkSession) -> None:
    portfolio = gold_loan_portfolio(
        silver(spark, "loan", [loan(1, 10, "finished, paid")]),
        silver(
            spark,
            "account",
            [(10, 1, "monthly", JAN_1993), (11, 2, "monthly", JAN_1993)],
        ),
        silver(spark, "district", DISTRICTS),
    )

    assert [r.district_id for r in portfolio.collect()] == [1]


def test_monthly_volumes_count_and_total_each_month_and_direction(
    spark: SparkSession,
) -> None:
    def trans(
        trans_id: int, day: dt.date, direction: str, amount: str
    ) -> tuple[Any, ...]:
        return (
            trans_id,
            10,
            day,
            direction,
            None,
            Decimal(amount),
            Decimal("0.00"),
            None,
            None,
            None,
        )

    volumes = gold_monthly_volumes(
        silver(
            spark,
            "trans",
            [
                trans(1, dt.date(1993, 1, 5), "credit", "100.00"),
                trans(2, dt.date(1993, 1, 20), "credit", "50.00"),
                trans(3, dt.date(1993, 1, 7), "debit", "30.00"),
                trans(4, dt.date(1993, 2, 1), "debit", "10.00"),
            ],
        )
    )

    rows = volumes.orderBy("month", "direction").collect()
    assert [(r.month, r.direction, r.transactions, r.amount) for r in rows] == [
        (JAN_1993, "credit", 2, Decimal("150.00")),
        (JAN_1993, "debit", 1, Decimal("30.00")),
        (dt.date(1993, 2, 1), "debit", 1, Decimal("10.00")),
    ]


def test_build_gold_twice_keeps_one_copy_and_the_declared_tables(
    spark: SparkSession,
) -> None:
    spark.sql("CREATE DATABASE IF NOT EXISTS test_gold_silver")
    spark.sql("CREATE DATABASE IF NOT EXISTS test_gold")
    silver_rows: dict[str, list[tuple[Any, ...]]] = {
        "loan": [loan(1000, 10, "running, in debt")],
        "account": [(10, 1, "monthly", JAN_1993)],
        "disp": [(1, 100, 10, "owner")],
        "client": [(100, "female", dt.date(1960, 1, 2), 1)],
        "district": DISTRICTS,
        "trans": [
            (
                1,
                10,
                dt.date(1993, 1, 5),
                "credit",
                None,
                Decimal("100.00"),
                Decimal("100.00"),
                None,
                None,
                None,
            )
        ],
    }
    for name, rows in silver_rows.items():
        silver(spark, name, rows).write.mode("overwrite").saveAsTable(
            f"test_gold_silver.{name}"
        )

    build_gold(spark, "test_gold_silver", "test_gold")
    counts = build_gold(spark, "test_gold_silver", "test_gold")

    assert counts == {"loan_book": 1, "loan_portfolio": 1, "monthly_volumes": 1}
    assert not spark.table("test_gold.loan_book").schema["birth_date"].nullable
    comments = {
        r.col_name: r.comment
        for r in spark.sql("DESCRIBE TABLE test_gold.loan_book").collect()
    }
    assert comments["birth_date"] == "Personal data: the account owner's birth date"
