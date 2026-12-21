"""Tests for berka_lakehouse.silver."""

import datetime as dt
from collections.abc import Sequence
from decimal import Decimal

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from berka_lakehouse.bronze import BRONZE_COLUMNS, string_schema
from berka_lakehouse.silver import (
    berka_date,
    latest_per_key,
    silver_account,
    silver_client,
    silver_loan,
    silver_trans,
)

# A row as bronze holds it: every value text, or NULL where the file had nothing.
BronzeRow = tuple[str | None, ...]

# Real first rows of Berka's files.
FIRST_ROWS: dict[str, list[BronzeRow]] = {
    "account": [("576", "55", "POPLATEK MESICNE", "930101")],
    "client": [("1", "706213", "18")],
    "disp": [("1", "1", "1", "OWNER")],
    "district": [
        ("1", "Hl.m. Praha", "Prague", "1204953", "0", "0", "0", "1", "1", "100.0")
        + ("12541", "0.29", "0.43", "167", "85677", "99107")
    ],
    "loan": [("5314", "1787", "930705", "96396", "12", "8033.00", "B")],
    "trans": [
        (
            "695247",
            "2378",
            "930101",
            "PRIJEM",
            "VKLAD",
            "700.00",
            "700.00",
            "",
            None,
            None,
        )
    ],
}


def bronze(
    spark: SparkSession,
    name: str,
    rows: Sequence[BronzeRow],
    loaded_at: str = "2026-12-20 10:00:00",
) -> DataFrame:
    """Rows as a bronze table holds them, with the two lineage columns silver keeps."""
    df = spark.createDataFrame(rows, string_schema(BRONZE_COLUMNS[name]))
    return df.select(
        "*",
        F.lit(f"/Volumes/berka/landing/files/{name}.asc").alias("_source_file"),
        F.to_timestamp(F.lit(loaded_at)).alias("_loaded_at"),
    )


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("930101", dt.date(1993, 1, 1)),
        ("981231", dt.date(1998, 12, 31)),
        ("93XX01", None),
    ],
)
def test_berka_date_reads_yymmdd_in_the_1900s(
    spark: SparkSession, text: str, expected: dt.date | None
) -> None:
    row = (
        spark.createDataFrame([(text,)], "date STRING")
        .select(berka_date("date"))
        .first()
    )

    assert row is not None
    assert row[0] == expected


def test_silver_client_decodes_the_birth_number(spark: SparkSession) -> None:
    rows: list[BronzeRow] = [
        ("1", "706213", "18"),
        ("2", "450204", "1"),
        ("3", "70XX13", "1"),
    ]

    result = silver_client(bronze(spark, "client", rows)).orderBy("client_id").collect()

    assert [(r.client_id, r.gender, r.birth_date) for r in result] == [
        (1, "female", dt.date(1970, 12, 13)),
        (2, "male", dt.date(1945, 2, 4)),
        (3, None, None),
    ]
    assert "birth_number" not in result[0].asDict()


def test_silver_loan_types_the_money_and_translates_the_status(
    spark: SparkSession,
) -> None:
    rows = FIRST_ROWS["loan"] + [("9999", "1", "981231", "100", "1", "100.00", "Z")]

    result = silver_loan(bronze(spark, "loan", rows)).orderBy("loan_id").collect()

    first = result[0]
    assert (first.loan_id, first.account_id, first.granted_on) == (
        5314,
        1787,
        dt.date(1993, 7, 5),
    )
    assert (first.amount, first.duration_months, first.monthly_payment) == (
        Decimal("96396.00"),
        12,
        Decimal("8033.00"),
    )
    assert first.loan_status == "finished, not paid"
    assert result[1].loan_status is None


def test_silver_account_translates_the_frequency(spark: SparkSession) -> None:
    row = silver_account(bronze(spark, "account", FIRST_ROWS["account"])).first()

    assert row is not None
    assert (row.account_id, row.frequency, row.opened_on) == (
        576,
        "monthly",
        dt.date(1993, 1, 1),
    )


def test_silver_trans_cleans_and_keeps_lineage(spark: SparkSession) -> None:
    row = silver_trans(bronze(spark, "trans", FIRST_ROWS["trans"])).first()

    assert row is not None
    assert (row.trans_id, row.direction, row.amount, row.k_symbol) == (
        695247,
        "credit",
        Decimal("700.00"),
        None,
    )
    assert row._source_file == "/Volumes/berka/landing/files/trans.asc"


def test_latest_per_key_keeps_the_most_recent_load(spark: SparkSession) -> None:
    first = bronze(spark, "account", FIRST_ROWS["account"], "2026-12-20 10:00:00")
    again = bronze(
        spark,
        "account",
        [("576", "55", "POPLATEK TYDNE", "930101")],
        "2026-12-21 10:00:00",
    )

    result = latest_per_key(
        silver_account(first.unionByName(again)), "account_id"
    ).collect()

    assert [(r.account_id, r.frequency) for r in result] == [(576, "weekly")]
