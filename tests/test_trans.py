"""Tests for berka_lakehouse.trans."""

from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.testing import assertDataFrameEqual

from berka_lakehouse.raw import TRANS_SCHEMA, read_berka
from berka_lakehouse.trans import clean_trans

HEADER = (
    '"trans_id";"account_id";"date";"type";"operation";'
    '"amount";"balance";"k_symbol";"bank";"account"\n'
)
RAW_LINES = [
    '171812;576;930101;"PRIJEM";"VKLAD";900.00;900.00;"";;',
    '3549613;576;930131;"PRIJEM";"";20.10;7127.10;"UROK";;',
    '144918;485;930326;"VYBER";"VYBER";5166.00;88602.90;"";;',
    '144776;485;930306;"VYDAJ";"PREVOD NA UCET";1591.00;49952.90;" ";"WX";"56978738"',
    '171889;576;930513;"VYDAJ";"PREVOD NA UCET";3662.00;25581.90;"SIPO";"OP";"71033382"',
]


def read_raw(spark: SparkSession, folder: Path) -> DataFrame:
    path = folder / "trans.asc"
    path.write_text(HEADER + "\n".join(RAW_LINES) + "\n")
    return read_berka(spark, str(path), TRANS_SCHEMA)


def test_clean_trans_has_the_clean_columns(spark: SparkSession, tmp_path: Path) -> None:
    trans = clean_trans(read_raw(spark, tmp_path))

    assert trans.schema.simpleString() == (
        "struct<trans_id:int,account_id:int,trans_date:date,direction:string,"
        "operation:string,amount:decimal(15,2),balance_after:decimal(15,2),"
        "k_symbol:string,partner_bank:string,partner_account:string>"
    )


def test_clean_trans_applies_phase_1_rules(spark: SparkSession, tmp_path: Path) -> None:
    trans = clean_trans(read_raw(spark, tmp_path))
    expected = spark.createDataFrame(
        [
            (171812, date(1993, 1, 1), "credit", None, None),
            (3549613, date(1993, 1, 31), "credit", "UROK", None),
            (144918, date(1993, 3, 26), "debit", None, None),
            (144776, date(1993, 3, 6), "debit", None, "WX"),
            (171889, date(1993, 5, 13), "debit", "SIPO", "OP"),
        ],
        "trans_id INT, trans_date DATE, direction STRING, k_symbol STRING, partner_bank STRING",
    )

    assertDataFrameEqual(
        trans.select("trans_id", "trans_date", "direction", "k_symbol", "partner_bank"),
        expected,
    )
