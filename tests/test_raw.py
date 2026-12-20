"""Tests for berka_lakehouse.raw."""

from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from berka_lakehouse.raw import TRANS_SCHEMA, read_berka

HEADER = (
    '"trans_id";"account_id";"date";"type";"operation";'
    '"amount";"balance";"k_symbol";"bank";"account"\n'
)


def write_trans(folder: Path, row: str) -> str:
    path = folder / "trans.asc"
    path.write_text(HEADER + row + "\n")
    return str(path)


def test_read_berka_applies_the_schema(spark: SparkSession, tmp_path: Path) -> None:
    path = write_trans(
        tmp_path, '171812;576;930101;"PRIJEM";"VKLAD";900.00;900.00;"";;'
    )

    trans = read_berka(spark, path, TRANS_SCHEMA)

    assert trans.schema.simpleString() == (
        "struct<trans_id:int,account_id:int,date:string,type:string,operation:string,"
        "amount:decimal(15,2),balance:decimal(15,2),k_symbol:string,bank:string,account:string>"
    )
    row = trans.first()
    assert row is not None
    assert row.amount == Decimal("900.00")
    assert row.date == "930101"


def test_read_berka_stops_at_a_malformed_row(
    spark: SparkSession, tmp_path: Path
) -> None:
    path = write_trans(
        tmp_path, '171812;576;930101;"PRIJEM";"VKLAD";9OO.00;900.00;"";;'
    )

    with pytest.raises(Exception, match="MALFORMED_RECORD_IN_PARSING"):
        read_berka(spark, path, TRANS_SCHEMA).collect()
