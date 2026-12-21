"""Tests for build_silver: silver tables, their rules, and quarantine."""

from collections.abc import Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from berka_lakehouse.bronze import BRONZE_COLUMNS, string_schema
from berka_lakehouse.build import build_silver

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


def test_build_silver_twice_keeps_tables_rules_and_quarantine(
    spark: SparkSession,
) -> None:
    spark.sql("CREATE DATABASE IF NOT EXISTS test_bronze")
    spark.sql("CREATE DATABASE IF NOT EXISTS test_silver")
    for name, rows in FIRST_ROWS.items():
        if name == "loan":
            rows = rows + [("9998", "1", "981231", "-5", "1", "-5.00", "A")]
        table = f"test_bronze.`{name}`"
        bronze(spark, name, rows).write.mode("overwrite").saveAsTable(table)

    build_silver(spark, "test_bronze", "test_silver")
    report = build_silver(spark, "test_bronze", "test_silver")

    assert report["loan"]["amount_positive"] == 1
    assert report["district"]["unemployment_95_known"] == 0
    assert spark.table("test_silver.loan").count() == 1
    quarantined = spark.table("test_silver.loan_quarantine").collect()
    assert [(r.loan_id, r._failed_rules) for r in quarantined] == [
        (9998, ["amount_positive"])
    ]
    assert spark.table("test_silver.trans").count() == 1
    checks = spark.sql("SHOW TBLPROPERTIES test_silver.loan").filter(
        "key LIKE 'delta.constraints%'"
    )
    assert [r.key for r in checks.collect()] == ["delta.constraints.amount_positive"]
    assert not spark.table("test_silver.loan").schema["loan_id"].nullable
