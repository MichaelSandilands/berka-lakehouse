"""Tests for berka_lakehouse.bronze."""

from pathlib import Path

from pyspark.sql import SparkSession

from berka_lakehouse.bronze import (
    BRONZE_COLUMNS,
    load_bronze,
    stream_format,
    string_schema,
    with_load_metadata,
)

# The first three accounts of Berka's account.asc, exactly as the file has them.
ACCOUNT_LINES = [
    '"account_id";"district_id";"frequency";"date"',
    '576;55;"POPLATEK MESICNE";930101',
    '3818;74;"POPLATEK MESICNE";930101',
    '704;55;"POPLATEK MESICNE";930101',
]


def write_file(folder: Path, name: str, lines: list[str]) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    path.write_text("\n".join(lines) + "\n")
    return path


def test_string_schema_reads_every_column_as_text() -> None:
    assert string_schema(("account_id", "date")) == "`account_id` STRING, `date` STRING"


def test_bronze_columns_name_all_eight_files() -> None:
    assert sorted(BRONZE_COLUMNS) == [
        "account",
        "card",
        "client",
        "disp",
        "district",
        "loan",
        "order",
        "trans",
    ]
    header = ACCOUNT_LINES[0].replace('"', "").split(";")
    assert list(BRONZE_COLUMNS["account"]) == header


def test_with_load_metadata_records_the_file_and_the_run(
    spark: SparkSession, tmp_path: Path
) -> None:
    path = write_file(tmp_path, "account.asc", ACCOUNT_LINES)
    raw = spark.read.csv(
        str(path), sep=";", header=True, schema=string_schema(BRONZE_COLUMNS["account"])
    )

    row = with_load_metadata(raw, "run-1").orderBy("account_id").first()

    assert row is not None
    assert row.account_id == "3818"
    assert row._source_file.endswith("/account.asc")
    assert row._run_id == "run-1"
    assert row._source_modified is not None
    assert row._loaded_at is not None


def test_stream_format_uses_auto_loader_on_databricks() -> None:
    fmt, options = stream_format(auto_loader=True)

    assert fmt == "cloudFiles"
    assert options["cloudFiles.format"] == "csv"
    assert options["rescuedDataColumn"] == "_rescued_data"


def test_stream_format_uses_spark_files_locally() -> None:
    assert stream_format(auto_loader=False) == ("csv", {"sep": ";", "header": "true"})


def test_load_bronze_loads_each_file_once(spark: SparkSession, tmp_path: Path) -> None:
    source = tmp_path / "source"
    files = str(source / "account*.asc")
    write_file(source, "account_1.asc", ACCOUNT_LINES)
    table, checkpoint = "bronze_account", str(tmp_path / "checkpoint")
    columns = BRONZE_COLUMNS["account"]

    first = load_bronze(spark, files, table, checkpoint, columns, "run-1", False)
    again = load_bronze(spark, files, table, checkpoint, columns, "run-2", False)
    write_file(source, "account_2.asc", ACCOUNT_LINES)
    later = load_bronze(spark, files, table, checkpoint, columns, "run-3", False)

    assert (first, again, later) == (3, 0, 3)
    runs = spark.table(table).groupBy("_run_id").count().orderBy("_run_id").collect()
    assert [(r._run_id, r["count"]) for r in runs] == [("run-1", 3), ("run-3", 3)]


def test_local_file_stream_drops_an_unknown_column_silently(
    spark: SparkSession, tmp_path: Path
) -> None:
    # A made-up file with a column Berka never had. Auto Loader keeps it in _rescued_data;
    # Spark's own file stream drops it without a word, which is why bronze uses Auto Loader.
    fixture = Path(__file__).parent / "fixtures" / "account_altered.asc"
    files = str(fixture.parent / "account_altered*.asc")
    table, checkpoint = "bronze_account_altered", str(tmp_path / "checkpoint")
    columns = BRONZE_COLUMNS["account"]

    loaded = load_bronze(spark, files, table, checkpoint, columns, "run-1", False)

    assert loaded == 2
    assert "branch" not in spark.table(table).columns
