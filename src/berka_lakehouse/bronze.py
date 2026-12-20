"""Bronze: Berka's files as received, all text, with where and when each row was loaded."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Each Berka file's columns, exactly as its header names them.
BRONZE_COLUMNS: dict[str, tuple[str, ...]] = {
    "account": ("account_id", "district_id", "frequency", "date"),
    "card": ("card_id", "disp_id", "type", "issued"),
    "client": ("client_id", "birth_number", "district_id"),
    "disp": ("disp_id", "client_id", "account_id", "type"),
    "district": tuple(f"A{i}" for i in range(1, 17)),
    "loan": (
        "loan_id",
        "account_id",
        "date",
        "amount",
        "duration",
        "payments",
        "status",
    ),
    "order": ("order_id", "account_id", "bank_to", "account_to", "amount", "k_symbol"),
    "trans": (
        "trans_id",
        "account_id",
        "date",
        "type",
        "operation",
        "amount",
        "balance",
        "k_symbol",
        "bank",
        "account",
    ),
}


def string_schema(columns: tuple[str, ...]) -> str:
    """A schema that reads every column as text, so nothing is lost or changed on the way in."""
    return ", ".join(f"`{c}` STRING" for c in columns)


def with_load_metadata(df: DataFrame, run_id: str) -> DataFrame:
    """Add where each row came from and when it was loaded."""
    return df.select(
        "*",
        F.col("_metadata.file_path").alias("_source_file"),
        F.col("_metadata.file_modification_time").alias("_source_modified"),
        F.current_timestamp().alias("_loaded_at"),
        F.lit(run_id).alias("_run_id"),
    )


def stream_format(auto_loader: bool) -> tuple[str, dict[str, str]]:
    """The stream's format and options: Auto Loader on Databricks, Spark's file stream locally."""
    options = {"sep": ";", "header": "true"}
    if auto_loader:
        return "cloudFiles", options | {
            "cloudFiles.format": "csv",
            "rescuedDataColumn": "_rescued_data",
        }
    return "csv", options


def load_bronze(
    spark: SparkSession,
    source: str,
    table: str,
    checkpoint: str,
    columns: tuple[str, ...],
    run_id: str,
    auto_loader: bool = True,
) -> int:
    """Load the files matching `source` that no earlier run loaded. Returns the rows loaded.

    Give every run its own `run_id`: the count is of the rows that carry it.

    `source` is a path with a wildcard, such as `/Volumes/berka/landing/files/account*.asc`,
    so a later file such as `account_1999.asc` lands in the same table.
    """
    fmt, options = stream_format(auto_loader)
    stream = (
        spark.readStream.format(fmt)
        .options(**options)
        .schema(string_schema(columns))
        .load(source)
    )
    query = (
        with_load_metadata(stream, run_id)
        .writeStream.option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .toTable(table)
    )
    query.awaitTermination()
    # Count what this run put in the table. A stream's progress reports can't be relied on
    # for this through Databricks Connect, and the table is the truth anyway.
    return spark.table(table).filter(F.col("_run_id") == run_id).count()
