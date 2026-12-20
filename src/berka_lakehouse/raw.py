"""Read Berka's raw files with explicit schemas."""

from pyspark.sql import DataFrame, SparkSession

# Berka's transaction file as it arrives. Dates stay as text until they are parsed, money is
# exact, and partner banks and accounts are identifiers, so they are text too.
TRANS_SCHEMA = (
    "trans_id INT, account_id INT, date STRING, type STRING, operation STRING, "
    "amount DECIMAL(15,2), balance DECIMAL(15,2), k_symbol STRING, bank STRING, account STRING"
)


def read_berka(spark: SparkSession, path: str, schema: str) -> DataFrame:
    """Read one of Berka's semicolon files, stopping at any row that doesn't fit the schema."""
    return spark.read.csv(path, sep=";", header=True, schema=schema, mode="FAILFAST")


# Berka's accounts and loans, as they arrive. Loan amounts and payments are exact money.
ACCOUNT_SCHEMA = "account_id INT, district_id INT, frequency STRING, date STRING"
LOAN_SCHEMA = (
    "loan_id INT, account_id INT, date STRING, amount DECIMAL(15,2), duration INT, "
    "payments DECIMAL(15,2), status STRING"
)
