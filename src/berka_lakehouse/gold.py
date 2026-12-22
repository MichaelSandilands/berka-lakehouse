"""Gold: silver joined and summed into the tables people read, and the code that builds them."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Loans that went wrong, or are going wrong.
BAD_STATUSES = ("finished, not paid", "running, in debt")

# Each gold table's columns, declared before any data arrives, as silver's are. The comments
# travel with the table: Unity Catalog shows them to everyone who can see it.
GOLD_TABLES: dict[str, str] = {
    "loan_book": "loan_id INT NOT NULL, account_id INT NOT NULL, granted_on DATE NOT NULL, "
    "amount DECIMAL(15,2) NOT NULL, duration_months INT NOT NULL, "
    "loan_status STRING NOT NULL, district_name STRING NOT NULL, region STRING NOT NULL, "
    "birth_date DATE NOT NULL COMMENT 'Personal data: the account owner''s birth date', "
    "gender STRING NOT NULL COMMENT 'Personal data: the account owner''s gender'",
    "loan_portfolio": "district_id INT NOT NULL, district_name STRING NOT NULL, "
    "region STRING NOT NULL, loans BIGINT NOT NULL, amount DECIMAL(25,2) NOT NULL, "
    "bad_loans BIGINT NOT NULL, bad_loan_share DECIMAL(5,4) NOT NULL",
    "monthly_volumes": "month DATE NOT NULL, direction STRING NOT NULL, "
    "transactions BIGINT NOT NULL, amount DECIMAL(25,2) NOT NULL",
}

GOLD_COMMENTS: dict[str, str] = {
    "loan_book": "One row per loan, with its region and its owner's personal data",
    "loan_portfolio": "One row per district with loans: how many, how much, how many bad",
    "monthly_volumes": "Transactions and money per month, in and out",
}


def create_gold_tables(spark: SparkSession, gold: str) -> None:
    """Make each gold table if it doesn't exist, with its columns and comments."""
    for name, columns in GOLD_TABLES.items():
        comment = GOLD_COMMENTS[name].replace("'", "''")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {gold}.{name} ({columns}) "
            f"USING DELTA COMMENT '{comment}'"
        )


def build_gold(spark: SparkSession, silver: str, gold: str) -> dict[str, int]:
    """Rebuild every gold table from silver. Returns each table's row count.

    `silver` and `gold` are schema names, such as "berka.silver" and "berka.gold".
    Tables are overwritten by name, so their columns, comments, grants, masks and row
    filters stay.
    """
    create_gold_tables(spark, gold)
    loan, account, district = (
        spark.table(f"{silver}.{name}") for name in ("loan", "account", "district")
    )
    tables = {
        "loan_book": gold_loan_book(
            loan,
            account,
            spark.table(f"{silver}.disp"),
            spark.table(f"{silver}.client"),
            district,
        ),
        "loan_portfolio": gold_loan_portfolio(loan, account, district),
        "monthly_volumes": gold_monthly_volumes(spark.table(f"{silver}.trans")),
    }
    for name, rows in tables.items():
        rows.writeTo(f"{gold}.{name}").overwrite(F.lit(True))
    return {name: spark.table(f"{gold}.{name}").count() for name in tables}


def gold_loan_book(
    loan: DataFrame,
    account: DataFrame,
    disp: DataFrame,
    client: DataFrame,
    district: DataFrame,
) -> DataFrame:
    """One row per loan: where its account is held, and who owns the account.

    The district and region are the account's, not the owner's home. birth_date and
    gender are the owner's: personal data.
    """
    owners = disp.filter(F.col("role") == "owner").select("account_id", "client_id")
    return (
        loan.join(account.select("account_id", "district_id"), "account_id")
        .join(district.select("district_id", "district_name", "region"), "district_id")
        .join(owners, "account_id")
        .join(client.select("client_id", "birth_date", "gender"), "client_id")
        .select(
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
        )
    )


def gold_loan_portfolio(
    loan: DataFrame, account: DataFrame, district: DataFrame
) -> DataFrame:
    """One row per district with loans: how many, how much, and the share that went bad."""
    bad = F.col("loan_status").isin(*BAD_STATUSES)
    return (
        loan.join(account.select("account_id", "district_id"), "account_id")
        .join(district.select("district_id", "district_name", "region"), "district_id")
        .groupBy("district_id", "district_name", "region")
        .agg(
            F.count("*").alias("loans"),
            F.sum("amount").alias("amount"),
            F.count_if(bad).alias("bad_loans"),
        )
        .withColumn(
            "bad_loan_share",
            F.round(F.col("bad_loans") / F.col("loans"), 4).cast("decimal(5,4)"),
        )
    )


def gold_monthly_volumes(trans: DataFrame) -> DataFrame:
    """Transactions and money each month, in each direction."""
    return trans.groupBy(
        F.trunc("trans_date", "month").alias("month"), "direction"
    ).agg(F.count("*").alias("transactions"), F.sum("amount").alias("amount"))
