"""Silver: bronze's text as typed data, with Berka's codes in English and one row per key."""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from berka_lakehouse.trans import clean_trans

# Every silver row keeps the file it came from and when that file was loaded.
LINEAGE = ("_source_file", "_loaded_at")

FREQUENCY = {
    "POPLATEK MESICNE": "monthly",
    "POPLATEK TYDNE": "weekly",
    "POPLATEK PO OBRATU": "after transaction",
}
ROLE = {"OWNER": "owner", "DISPONENT": "authorised user"}
LOAN_STATUS = {
    "A": "finished, paid",
    "B": "finished, not paid",
    "C": "running, on track",
    "D": "running, in debt",
}


def in_english(column: str, codes: dict[str, str]) -> Column:
    """A Czech code in English. A code that isn't listed gives NULL, for a check to find."""
    pairs = list(codes.items())
    english = F.when(F.col(column) == pairs[0][0], pairs[0][1])
    for code, meaning in pairs[1:]:
        english = english.when(F.col(column) == code, meaning)
    return english


def silver_account(bronze: DataFrame) -> DataFrame:
    """Accounts with numbers, English frequencies and the date each was opened."""
    return bronze.select(
        F.col("account_id").try_cast("int").alias("account_id"),
        F.col("district_id").try_cast("int").alias("district_id"),
        in_english("frequency", FREQUENCY).alias("frequency"),
        berka_date("date").alias("opened_on"),
        *LINEAGE,
    )


def silver_disp(bronze: DataFrame) -> DataFrame:
    """Who may use which account: the owner, or an authorised user."""
    return bronze.select(
        F.col("disp_id").try_cast("int").alias("disp_id"),
        F.col("client_id").try_cast("int").alias("client_id"),
        F.col("account_id").try_cast("int").alias("account_id"),
        in_english("type", ROLE).alias("role"),
        *LINEAGE,
    )


def silver_district(bronze: DataFrame) -> DataFrame:
    """Districts, with the columns later labs use. Jesenik's "?" for 1995 becomes NULL."""
    return bronze.select(
        F.col("A1").try_cast("int").alias("district_id"),
        F.col("A2").alias("district_name"),
        F.col("A3").alias("region"),
        F.col("A4").try_cast("int").alias("inhabitants"),
        F.col("A11").try_cast("int").alias("average_salary"),
        F.nullif("A12", F.lit("?"))
        .try_cast("decimal(5,2)")
        .alias("unemployment_rate_95"),
        F.col("A13").try_cast("decimal(5,2)").alias("unemployment_rate_96"),
        F.nullif("A15", F.lit("?")).try_cast("int").alias("crimes_95"),
        F.col("A16").try_cast("int").alias("crimes_96"),
        *LINEAGE,
    )


def silver_trans(bronze: DataFrame) -> DataFrame:
    """Transactions: typed, then cleaned by Lab 02's clean_trans."""
    typed = bronze.select(
        F.col("trans_id").try_cast("int").alias("trans_id"),
        F.col("account_id").try_cast("int").alias("account_id"),
        "date",
        "type",
        "operation",
        F.col("amount").try_cast("decimal(15,2)").alias("amount"),
        F.col("balance").try_cast("decimal(15,2)").alias("balance"),
        "k_symbol",
        "bank",
        "account",
        *LINEAGE,
    )
    return clean_trans(typed, keep=LINEAGE)


def berka_date(column: str) -> Column:
    """Berka's YYMMDD text as a date. Every Berka date is in the 1900s; nonsense gives NULL."""
    return F.try_to_date(F.concat(F.lit("19"), F.col(column)), "yyyyMMdd")


def silver_client(bronze: DataFrame) -> DataFrame:
    """Clients, with gender and birth date decoded from the birth number, which is dropped.

    Berka's birth number is YYMMDD, with 50 added to the month for women.
    """
    month = F.substring("birth_number", 3, 2).try_cast("int")
    female = month > 50
    real_month = F.when(female, month - 50).otherwise(month)
    birth_text = F.concat(
        F.lit("19"),
        F.substring("birth_number", 1, 2),
        F.lpad(real_month.cast("string"), 2, "0"),
        F.substring("birth_number", 5, 2),
    )
    return bronze.select(
        F.col("client_id").try_cast("int").alias("client_id"),
        F.when(female, "female").when(month.isNotNull(), "male").alias("gender"),
        F.try_to_date(birth_text, "yyyyMMdd").alias("birth_date"),
        F.col("district_id").try_cast("int").alias("district_id"),
        *LINEAGE,
    )


def silver_loan(bronze: DataFrame) -> DataFrame:
    """Loans with exact money, the date granted, and the status in English."""
    return bronze.select(
        F.col("loan_id").try_cast("int").alias("loan_id"),
        F.col("account_id").try_cast("int").alias("account_id"),
        berka_date("date").alias("granted_on"),
        F.col("amount").try_cast("decimal(15,2)").alias("amount"),
        F.col("duration").try_cast("int").alias("duration_months"),
        F.col("payments").try_cast("decimal(15,2)").alias("monthly_payment"),
        in_english("status", LOAN_STATUS).alias("loan_status"),
        *LINEAGE,
    )


def latest_per_key(df: DataFrame, key: str) -> DataFrame:
    """One row per key: the most recently loaded, if a key arrived more than once."""
    newest_first = Window.partitionBy(key).orderBy(
        F.col("_loaded_at").desc(), F.col("_source_file").desc()
    )
    ranked = df.withColumn("_rank", F.row_number().over(newest_first))
    return ranked.filter(F.col("_rank") == 1).drop("_rank")
