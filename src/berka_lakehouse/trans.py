"""Transformations for Berka's transactions."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def monthly_totals(trans: DataFrame) -> DataFrame:
    """Total the money in and out of the bank each month."""
    credit = F.col("direction") == "credit"
    return trans.groupBy(F.trunc(F.col("trans_date"), "month").alias("month")).agg(
        F.sum(F.when(credit, F.col("amount")).otherwise(0)).alias("money_in"),
        F.sum(F.when(~credit, F.col("amount")).otherwise(0)).alias("money_out"),
    )


def with_running_balance(trans: DataFrame) -> DataFrame:
    """Add running_balance: each account's credits minus debits so far, in date order."""
    credit = F.col("direction") == "credit"
    signed = F.when(credit, F.col("amount")).otherwise(-F.col("amount"))
    so_far = (
        Window.partitionBy("account_id")
        .orderBy("trans_date", "trans_id")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    return trans.withColumn("running_balance", F.sum(signed).over(so_far))


def clean_trans(raw: DataFrame, keep: tuple[str, ...] = ()) -> DataFrame:
    """Phase 1's clean transactions: real dates, directions in English, blank codes as null.

    Columns named in `keep` are carried through unchanged, after the others.
    """
    type_ = F.col("type")
    return raw.select(
        "trans_id",
        "account_id",
        F.to_date(F.concat(F.lit("19"), F.col("date")), "yyyyMMdd").alias("trans_date"),
        F.when(type_ == "PRIJEM", "credit")
        .when(type_.isin("VYDAJ", "VYBER"), "debit")
        .alias("direction"),
        "operation",
        "amount",
        F.col("balance").alias("balance_after"),
        F.nullif(F.trim(F.col("k_symbol")), F.lit("")).alias("k_symbol"),
        F.col("bank").alias("partner_bank"),
        F.col("account").alias("partner_account"),
        *keep,
    )
