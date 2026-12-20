"""Transformations for Berka's transactions."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def clean_trans(raw: DataFrame) -> DataFrame:
    """Phase 1's clean transactions: real dates, directions in English, blank codes as null."""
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
    )
