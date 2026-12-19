"""Transformations for Berka's accounts."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def with_frequency_label(accounts: DataFrame) -> DataFrame:
    """Add frequency_label: how often the account gets a statement, in English."""
    frequency = F.col("frequency")
    label = (
        F.when(frequency == "POPLATEK MESICNE", "monthly")
        .when(frequency == "POPLATEK TYDNE", "weekly")
        .when(frequency == "POPLATEK PO OBRATU", "after transaction")
    )
    return accounts.withColumn("frequency_label", label)


def accounts_per_district(accounts: DataFrame) -> DataFrame:
    """Count the accounts in each district."""
    return accounts.groupBy("district_id").agg(F.count("*").alias("accounts"))
