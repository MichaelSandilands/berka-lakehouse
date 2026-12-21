"""Build silver from bronze: declared tables, rules applied, quarantine kept."""

from collections.abc import Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from berka_lakehouse.checks import RULES, apply_rules, rule_counts
from berka_lakehouse.silver import (
    latest_per_key,
    silver_account,
    silver_client,
    silver_disp,
    silver_district,
    silver_loan,
    silver_trans,
)

SILVER: dict[str, tuple[Callable[[DataFrame], DataFrame], str]] = {
    "account": (silver_account, "account_id"),
    "client": (silver_client, "client_id"),
    "disp": (silver_disp, "disp_id"),
    "district": (silver_district, "district_id"),
    "loan": (silver_loan, "loan_id"),
    "trans": (silver_trans, "trans_id"),
}

_LINEAGE_COLUMNS = "_source_file STRING NOT NULL, _loaded_at TIMESTAMP NOT NULL"

# Each silver table's columns, declared before any data arrives, so NOT NULL holds from the
# start. Only Jesenik's 1995 figures and a few transaction details may be missing.
SILVER_TABLES: dict[str, str] = {
    "account": "account_id INT NOT NULL, district_id INT NOT NULL, frequency STRING NOT NULL, "
    "opened_on DATE NOT NULL",
    "client": "client_id INT NOT NULL, gender STRING NOT NULL, birth_date DATE NOT NULL, "
    "district_id INT NOT NULL",
    "disp": "disp_id INT NOT NULL, client_id INT NOT NULL, account_id INT NOT NULL, "
    "role STRING NOT NULL",
    "district": "district_id INT NOT NULL, district_name STRING NOT NULL, "
    "region STRING NOT NULL, inhabitants INT NOT NULL, average_salary INT NOT NULL, "
    "unemployment_rate_95 DECIMAL(5,2), unemployment_rate_96 DECIMAL(5,2) NOT NULL, "
    "crimes_95 INT, crimes_96 INT NOT NULL",
    "loan": "loan_id INT NOT NULL, account_id INT NOT NULL, granted_on DATE NOT NULL, "
    "amount DECIMAL(15,2) NOT NULL, duration_months INT NOT NULL, "
    "monthly_payment DECIMAL(15,2) NOT NULL, loan_status STRING NOT NULL",
    "trans": "trans_id INT NOT NULL, account_id INT NOT NULL, trans_date DATE NOT NULL, "
    "direction STRING NOT NULL, operation STRING, amount DECIMAL(15,2) NOT NULL, "
    "balance_after DECIMAL(15,2) NOT NULL, k_symbol STRING, partner_bank STRING, "
    "partner_account STRING",
}

# CHECK constraints: rules the table itself enforces on every writer.
SILVER_CHECKS: dict[str, dict[str, str]] = {
    "client": {"known_gender": "gender IN ('female', 'male')"},
    "loan": {"amount_positive": "amount > 0"},
    "trans": {"amount_not_negative": "amount >= 0"},
}


def create_silver_tables(spark: SparkSession, silver: str) -> None:
    """Make each silver table if it doesn't exist, with its NOT NULL columns and CHECKs."""
    for name, columns in SILVER_TABLES.items():
        table = f"{silver}.{name}"
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {table} ({columns}, {_LINEAGE_COLUMNS}) USING DELTA"
        )
        for check, condition in SILVER_CHECKS.get(name, {}).items():
            spark.sql(f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {check}")
            spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT {check} CHECK ({condition})")


def build_silver(
    spark: SparkSession, bronze: str, silver: str
) -> dict[str, dict[str, int]]:
    """Rebuild every silver table and its quarantine from bronze. Returns what each check saw.

    `bronze` and `silver` are schema names, such as "berka.bronze" and "berka.silver".
    Silver tables are overwritten by name, so their NOT NULL columns and CHECKs stay.
    """
    create_silver_tables(spark, silver)
    report = {}
    for name, (transform, key) in SILVER.items():
        rows = latest_per_key(transform(spark.table(f"{bronze}.`{name}`")), key)
        passed, quarantined = apply_rules(rows, RULES[name])
        passed.writeTo(f"{silver}.{name}").overwrite(F.lit(True))
        quarantined.writeTo(f"{silver}.{name}_quarantine").using(
            "delta"
        ).createOrReplace()
        report[name] = rule_counts(rows, RULES[name])
    return report
