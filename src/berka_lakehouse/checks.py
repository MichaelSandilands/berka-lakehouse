"""Checks on silver tables: rules that warn, drop or fail, and Phase 1's counts."""

from typing import Literal, NamedTuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class Rule(NamedTuple):
    """A check: a SQL condition every row should meet, and what happens to a row that doesn't."""

    name: str
    condition: str
    action: Literal["warn", "drop", "fail"]


# What each silver table must meet. A condition that is NULL counts as not met.
RULES: dict[str, list[Rule]] = {
    "account": [
        Rule("account_id_present", "account_id IS NOT NULL", "fail"),
        Rule("known_frequency", "frequency IS NOT NULL", "drop"),
        Rule("opened_on_valid", "opened_on IS NOT NULL", "drop"),
    ],
    "client": [
        Rule("client_id_present", "client_id IS NOT NULL", "fail"),
        Rule("birth_date_valid", "birth_date IS NOT NULL", "drop"),
    ],
    "disp": [
        Rule("disp_id_present", "disp_id IS NOT NULL", "fail"),
        Rule("known_role", "role IS NOT NULL", "drop"),
    ],
    "district": [
        Rule("district_id_present", "district_id IS NOT NULL", "fail"),
        Rule("unemployment_95_known", "unemployment_rate_95 IS NOT NULL", "warn"),
    ],
    "loan": [
        Rule("loan_id_present", "loan_id IS NOT NULL", "fail"),
        Rule("amount_positive", "amount > 0", "drop"),
        Rule("known_status", "loan_status IS NOT NULL", "drop"),
        Rule("equal_payments", "amount = monthly_payment * duration_months", "warn"),
    ],
    "trans": [
        Rule("trans_id_present", "trans_id IS NOT NULL", "fail"),
        Rule("known_direction", "direction IS NOT NULL", "drop"),
        Rule("amount_not_negative", "amount >= 0", "drop"),
    ],
}

# Phase 1's row counts for the same files, which silver must reproduce.
PHASE1_COUNTS: dict[str, int] = {
    "account": 4500,
    "client": 5369,
    "disp": 5369,
    "district": 77,
    "loan": 682,
    "trans": 1056320,
}


def rule_counts(df: DataFrame, rules: list[Rule]) -> dict[str, int]:
    """How many rows break each rule, in one pass over the data."""
    broken = [
        F.sum(F.when(F.coalesce(F.expr(r.condition), F.lit(False)), 0).otherwise(1))
        for r in rules
    ]
    row = df.agg(*broken).collect()[0]
    return {r.name: int(row[i] or 0) for i, r in enumerate(rules)}


def apply_rules(df: DataFrame, rules: list[Rule]) -> tuple[DataFrame, DataFrame]:
    """Split rows into those that pass and those to quarantine; stop if a "fail" rule breaks.

    Quarantined rows get `_failed_rules`: the names of the "drop" rules each one broke.
    "warn" rules change nothing here; rule_counts reports them.
    """
    counts = rule_counts(df, rules)
    failed = [r for r in rules if r.action == "fail" and counts[r.name]]
    if failed:
        broken_rules = ", ".join(f"{r.name} ({counts[r.name]} rows)" for r in failed)
        raise ValueError(f"rules that must never break, broken: {broken_rules}")
    drops = [r for r in rules if r.action == "drop"]
    broken = [
        F.when(~F.coalesce(F.expr(r.condition), F.lit(False)), F.lit(r.name))
        for r in drops
    ]
    names = (
        F.array_compact(F.array(*broken)) if broken else F.array().cast("array<string>")
    )
    marked = df.withColumn("_failed_rules", names)
    passed = marked.filter(F.size("_failed_rules") == 0).drop("_failed_rules")
    return passed, marked.filter(F.size("_failed_rules") > 0)


def count_mismatches(actual: dict[str, int], expected: dict[str, int]) -> list[str]:
    """Each table whose count differs from what was expected, as a sentence. Empty if none."""
    return [
        f"{name}: expected {expected[name]}, got {actual.get(name)}"
        for name in sorted(expected)
        if actual.get(name) != expected[name]
    ]
