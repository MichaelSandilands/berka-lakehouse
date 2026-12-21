"""Tests for berka_lakehouse.checks."""

import pytest
from pyspark.sql import DataFrame, SparkSession

from berka_lakehouse.checks import Rule, apply_rules, count_mismatches, rule_counts

RULES = [
    Rule("id_present", "loan_id IS NOT NULL", "fail"),
    Rule("amount_positive", "amount > 0", "drop"),
    Rule("known_status", "loan_status IS NOT NULL", "drop"),
    Rule("round_amount", "amount % 100 = 0", "warn"),
]


def loans(
    spark: SparkSession, rows: list[tuple[int | None, int | None, str | None]]
) -> DataFrame:
    return spark.createDataFrame(rows, "loan_id INT, amount INT, loan_status STRING")


def test_rule_counts_counts_broken_rows_and_nulls(spark: SparkSession) -> None:
    df = loans(spark, [(1, 100, "paid"), (2, -5, None), (3, None, "paid")])

    assert rule_counts(df, RULES) == {
        "id_present": 0,
        "amount_positive": 2,
        "known_status": 1,
        "round_amount": 2,
    }


def test_apply_rules_quarantines_rows_with_the_rules_they_broke(
    spark: SparkSession,
) -> None:
    df = loans(spark, [(1, 100, "paid"), (2, -5, None), (3, 150, "paid")])

    passed, quarantined = apply_rules(df, RULES)

    assert sorted(r.loan_id for r in passed.collect()) == [1, 3]
    assert [(r.loan_id, r._failed_rules) for r in quarantined.collect()] == [
        (2, ["amount_positive", "known_status"])
    ]
    assert "_failed_rules" not in passed.columns


def test_apply_rules_stops_when_a_fail_rule_breaks(spark: SparkSession) -> None:
    df = loans(spark, [(None, 100, "paid")])

    with pytest.raises(ValueError, match=r"id_present \(1 rows\)"):
        apply_rules(df, RULES)


def test_apply_rules_with_no_drop_rules_quarantines_nothing(
    spark: SparkSession,
) -> None:
    df = loans(spark, [(1, 150, "paid")])

    passed, quarantined = apply_rules(df, [RULES[0], RULES[3]])

    assert (passed.count(), quarantined.count()) == (1, 0)


def test_count_mismatches_names_each_difference() -> None:
    expected = {"loan": 682, "trans": 1056320}

    assert count_mismatches({"loan": 682, "trans": 1056320}, expected) == []
    assert count_mismatches({"loan": 681}, expected) == [
        "loan: expected 682, got 681",
        "trans: expected 1056320, got None",
    ]
