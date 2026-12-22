"""Tests for berka_lakehouse.access, with a stand-in for Spark."""

from typing import cast

import pytest
from pyspark.sql import Row, SparkSession

from berka_lakehouse.access import wait_for_membership


class Answers:
    """Answers `SELECT is_account_group_member(...)` from a list, one per question."""

    def __init__(self, *answers: bool) -> None:
        self.answers = list(answers)
        self.asked: list[str] = []

    def sql(self, statement: str) -> "Answers":
        self.asked.append(statement)
        return self

    def first(self) -> Row:
        return Row(member=self.answers.pop(0))


def test_returns_at_once_when_sql_already_agrees() -> None:
    answers = Answers(True)
    sleeps: list[float] = []

    assert wait_for_membership(
        cast(SparkSession, answers), "privacy_approved", sleep=sleeps.append
    )
    assert sleeps == []
    assert answers.asked == [
        "SELECT is_account_group_member('privacy_approved') AS member"
    ]


def test_waits_until_sql_sees_you_leave() -> None:
    answers = Answers(True, True, False)
    sleeps: list[float] = []

    assert wait_for_membership(
        cast(SparkSession, answers),
        "privacy_approved",
        member=False,
        sleep=sleeps.append,
    )
    assert sleeps == [15.0, 15.0]


def test_gives_up_after_the_limit() -> None:
    answers = Answers(False, False, False)
    sleeps: list[float] = []

    with pytest.raises(TimeoutError, match="still not True"):
        wait_for_membership(
            cast(SparkSession, answers),
            "analysts",
            every=10,
            limit=20,
            sleep=sleeps.append,
        )
    assert sleeps == [10, 10]
