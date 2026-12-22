"""Tests for berka_lakehouse.budget."""

import datetime as dt
import json

import pytest

from berka_lakehouse.budget import budget_body, main

TODAY = dt.date(2026, 12, 21)


def test_a_monthly_cost_budget_from_the_first_of_this_month() -> None:
    body = budget_body(30, [10], None, "me@example.com", TODAY)["properties"]

    assert (body["category"], body["amount"], body["timeGrain"]) == (
        "Cost",
        30,
        "Monthly",
    )
    assert body["timePeriod"] == {"startDate": "2026-12-01T00:00:00Z"}


def test_alerts_in_euros_become_percentages_of_the_budget() -> None:
    notes = budget_body(30, [10, 20, 30], 30, "me@example.com", TODAY)["properties"][
        "notifications"
    ]

    assert {key: (n["threshold"], n["thresholdType"]) for key, n in notes.items()} == {
        "actual_10": (33.33, "Actual"),
        "actual_20": (66.67, "Actual"),
        "actual_30": (100.0, "Actual"),
        "forecast_30": (100.0, "Forecasted"),
    }
    assert {n["contactEmails"][0] for n in notes.values()} == {"me@example.com"}
    assert all(n["enabled"] and n["operator"] == "GreaterThan" for n in notes.values())


def test_no_forecast_alert_unless_asked() -> None:
    notes = budget_body(30, [10], None, "me@example.com", TODAY)["properties"][
        "notifications"
    ]

    assert list(notes) == ["actual_10"]


def test_refuses_more_alerts_than_azure_allows() -> None:
    with pytest.raises(ValueError, match="at most 5"):
        budget_body(30, [5, 10, 15, 20, 25], 30, "me@example.com", TODAY)


def test_refuses_an_alert_at_zero() -> None:
    with pytest.raises(ValueError, match="above zero"):
        budget_body(30, [0, 10], None, "me@example.com", TODAY)


def test_main_prints_the_body_as_json(capsys: pytest.CaptureFixture[str]) -> None:
    main(
        [
            "--amount",
            "30",
            "--alerts",
            "10",
            "20",
            "--forecast",
            "30",
            "--email",
            "me@example.com",
        ]
    )

    body = json.loads(capsys.readouterr().out)
    assert list(body["properties"]["notifications"]) == [
        "actual_10",
        "actual_20",
        "forecast_30",
    ]
