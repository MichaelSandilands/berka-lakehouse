"""A monthly Azure cost budget, as the JSON body Azure's Consumption API takes."""

import argparse
import datetime as dt
import json
from collections.abc import Sequence
from typing import Any

# Azure allows at most five notifications on one budget.
MAX_NOTIFICATIONS = 5


def main(argv: Sequence[str] | None = None) -> None:
    """Print the budget's JSON body, for `az rest --body`. Run as `uv run budget-body`."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--amount", type=int, required=True, help="euros a month")
    parser.add_argument(
        "--alerts", type=int, nargs="+", required=True, help="euros spent"
    )
    parser.add_argument("--forecast", type=int, help="euros forecast for the month")
    parser.add_argument("--email", required=True, help="who gets the alerts")
    args = parser.parse_args(argv)
    body = budget_body(
        args.amount, args.alerts, args.forecast, args.email, dt.date.today()
    )
    print(json.dumps(body, indent=2))


def budget_body(
    amount: int,
    alerts: Sequence[int],
    forecast: int | None,
    email: str,
    today: dt.date,
) -> dict[str, Any]:
    """A monthly budget of `amount` euros, from the first day of this month.

    Each value in `alerts` sends an email when actual spending this month passes it;
    `forecast` sends one when Azure forecasts the month will pass it. Azure counts
    thresholds as percentages of the budget, so euros are turned into percentages.
    """
    if len(alerts) + (forecast is not None) > MAX_NOTIFICATIONS:
        raise ValueError(f"a budget can have at most {MAX_NOTIFICATIONS} alerts")
    if any(euros <= 0 for euros in alerts) or (forecast is not None and forecast <= 0):
        raise ValueError("alerts must be above zero")

    def notification(euros: int, kind: str) -> dict[str, Any]:
        return {
            "enabled": True,
            "operator": "GreaterThan",
            "threshold": round(euros / amount * 100, 2),
            "thresholdType": kind,
            "contactEmails": [email],
            "locale": "en-gb",
        }

    notifications = {
        f"actual_{euros}": notification(euros, "Actual") for euros in alerts
    }
    if forecast is not None:
        notifications[f"forecast_{forecast}"] = notification(forecast, "Forecasted")
    return {
        "properties": {
            "category": "Cost",
            "amount": amount,
            "timeGrain": "Monthly",
            "timePeriod": {
                "startDate": today.replace(day=1).isoformat() + "T00:00:00Z"
            },
            "notifications": notifications,
        }
    }
