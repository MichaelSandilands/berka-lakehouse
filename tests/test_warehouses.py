"""Tests for berka_lakehouse.warehouses."""

import io
import json
from typing import Any

import pytest

from berka_lakehouse.warehouses import check_warehouses, main, warehouse_problems


def warehouse(**changes: Any) -> dict[str, Any]:
    """A warehouse as `databricks warehouses list --output json` describes it, keeping the rules."""
    good: dict[str, Any] = {
        "id": "abc123",
        "name": "berka",
        "state": "STOPPED",
        "cluster_size": "2X-Small",
        "max_num_clusters": 1,
        "auto_stop_mins": 1,
        "enable_serverless_compute": True,
    }
    return good | changes


def test_a_warehouse_that_keeps_the_rules_has_no_problems() -> None:
    assert warehouse_problems(warehouse()) == []


@pytest.mark.parametrize("state", ["RUNNING", "STARTING", "STOPPING"])
def test_a_warehouse_that_is_not_stopped_must_be_stopped(state: str) -> None:
    assert warehouse_problems(warehouse(state=state)) == [f"it is {state}: stop it"]


def test_a_deleted_warehouse_is_fine() -> None:
    assert warehouse_problems(warehouse(state="DELETED")) == []


def test_every_problem_is_listed_in_order() -> None:
    w = warehouse(
        state="RUNNING", cluster_size="Small", max_num_clusters=2, auto_stop_mins=45
    )

    assert warehouse_problems(w) == [
        "it is RUNNING: stop it",
        "size Small, not 2X-Small",
        "up to 2 clusters, not 1",
        "auto-stop 45 minutes, not 1 to 10",
    ]


def test_auto_stop_of_zero_means_never_and_breaks_the_rules() -> None:
    assert warehouse_problems(warehouse(auto_stop_mins=0)) == [
        "auto-stop 0 minutes, not 1 to 10"
    ]


def test_auto_stop_of_ten_is_allowed() -> None:
    assert warehouse_problems(warehouse(auto_stop_mins=10)) == []


def test_no_warehouses() -> None:
    assert check_warehouses([]) == (["no SQL warehouses"], 0)


def test_one_line_per_warehouse_sorted_by_name_and_a_count_of_bad_ones() -> None:
    lines, bad = check_warehouses(
        [
            warehouse(name="b", state="RUNNING"),
            warehouse(name="a"),
            warehouse(name="c", state="RUNNING"),
        ]
    )

    assert lines == [
        "warehouse a: ok",
        "warehouse b: it is RUNNING: stop it",
        "warehouse c: it is RUNNING: stop it",
    ]
    assert bad == 2


def test_main_prints_the_report_and_fails_if_any_warehouse_is_bad(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(
        "sys.stdin", io.StringIO(json.dumps([warehouse(state="RUNNING")]))
    )

    assert main() == 1
    assert capsys.readouterr().out == "warehouse berka: it is RUNNING: stop it\n"


def test_main_succeeds_when_all_is_well(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr("sys.stdin", io.StringIO("[]"))

    assert main() == 0
    assert capsys.readouterr().out == "no SQL warehouses\n"
