"""Tests for berka_lakehouse.whats_running."""

import io
import json

import pytest

from berka_lakehouse.whats_running import main, report


def resource(type_: str, name: str) -> dict[str, str]:
    """A resource as `az resource list` describes it, keeping the fields the report uses."""
    return {
        "type": type_,
        "name": name,
        "resourceGroup": "rg-berka",
        "location": "northeurope",
    }


def test_an_empty_subscription_says_so() -> None:
    assert report([]) == ["nothing: this subscription has no resources"]


def test_each_resource_says_what_it_bills_for_while_idle() -> None:
    lines = report([resource("Microsoft.Network/natGateways", "nat-1")])

    assert lines == [
        "Microsoft.Network/natGateways  rg-berka/nat-1  northeurope  bills for: every hour it exists"
    ]


def test_types_match_whatever_their_case() -> None:
    lines = report([resource("Microsoft.Storage/StorageAccounts", "stberka")])

    assert lines[0].endswith("bills for: the data it stores")


def test_an_unknown_type_says_to_look_it_up() -> None:
    lines = report([resource("Microsoft.Foo/bars", "bar")])

    assert lines[0].endswith("bills for: unknown: look up its price")


def test_resources_are_sorted_by_type_then_name() -> None:
    lines = report(
        [
            resource("Microsoft.Storage/storageAccounts", "b"),
            resource("Microsoft.KeyVault/vaults", "kv"),
            resource("Microsoft.Storage/storageAccounts", "a"),
        ]
    )

    assert [line.split("  ")[1] for line in lines] == [
        "rg-berka/kv",
        "rg-berka/a",
        "rg-berka/b",
    ]


def test_main_reads_the_cli_json_from_standard_input(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps([])))

    main()

    assert capsys.readouterr().out == "nothing: this subscription has no resources\n"
