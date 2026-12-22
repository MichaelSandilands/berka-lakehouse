"""Tests for berka_lakehouse.vault. A fake client stands in for Key Vault."""

import hashlib
from types import SimpleNamespace

import pytest

from berka_lakehouse import vault
from berka_lakehouse.vault import describe, vault_url


@pytest.mark.parametrize("name", ["kv-berka-1a2b3c", "abc", "A" * 24, "kv1"])
def test_vault_url_for_good_names(name: str) -> None:
    assert vault_url(name) == f"https://{name.lower()}.vault.azure.net"


@pytest.mark.parametrize(
    "name",
    ["ab", "A" * 25, "1kv-berka", "kv-berka-", "kv--berka", "kv_berka", "kv.berka", ""],
)
def test_vault_url_refuses_bad_names(name: str) -> None:
    with pytest.raises(ValueError, match="not a key vault name"):
        vault_url(name)


def test_describe_never_shows_the_value() -> None:
    secret = "correct-horse-battery-staple"

    line = describe("demo-api-token", secret)

    assert secret not in line
    fingerprint = hashlib.sha256(secret.encode()).hexdigest()[:12]
    assert line == f"demo-api-token: 28 characters, sha256 starts {fingerprint}"


def test_secret_client_points_at_the_vault() -> None:
    assert (
        vault.secret_client("kv-berka-test").vault_url
        == "https://kv-berka-test.vault.azure.net"
    )


class FakeClient:
    def __init__(self, value: str | None) -> None:
        self.value = value

    def get_secret(self, name: str) -> SimpleNamespace:
        return SimpleNamespace(name=name, value=self.value)


def test_main_describes_the_secret(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(vault, "secret_client", lambda name: FakeClient("s3cret"))

    assert vault.main(["demo-api-token", "--vault", "kv-berka-test"]) == 0
    out = capsys.readouterr().out
    assert out.startswith("demo-api-token: 6 characters, sha256 starts ")
    assert "s3cret" not in out


def test_main_says_when_a_secret_has_no_value(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(vault, "secret_client", lambda name: FakeClient(None))

    assert vault.main(["empty", "--vault", "kv-berka-test"]) == 1
    assert capsys.readouterr().out == "empty: has no value\n"
