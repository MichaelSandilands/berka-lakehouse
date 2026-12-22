"""Read a secret from Key Vault, and describe it without ever printing it."""

import argparse
import hashlib
import re
from collections.abc import Sequence

from azure.identity import DefaultAzureCredential
from azure.keyvault.secrets import SecretClient


def secret_client(vault: str) -> SecretClient:
    """A client for one vault, signed in as whoever DefaultAzureCredential finds."""
    return SecretClient(vault_url(vault), credential=DefaultAzureCredential())


def main(argv: Sequence[str] | None = None) -> int:
    """Read one secret and say what it looks like: its length and a short fingerprint."""
    parser = argparse.ArgumentParser(prog="vault-secret", description=main.__doc__)
    parser.add_argument("name", help="the secret's name")
    parser.add_argument("--vault", required=True, help="the key vault's name")
    args = parser.parse_args(argv)
    value = secret_client(args.vault).get_secret(args.name).value
    if value is None:
        print(f"{args.name}: has no value")
        return 1
    print(describe(args.name, value))
    return 0


def vault_url(name: str) -> str:
    """The address of a key vault, after checking its name follows Azure's rules.

    Raises:
        ValueError: if the name can't be a key vault's name.
    """
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9-]{1,22}[A-Za-z0-9]", name) or "--" in name:
        raise ValueError(f"not a key vault name: {name!r}")
    return f"https://{name.lower()}.vault.azure.net"


def describe(name: str, value: str) -> str:
    """Say what a secret looks like without showing it: its length and a fingerprint."""
    fingerprint = hashlib.sha256(value.encode()).hexdigest()[:12]
    return f"{name}: {len(value)} characters, sha256 starts {fingerprint}"
