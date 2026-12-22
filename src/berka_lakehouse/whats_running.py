"""What is in an Azure subscription, and what each kind of resource costs while it sits there."""

import json
import sys
from collections.abc import Sequence
from typing import Any

# What each resource type is billed for, even when nobody is using it. Types are lower case,
# because Azure isn't consistent about case.
IDLE_COST = {
    "microsoft.compute/disks": "every month it exists",
    "microsoft.compute/virtualmachines": "every hour it runs",
    "microsoft.databricks/workspaces": "its default storage; compute only while it runs",
    "microsoft.keyvault/vaults": "each operation; nothing while idle",
    "microsoft.network/natgateways": "every hour it exists",
    "microsoft.network/publicipaddresses": "every hour it exists",
    "microsoft.storage/storageaccounts": "the data it stores",
}


def main() -> None:
    """Read `az resource list --output json` on standard input; print the report."""
    print("\n".join(report(json.load(sys.stdin))))


def report(resources: Sequence[dict[str, Any]]) -> list[str]:
    """One line per resource, sorted by type, saying what it costs while idle."""
    if not resources:
        return ["nothing: this subscription has no resources"]
    lines = []
    for r in sorted(resources, key=lambda r: (r["type"].lower(), r["name"])):
        cost = IDLE_COST.get(r["type"].lower(), "unknown: look up its price")
        lines.append(
            f"{r['type']}  {r['resourceGroup']}/{r['name']}  {r['location']}  bills for: {cost}"
        )
    return lines
