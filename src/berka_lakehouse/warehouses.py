"""Check a workspace's SQL warehouses: none left running, each small and quick to stop."""

import json
import sys
from typing import Any

# The house rules for a project that pays its own bill.
SMALLEST = "2X-Small"
MAX_AUTO_STOP_MINS = 10


def main() -> int:
    """Read `databricks warehouses list --output json` on standard input; print the report."""
    lines, problems = check_warehouses(json.load(sys.stdin))
    print("\n".join(lines))
    return 1 if problems else 0


def warehouse_problems(warehouse: dict[str, Any]) -> list[str]:
    """Every way one warehouse breaks the house rules, in a fixed order."""
    problems = []
    if warehouse.get("state") not in ("STOPPED", "DELETED"):
        problems.append(f"it is {warehouse.get('state')}: stop it")
    if warehouse.get("cluster_size") != SMALLEST:
        problems.append(f"size {warehouse.get('cluster_size')}, not {SMALLEST}")
    if warehouse.get("max_num_clusters", 1) != 1:
        problems.append(f"up to {warehouse['max_num_clusters']} clusters, not 1")
    stop = warehouse.get("auto_stop_mins", 0)
    if not 0 < stop <= MAX_AUTO_STOP_MINS:
        problems.append(f"auto-stop {stop} minutes, not 1 to {MAX_AUTO_STOP_MINS}")
    return problems


def check_warehouses(warehouses: list[dict[str, Any]]) -> tuple[list[str], int]:
    """One line per warehouse, sorted by name, and how many break the rules."""
    if not warehouses:
        return ["no SQL warehouses"], 0
    lines, bad = [], 0
    for warehouse in sorted(warehouses, key=lambda w: w["name"]):
        problems = warehouse_problems(warehouse)
        bad += bool(problems)
        lines.append(f"warehouse {warehouse['name']}: {'; '.join(problems) or 'ok'}")
    return lines, bad
