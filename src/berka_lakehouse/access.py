"""Waiting for SQL to see a change to a group's members."""

import time
from collections.abc import Callable

from pyspark.sql import SparkSession


def wait_for_membership(
    spark: SparkSession,
    group: str,
    member: bool = True,
    every: float = 15.0,
    limit: float = 600.0,
    sleep: Callable[[float], None] = time.sleep,
) -> bool:
    """Wait until SQL sees you in `group`, or out of it with `member=False`.

    A change to a group's members can take several minutes to reach SQL. Asks every
    `every` seconds. Returns True once SQL agrees; raises TimeoutError after `limit`
    seconds.
    """
    waited = 0.0
    while True:
        row = spark.sql(f"SELECT is_account_group_member('{group}') AS member").first()
        if row is not None and row.member == member:
            return True
        if waited >= limit:
            raise TimeoutError(
                f"after {limit:.0f} s, is_account_group_member('{group}') "
                f"is still not {member}"
            )
        sleep(every)
        waited += every
