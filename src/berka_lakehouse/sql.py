"""Split a file of SQL statements into the statements, so each can go to `spark.sql`."""

import re


def statements(text: str) -> list[str]:
    """The statements in a SQL file, in order, without comment lines or their final semicolons.

    A statement ends with a semicolon at the end of a line. A semicolon inside a line, as in
    a procedure's `BEGIN ...; END`, doesn't end it.
    """
    kept = [line for line in text.splitlines() if not line.lstrip().startswith("--")]
    parts = re.split(r";[ \t]*$", "\n".join(kept), flags=re.MULTILINE)
    return [part.strip() for part in parts if part.strip()]
