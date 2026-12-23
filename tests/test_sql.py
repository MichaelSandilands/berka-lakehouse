"""Tests for berka_lakehouse.sql, and for the project's governance file."""

from pathlib import Path

from berka_lakehouse.sql import statements


def test_one_statement_per_semicolon_at_a_line_end() -> None:
    text = "SELECT 1;\nSELECT 2;\n"

    assert statements(text) == ["SELECT 1", "SELECT 2"]


def test_a_statement_can_span_lines() -> None:
    text = "CREATE FUNCTION f()\n    RETURNS INT\n    RETURN 1;\n"

    assert statements(text) == ["CREATE FUNCTION f()\n    RETURNS INT\n    RETURN 1"]


def test_a_semicolon_inside_a_line_does_not_end_the_statement() -> None:
    text = "CREATE PROCEDURE p() AS BEGIN SELECT 1; END;\n"

    assert statements(text) == ["CREATE PROCEDURE p() AS BEGIN SELECT 1; END"]


def test_comment_lines_and_blank_lines_are_dropped() -> None:
    text = "-- a comment\n\n  -- an indented one\nSELECT 1;\n\n"

    assert statements(text) == ["SELECT 1"]


def test_the_last_statement_may_lack_its_newline_or_semicolon() -> None:
    assert statements("SELECT 1;") == ["SELECT 1"]
    assert statements("SELECT 1;\nSELECT 2") == ["SELECT 1", "SELECT 2"]


def test_nothing_in_nothing_out() -> None:
    assert statements("") == []
    assert statements("-- only a comment\n") == []


def test_the_governance_file_has_its_statements_in_order() -> None:
    found = statements(Path("sql/governance.sql").read_text())

    assert len(found) == 11
    assert found[0] == "GRANT USE CATALOG ON CATALOG berka TO `analysts`"
    assert found[-1].startswith("GRANT EXECUTE ON PROCEDURE")
    assert sum(s.startswith("CREATE OR REPLACE PROCEDURE") for s in found) == 1
