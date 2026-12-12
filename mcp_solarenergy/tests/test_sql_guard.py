"""Tests for the SQL guardrails."""

import pytest

from sql_guard import SqlGuardrailViolation, check_sql


def test_select_without_limit_gets_limit():
    result = check_sql("SELECT * FROM solar_pv_compare")
    assert result.endswith("LIMIT 1000")


def test_select_with_limit_stays_unchanged():
    sql = "SELECT * FROM solar_pv_compare LIMIT 5"
    assert check_sql(sql) == sql


def test_trailing_semicolon_is_removed():
    result = check_sql("SELECT 1;")
    assert check_sql(result).replace("\nLIMIT 1000", "") == "SELECT 1"


def test_cte_with_limit_is_completed():
    result = check_sql("WITH t AS (SELECT 1 AS x) SELECT x FROM t")
    assert "LIMIT 1000" in result


def test_show_and_describe_stay_without_limit():
    expected = "SHOW TABLES IN energy_weather.default"
    assert check_sql(expected) == expected
    assert check_sql("DESCRIBE TABLE solar_pv_compare") == "DESCRIBE TABLE solar_pv_compare"


@pytest.mark.parametrize(
    "sql",
    [
        "DELETE FROM solar_pv_compare",
        "INSERT INTO t VALUES (1)",
        "UPDATE t SET x = 1",
        "DROP TABLE t",
        "CREATE TABLE t (x INT)",
        "MERGE INTO t USING s ON 1 = 1",
        "TRUNCATE TABLE t",
        "SELECT * FROM t; DROP TABLE t",
        "",
        "   ",
    ],
)
def test_forbidden_statements_are_rejected(sql):
    with pytest.raises(SqlGuardrailViolation):
        check_sql(sql)


def test_column_name_with_similar_word_is_not_rejected():
    result = check_sql("SELECT created_at FROM ereignisse")
    assert "created_at" in result


def test_overlong_statement_is_rejected():
    with pytest.raises(SqlGuardrailViolation):
        check_sql("SELECT 1 WHERE " + "a = 1 AND " * 600 + "1 = 1")
