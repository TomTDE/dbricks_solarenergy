"""Tests for the tools with a stub as the connection."""

import pytest

import tools
from sql_guard import SqlGuardrailViolation


class Stub:
    """Records statements and returns fixed results."""

    def __init__(self, results=None):
        self.recorded = []
        self.results = results or []

    def __call__(self, sql):
        self.recorded.append(sql)
        return self.results


def test_list_tables_queries_schema():
    stub = Stub([{"tableName": "solar_pv_compare"}])
    result = tools.list_tables(stub, "energy_weather", "default")
    assert result == [{"tableName": "solar_pv_compare"}]
    assert stub.recorded == ["SHOW TABLES IN energy_weather.default"]


def test_table_schema_describes_table():
    stub = Stub()
    tools.table_schema(stub, "energy_weather.default.solar_pv_compare")
    assert stub.recorded == ["DESCRIBE TABLE energy_weather.default.solar_pv_compare"]


def test_run_sql_passes_guardrails():
    stub = Stub()
    tools.run_sql(stub, "SELECT * FROM t")
    assert stub.recorded[0].endswith("LIMIT 1000")


def test_run_sql_rejects_writes():
    stub = Stub()
    with pytest.raises(SqlGuardrailViolation):
        tools.run_sql(stub, "DROP TABLE t")
    assert stub.recorded == []


def test_dq_status_selects_latest_row_per_rule():
    stub = Stub()
    tools.dq_status(stub, "dq.solar_dq_ergebnisse")
    sql = stub.recorded[0]
    assert "dq.solar_dq_ergebnisse" in sql
    assert "ROW_NUMBER()" in sql and "zeitstempel DESC" in sql


def test_dq_rules_returns_catalog():
    stub = Stub([{"regel": "dq_pv_negativ"}])
    result = tools.dq_rules(stub, "dq.solar_dq_regeln")
    assert result == [{"regel": "dq_pv_negativ"}]
    assert stub.recorded == ["SELECT * FROM dq.solar_dq_regeln ORDER BY regel"]
