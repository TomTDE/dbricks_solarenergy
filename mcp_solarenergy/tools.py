"""Tools of the MCP server on top of the solar lakehouse.

All functions receive the query execution as a callable, so they are
testable without a Databricks connection (the tests pass a stub).
The server wires the functions to the real connection.

The tools cover two groups:
- Reading: list tables, retrieve schema, run guarded SQL
- Data quality: latest check status per rule, rule catalog
"""

from sql_guard import check_sql

STANDARD_DQ_RESULTS = "solar_dq_ergebnisse"
STANDARD_DQ_RULES = "solar_dq_regeln"


def list_tables(execute, catalog: str, schema: str) -> list[dict]:
    """List all tables of a schema."""
    return execute(f"SHOW TABLES IN {catalog}.{schema}")


def table_schema(execute, table: str) -> list[dict]:
    """Retrieve the columns and types of a table."""
    return execute(f"DESCRIBE TABLE {table}")


def run_sql(execute, sql: str) -> list[dict]:
    """Run a guarded, read-only SQL statement."""
    return execute(check_sql(sql))


def dq_status(execute, dq_table: str = STANDARD_DQ_RESULTS) -> list[dict]:
    """Retrieve the latest check status per data quality rule."""
    sql = (
        f"SELECT regel, status, verletzte_zeilen, gepruefte_zeilen, zeitstempel\n"
        f"FROM (\n"
        f"  SELECT *, ROW_NUMBER() OVER (\n"
        f"    PARTITION BY regel ORDER BY zeitstempel DESC\n"
        f"  ) AS zeilennummer\n"
        f"  FROM {dq_table}\n"
        f")\n"
        f"WHERE zeilennummer = 1\n"
        f"ORDER BY regel"
    )
    return execute(sql)


def dq_rules(execute, rules_table: str = STANDARD_DQ_RULES) -> list[dict]:
    """Retrieve the catalog of data quality rules with thresholds."""
    return execute(f"SELECT * FROM {rules_table} ORDER BY regel")
