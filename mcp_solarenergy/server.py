"""MCP server on top of the DWD solar lakehouse.

Provides agentic access to the solar pipeline's Unity Catalog lakehouse:
read tables and schemas, run guarded SQL, and query the data quality
status. All access is read-only.

Transport:
- local (default): stdio, operated by an MCP-capable agent
  (Vibe Code CLI, Claude Code, Cursor)
- remote: streamable HTTP, operated on Databricks Apps; Vibe Work also
  connects there as a custom MCP connector.

Start:
    DATABRICKS_HOST=... DATABRICKS_HTTP_PATH=... DATABRICKS_TOKEN=... \
        python server.py
    # remote on Databricks Apps:
    MCP_TRANSPORT=http MCP_PORT=8000 python server.py
"""

import os

import lakehouse
import tools

CATALOG = os.environ.get("DATABRICKS_CATALOG", "energy_weather")
SCHEMA = os.environ.get("DATABRICKS_SCHEMA", "default")
DQ_RESULTS = f"{CATALOG}.{SCHEMA}.solar_dq_ergebnisse"
DQ_RULES = f"{CATALOG}.{SCHEMA}.solar_dq_regeln"


def _execute():
    """Fresh query function per tool call; connections are pooled by the connector."""
    return lakehouse.execute_factory(lakehouse.sql_connection())


def _build_server():
    from mcp.server import MCPServer

    mcp = MCPServer(
        "solar-lakehouse",
        instructions=(
            "Read-only access to the DWD solar lakehouse (Databricks Unity "
            "Catalog). Use list_tables and table_schema to explore, "
            "run_sql for guarded SELECT statements, and dq_status "
            "and dq_rules for the pipeline's data quality status."
        ),
    )

    @mcp.tool()
    def list_tables() -> list[dict]:
        """List all tables of the solar schema in the lakehouse."""
        return tools.list_tables(_execute(), CATALOG, SCHEMA)

    @mcp.tool()
    def table_schema(table: str) -> list[dict]:
        """Retrieve the columns and types of a table.

        Args:
            table: fully qualified name, e.g. energy_weather.default.solar_pv_compare
        """
        return tools.table_schema(_execute(), table)

    @mcp.tool()
    def run_sql(sql: str) -> list[dict]:
        """Run a guarded, read-only SQL statement.

        Only SELECT, WITH, SHOW, DESCRIBE; a LIMIT is enforced.

        Args:
            sql: the statement to execute
        """
        return tools.run_sql(_execute(), sql)

    @mcp.tool()
    def dq_status() -> list[dict]:
        """Retrieve the latest data quality status per rule."""
        return tools.dq_status(_execute(), DQ_RESULTS)

    @mcp.tool()
    def dq_rules() -> list[dict]:
        """Retrieve the catalog of data quality rules with thresholds."""
        return tools.dq_rules(_execute(), DQ_RULES)

    return mcp


def main() -> None:
    mcp = _build_server()
    transport = os.environ.get("MCP_TRANSPORT", "stdio").lower()
    if transport in ("http", "streamable-http"):
        port = int(os.environ.get("MCP_PORT", "8000"))
        mcp.settings.host = os.environ.get("MCP_HOST", "0.0.0.0")
        mcp.settings.port = port
        mcp.run(transport="streamable-http")
    else:
        mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
