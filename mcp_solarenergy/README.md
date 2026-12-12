# mcp_solarenergy: MCP server on top of the solar lakehouse

Read-only access for agentic clients (Vibe Code CLI, Claude Code, Cursor, Vibe Work) to the solar pipeline's Databricks lakehouse, including agentic data quality: an agent can query and explain the pipeline's data quality status without receiving write permissions.

## Tools

| Tool | Effect |
| --- | --- |
| list_tables | all tables of the schema energy_weather.default |
| table_schema | columns and types of a table |
| run_sql | guarded SELECT statement (guardrails: read-only, LIMIT enforced, single statement, character limit) |
| dq_status | latest check status per data quality rule from solar_dq_ergebnisse |
| dq_rules | rule catalog with thresholds from solar_dq_regeln |

The two DQ tables are created in the dbricks_solarenergy repository by task 06_quality.py; the server only reads them.

## Local operation (stdio)

```
export DATABRICKS_HOST=<workspace-host>
export DATABRICKS_HTTP_PATH=<sql-warehouse-path>
export DATABRICKS_TOKEN=<personal access token>
python server.py
```

Sign-in as preparation (token from the workspace or via CLI login): the Databricks CLI provides the values with `databricks auth env`.

### Vibe Code CLI

Register an MCP server in the configuration file (config.toml). `command` can be
any Python that has the requirements installed — typically the interpreter of
a dedicated virtual environment:

```toml
[mcp_servers.solar_lakehouse]
command = "/path/to/venv/bin/python"
args = ["/path/to/mcp_solarenergy/server.py"]
```

Credentials come from either of two sources (no secrets in the config needed):

1. `verbindung.json` next to `server.py` (gitignored; see
   `verbindung.example.json` for the format with `host`, `http_pfad`,
   `token`). The path can be overridden via the `DATABRICKS_CONFIG`
   environment variable.
2. Environment variables, e.g. exported via `databricks auth env` in the
   shell that starts Vibe:

```toml
[mcp_servers.solar_lakehouse]
command = "/path/to/venv/bin/python"
args = ["/path/to/mcp_solarenergy/server.py"]
env = { DATABRICKS_HOST = "...", DATABRICKS_HTTP_PATH = "...", DATABRICKS_TOKEN = "..." }
```

### Claude Code

```
claude mcp add solar_lakehouse -- python /path/to/server.py
```

### Cursor

Add a stdio entry with the same command and args to the MCP configuration (JSON).

## Operation on Databricks Apps (Streamable HTTP)

```
MCP_TRANSPORT=http MCP_PORT=8000 python server.py
```

Deployment on Databricks Apps via the MCP Server starter template (name with mcp- prefix); there the platform provides user OAuth, so no personal token is needed. The app address allows two further connections:

- Vibe Work as a custom MCP connector: Connectors, Add Connector, Custom MCP Connector, app server URL.
- External coding agents (Cursor, Claude Desktop) via the HTTPS address.

## Tests and guardrails

```
make test    # guardrails and tools with a stub, without Databricks
make lint
```

The guardrail logic in sql_guard.py is free of third-party dependencies; the tools in tools.py receive the query function as a callable and are therefore testable without a connection. The CI workflow checks, besides lint and tests, that the server remains importable with the production dependencies.

## Documentation

- docs/adr-001-mcp-hosting.md: comparison of the three operating modes (local stdio, Databricks Apps, managed Genie Agent MCP).
