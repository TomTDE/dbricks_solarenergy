"""Connection setup for the Databricks lakehouse.

The connection values are read from the file verbindung.json located next
to this module; its path can be overridden via the DATABRICKS_CONFIG
environment variable. Missing keys fall back to the environment variables
DATABRICKS_HOST, DATABRICKS_HTTP_PATH and DATABRICKS_TOKEN, so operation
without the file remains possible.

The file contains the token in plain text and must never be committed;
.gitignore excludes it. See verbindung.beispiel.json for the format.
The JSON keys (host, http_pfad, token) are part of the config format and
stay unchanged.

The databricks-sql-connector package is imported only when the connection
is established, so the server's core modules remain usable without the
connector installed (guardrails, tools, tests).
"""

import json
import os

STANDARD_FILE = os.path.join(os.path.dirname(__file__), "verbindung.json")

# Keys of the JSON file with the corresponding environment variable as fallback.
_ENV = {
    "host": "DATABRICKS_HOST",
    "http_pfad": "DATABRICKS_HTTP_PATH",
    "token": "DATABRICKS_TOKEN",
}


def read_connection(path: str | None = None) -> dict:
    """Read connection values from the JSON file, environment variables as fallback.

    Expected keys of the file: host, http_pfad, token.

    Args:
        path: optional file path; otherwise DATABRICKS_CONFIG, otherwise
            verbindung.json next to this module.

    Returns a dict with the three keys; missing values are None.
    """
    values = {key: None for key in _ENV}

    file = path or os.environ.get("DATABRICKS_CONFIG") or STANDARD_FILE
    if os.path.exists(file):
        with open(file, encoding="utf-8") as fh:
            loaded = json.load(fh)
        for key in _ENV:
            values[key] = loaded.get(key) or values[key]

    for key, variable in _ENV.items():
        values[key] = values[key] or os.environ.get(variable)
    return values


def sql_connection():
    """Open a connected session to the SQL warehouse."""
    from databricks import sql as databricks_sql

    values = read_connection()
    if not values["host"] or not values["http_pfad"]:
        raise RuntimeError(
            "Neither verbindung.json nor the environment variables provide host "
            "and http_pfad; see verbindung.beispiel.json for the format."
        )

    kwargs = {
        "server_hostname": values["host"],
        "http_path": values["http_pfad"],
    }
    if values["token"]:
        kwargs["access_token"] = values["token"]
    return databricks_sql.connect(**kwargs)


def execute_factory(connection):
    """Build the execution function: SQL in, list of row dicts out.

    The tools in tools.py expect exactly this signature; the tests pass
    a stub instead.
    """

    def execute(sql: str) -> list[dict]:
        with connection.cursor() as cursor:
            cursor.execute(sql)
            columns = [description[0] for description in cursor.description]
            return [dict(zip(columns, row, strict=False)) for row in cursor.fetchall()]

    return execute
