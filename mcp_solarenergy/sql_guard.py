"""Guardrails for read-only SQL against the lakehouse.

This module is deliberately free of third-party dependencies so the
guard logic runs everywhere: in the unit tests, in GitHub Actions and
in the server. Every SQL statement an agent sends to the lakehouse via
the run_sql tool passes this check.

Rules:
- only one statement (no semicolon inside)
- only read-only leading keywords (SELECT, WITH, SHOW, DESCRIBE)
- no write or admin keywords
- SELECT statements get an enforced LIMIT if none is set
"""

import re

MAX_CHARS = 5000
MAX_LIMIT = 1000

ALLOWED_START_KEYWORDS = ("select", "with", "show", "describe", "desc")

# Keywords that must not appear in any accepted statement.
# The check runs at word boundaries, so column names like 'created_at' are
# not falsely matched. String literals containing one of these words are
# also rejected in this version; that is intentionally conservative.
FORBIDDEN_KEYWORDS = (
    "insert",
    "update",
    "delete",
    "drop",
    "create",
    "alter",
    "merge",
    "truncate",
    "copy",
    "grant",
    "revoke",
    "vacuum",
    "optimize",
    "set",
    "reset",
    "refresh",
)

_FORBIDDEN_PATTERN = re.compile(
    r"\b(" + "|".join(FORBIDDEN_KEYWORDS) + r")\b", re.IGNORECASE
)
_LIMIT_PATTERN = re.compile(r"\blimit\s+\d+", re.IGNORECASE)


class SqlGuardrailViolation(ValueError):
    """Statement violates the guardrails."""


def check_sql(sql: str) -> str:
    """Check the statement and add a LIMIT if necessary.

    Returns the allowed, normalized statement or raises
    SqlGuardrailViolation with an explanatory message.
    """
    if not isinstance(sql, str) or not sql.strip():
        raise SqlGuardrailViolation("Empty statement.")
    if len(sql) > MAX_CHARS:
        raise SqlGuardrailViolation(
            f"Statement exceeds {MAX_CHARS} characters and is rejected."
        )

    normalized = sql.strip().rstrip(";").strip()
    if ";" in normalized:
        raise SqlGuardrailViolation(
            "Exactly one statement allowed; multiple statements are rejected."
        )

    start_keyword = normalized.split(None, 1)[0].lower()
    if start_keyword not in ALLOWED_START_KEYWORDS:
        raise SqlGuardrailViolation(
            "Only read-only statements (SELECT, WITH, SHOW, DESCRIBE) are allowed."
        )

    forbidden = _FORBIDDEN_PATTERN.search(normalized)
    if forbidden:
        raise SqlGuardrailViolation(
            f"Keyword '{forbidden.group(1).upper()}' is not allowed in "
            "read-only statements."
        )

    if start_keyword in ("select", "with") and not _LIMIT_PATTERN.search(normalized):
        normalized = f"{normalized}\nLIMIT {MAX_LIMIT}"

    return normalized
