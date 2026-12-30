"""Everything specific to Snowflake SQL types. Another database needs its own version of this file and the templates."""
from __future__ import annotations

import re


def quote(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _number(type_: str) -> tuple[str, str] | None:
    if type_ == "integer":
        return "38", "0"
    m = re.fullmatch(r"decimal\((\d+),(\d+)\)", type_)
    return (m[1], m[2]) if m else None


def cast(column: str, type_: str) -> str:
    """Typed value; fails on a bad value."""
    return _cast(column, type_, "")


def try_cast(column: str, type_: str) -> str:
    """Typed value; NULL on a bad value, so the bad rows can be counted."""
    return _cast(column, type_, "TRY_")


def is_bad_value(column: str, type_: str) -> str:
    """True when a value does not convert, or a number would lose decimals by rounding."""
    typed, text = try_cast(column, type_), f"NULLIF(TRIM({column}), '')"
    rounded = f" OR TRY_TO_NUMBER({text}, 38, 12) <> {typed}" if _number(type_) else ""
    return f"({text} IS NOT NULL AND ({typed} IS NULL{rounded}))"


def _cast(column: str, type_: str, prefix: str) -> str:
    text = f"NULLIF(TRIM({column}), '')"
    if number := _number(type_):
        return f"{prefix}TO_NUMBER({text}, {number[0]}, {number[1]})"
    if type_ == "date":
        return f"{prefix}TO_DATE({text}, 'YYYY-MM-DD')"
    if type_ == "timestamp":
        return f"{prefix}TO_TIMESTAMP_NTZ({text})"
    if type_ == "boolean":
        return f"{prefix}TO_BOOLEAN({text})"
    return text
