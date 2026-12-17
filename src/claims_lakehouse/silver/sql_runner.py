"""Load ``.sql`` files, substitute ``${name}`` placeholders, and run them statement by
statement with Spark SQL."""

from __future__ import annotations

import os
import re
from pathlib import Path

_PLACEHOLDER = re.compile(r"\$\{(\w+)\}")


class SqlError(RuntimeError):
    pass


def sql_dir() -> Path:
    """``sql/`` at the repository root (src layout), or SQL_DIR if set."""
    if os.environ.get("SQL_DIR"):
        return Path(os.environ["SQL_DIR"])
    here = Path(__file__).resolve()
    for parent in here.parents:
        if (parent / "sql" / "silver").is_dir():
            return parent / "sql"
    if (Path.cwd() / "sql" / "silver").is_dir():
        return Path.cwd() / "sql"
    raise SqlError("cannot find the sql/ directory (set SQL_DIR)")


def render(text: str, params: dict[str, str]) -> str:
    missing = sorted(set(_PLACEHOLDER.findall(text)) - set(params))
    if missing:
        raise SqlError(f"no value for placeholders {missing}")
    # Only ${name} is substituted: a bare $ (regex anchors such as '^[0-9]+$') stays as is.
    return _PLACEHOLDER.sub(lambda m: params[m.group(1)], text)


def statements(text: str) -> list[str]:
    """Split a SQL script into statements.

    Full-line ``--`` comments are dropped first, so a semicolon inside a comment never
    splits. Statements end with ``;`` at the end of a line. The project's SQL never
    puts a semicolon inside a string literal.
    """
    lines = [ln for ln in text.splitlines() if not ln.lstrip().startswith("--")]
    body = "\n".join(lines)
    parts = re.split(r";[ \t]*(?:\n|$)", body)
    return [p.strip() for p in parts if p.strip()]


def run_file(spark, path: Path, params: dict[str, str]):
    """Run every statement of a file; return the DataFrame of the last one."""
    result = None
    for stmt in statements(render(path.read_text(encoding="utf-8"), params)):
        try:
            result = spark.sql(stmt)
        except Exception as exc:
            first = stmt.splitlines()[0][:100]
            raise SqlError(f"{path.name}: statement starting {first!r} failed: {exc}") from exc
    return result
