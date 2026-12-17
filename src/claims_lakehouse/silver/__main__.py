"""CLI: python -m claims_lakehouse.silver  (merge new Bronze batches into Silver)."""

from __future__ import annotations

import sys

from claims_lakehouse.config import ConfigError, Settings


def main(argv: list[str] | None = None) -> int:
    try:
        settings = Settings.from_env()
        from claims_lakehouse.silver.run import run

        report = run(settings)
    except ConfigError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    s = report["summary"]
    print(f"batches merged this run: {len(report['run']['batches_processed_this_run'])}")
    for key, value in s.items():
        print(f"{key:40} {value}")
    return 0 if s["balanced"] else 1


if __name__ == "__main__":
    sys.exit(main())
