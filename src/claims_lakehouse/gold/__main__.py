"""CLI: python -m claims_lakehouse.gold  (rebuild Gold from Silver, print reconciliation)."""

from __future__ import annotations

import sys

from claims_lakehouse.config import ConfigError, Settings


def main(argv: list[str] | None = None) -> int:
    try:
        settings = Settings.from_env()
        from claims_lakehouse.gold.run import run

        report = run(settings)
    except ConfigError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    for key, value in report["summary"].items():
        print(f"{key:40} {value}")
    audit = report["disclosure_audit"]
    print(
        f"{'disclosure audit ok':40} {audit['ok']} ({audit['suppressed_cells']} suppressed cells)"
    )
    return 0 if report["summary"]["balanced"] else 1


if __name__ == "__main__":
    sys.exit(main())
