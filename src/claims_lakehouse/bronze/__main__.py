"""CLI: python -m claims_lakehouse.bronze  (local Delta OSS runner)."""

from __future__ import annotations

import sys

from claims_lakehouse.bronze import plan
from claims_lakehouse.config import ConfigError, Settings


def main(argv: list[str] | None = None) -> int:
    try:
        settings = Settings.from_env()
        from claims_lakehouse.bronze.ingest import run

        report = run(settings)
    except (ConfigError, plan.BronzeError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    results = report["runs"]
    print(f"{'table':26} {'batch_id':26} {'status':26} {'rows':>6} {'seq':>4} {'ooo':>4}")
    for r in results:
        print(
            f"{r['table']:26} {r['batch_id']:26} {r['status']:26} {r['rows']:6d} "
            f"{r['arrival_seq']:4d} {'yes' if r['out_of_order'] else '':>4}"
        )
    recovered = [r for r in results if r["status"] == "skipped_already_in_bronze"]
    if recovered:
        print(f"already in Bronze (skipped): {len(recovered)} files")
    s = report["summary"]
    new = sum(1 for r in results if r["status"] == "ingested")
    print(
        f"\nfiles ingested this run: {new}\n"
        f"source={s['source_rows']} landed={s['landed_rows']} bronze={s['bronze_rows']} "
        f"(rescued={s['bronze_rescued_rows']}) quarantine landing={s['landing_quarantined_rows']} "
        f"bronze={s['bronze_quarantine_rows']} rejected={s['landing_rejected_rows']}\n"
        f"{s['equation']}: {s['source_rows']} = {s['bronze_rows']} + "
        f"{s['bronze_quarantine_rows']} + {s['landing_rejected_rows']} "
        f"-> balanced={s['balanced']}\n"
        f"claim_type_sample: landed={s['claim_type_sample']['landed_rows']} "
        f"bronze={s['claim_type_sample']['bronze_rows']}"
    )
    return 0 if s["balanced"] else 1


if __name__ == "__main__":
    sys.exit(main())
