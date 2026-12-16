"""CLI: python -m claims_lakehouse.land [--through YYYY-MM | --batch YYYY-MM] [--replace]"""

from __future__ import annotations

import argparse
import sys

from claims_lakehouse.config import ConfigError, Settings
from claims_lakehouse.land.replay import LandingError, run


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m claims_lakehouse.land",
        description="Replay the verified source file into renewal-month landing batches.",
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--through", metavar="YYYY-MM", help="land every month up to this one")
    group.add_argument("--batch", metavar="YYYY-MM", help="land (or re-verify) one month only")
    parser.add_argument("--replace", action="store_true", help="overwrite a conflicting batch")
    parser.add_argument("--no-sample", action="store_true", help="skip the claim-type sample")
    args = parser.parse_args(argv)

    try:
        settings = Settings.from_env()
        report = run(
            settings,
            through=args.through,
            only=args.batch,
            replace=args.replace,
            include_sample=not args.no_sample,
        )
    except (ConfigError, LandingError, NotImplementedError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    print(f"{'batch_id':26} {'status':15} {'source':>7} {'landed':>7} {'quar.':>6}")
    for b in report["batches"]:
        print(
            f"{b['batch_id']:26} {b['status']:15} {b['source_rows']:7d} "
            f"{b['landed_rows']:7d} {b['quarantined_rows']:6d}"
        )
    s = report["summary"]
    print(
        f"\nsource={s['source_rows']} landed={s['landed_rows']} "
        f"quarantined={s['quarantined_rows']} "
        f"rejected={s['rejected_rows']} batches={s['batches_landed']}/{s['batches_in_source']} "
        f"balanced={s['balanced']}"
    )
    if s["claim_type_sample"]:
        c = s["claim_type_sample"]
        print(f"claim_type_sample: rows={c['landed_rows']} duplicate_rows={c['duplicate_rows']}")
    print(f"control files: {settings.landing_dir / '_control'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
