"""Unity Catalog governance for the Databricks deployment (step 12).

Applies, in order, the SQL files in ``sql/databricks/``:

    10_governance_metadata.sql   comments and tags on schemas, Volumes, tables, columns
    20_grants.sql                least-privilege grants (published Gold marts only)
    30_column_masks.sql          column masks on the exact birth and licence dates
    91_verify_governance.sql     read-only inspection (masks, tags, comments, grants, counts)
    92_verify_mask_enforcement.sql  synthetic probe: a mask is enforced even for the owner

Principals are never written in the SQL. They are passed at run time and checked here:

    pii_reader_group     workspace group whose members see exact dates (checked with
                         is_member(); Free Edition groups are workspace-local)
    analytics_principal  Unity Catalog principal that may read the published Gold marts, or
                         "none" to skip 20_grants.sql. Unity Catalog refuses grants to the
                         system-generated workspace groups, so a Free Edition workspace with
                         one user has no principal to grant to (docs/governance.md)

Run from a machine with a Databricks CLI login (nothing here stores credentials)::

    python -m claims_lakehouse.databricks.governance apply --profile <profile> \\
        --var pii_reader_group=<group> --var analytics_principal=<principal or none>

The governed tag policies used by the metadata file (``sql/databricks/tag_policies/``)
are created once through the CLI before ``apply`` (docs/governance.md).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
from collections.abc import Sequence

from claims_lakehouse.databricks.tasks import MASK_FUNCTION
from claims_lakehouse.silver.sql_runner import render, sql_dir, statements

APPLY_FILES = (
    "10_governance_metadata.sql",
    "20_grants.sql",
    "30_column_masks.sql",
)
VERIFY_FILES = ("91_verify_governance.sql", "92_verify_mask_enforcement.sql")
__all__ = ["MASK_FUNCTION", "GOVERNED_TABLES", "governance_statements", "validate_params"]

# Classification of every table the pipeline creates (tag claims_classification).
#   restricted  exact personal dates (or raw lines that may contain them): owner only
#   internal    row-level or reference data without exact dates: owner only
#   published   aggregated, small-group-suppressed Gold marts: the analytics principal
GOVERNED_TABLES: dict[str, str] = {
    "bronze.policy_period_raw": "restricted",
    "bronze.policy_period_quarantine": "restricted",
    "bronze.claim_type_sample_raw": "internal",
    "silver.policy_period": "internal",
    "silver.policy_period_parse_errors": "restricted",
    "silver.dim_contract_scd2": "internal",
    "silver.claim_type_sample": "internal",
    "silver.batch_log": "internal",
    "restricted.policyholder_dates": "restricted",
    "gold.fact_policy_period": "internal",
    "gold.dim_contract": "internal",
    "gold.dim_renewal_month": "internal",
    "gold.dim_vehicle_band": "internal",
    "gold.dim_driver_band": "internal",
    "gold.dim_area": "internal",
    "gold.dim_channel": "internal",
    "gold.dim_risk_type": "internal",
    "gold.mart_portfolio_monthly": "published",
    "gold.mart_segment": "published",
    "gold.mart_lapse_retention": "published",
    "gold.mart_sensitivity": "published",
    "gold.mart_claim_type_sample": "published",
    "gold.api_segment_metrics": "published",
}
PUBLISHED_TABLES = tuple(t for t, c in GOVERNED_TABLES.items() if c == "published")

REQUIRED_PARAMS = ("catalog", "pii_reader_group", "analytics_principal")
_NAME = re.compile(r"^[A-Za-z0-9_.@+-]{1,128}$")
# Principals that would make a grant account- or metastore-wide.
_BROAD = {"account users", "account_users", "all users"}


class GovernanceError(ValueError):
    pass


def validate_params(params: dict[str, str]) -> dict[str, str]:
    """Refuse missing, placeholder-looking, broad or unsafe principal names."""
    missing = [k for k in REQUIRED_PARAMS if not params.get(k)]
    if missing:
        raise GovernanceError(f"missing --var for {missing}")
    for key in REQUIRED_PARAMS:
        value = params[key]
        if value.strip().lower() in _BROAD:
            raise GovernanceError(f"{key}={value!r} is account-wide; name a narrower principal")
        if not _NAME.match(value):
            raise GovernanceError(
                f"{key}={value!r}: only letters, digits and _ . @ + - are allowed "
                "(no spaces, quotes, backticks or placeholders)"
            )
    if params["analytics_principal"].startswith("_workspace_"):
        raise GovernanceError(
            "Unity Catalog refuses grants to system-generated workspace groups "
            "(UC_SYSTEM_WORKSPACE_GROUP_PERMISSION_UNSUPPORTED); use an account group, a user "
            "or a service principal, or analytics_principal=none"
        )
    return params


def grants_enabled(params: dict[str, str]) -> bool:
    return params.get("analytics_principal", "").strip().lower() != "none"


def governance_statements(files: Sequence[str], params: dict[str, str]) -> list[tuple[str, str]]:
    """(file name, rendered statement) for every statement of the given files.

    With analytics_principal=none, 20_grants.sql is left out (nothing to grant to)."""
    validate_params(params)
    if not grants_enabled(params):
        files = [f for f in files if f != "20_grants.sql"]
    out = []
    for name in files:
        text = (sql_dir() / "databricks" / name).read_text(encoding="utf-8")
        # SQLFluff cannot parse value-less tags ('class.date_of_birth'); those statements
        # carry a trailing "-- noqa: PRS", removed here so the splitter sees the ';'.
        text = _NOQA.sub("", text)
        out.extend((name, stmt) for stmt in statements(render(text, params)))
    return out


_NOQA = re.compile(r"[ \t]*-- noqa\b[^\n]*")


# --------------------------------------------------------------------------- CLI runner


def _cli(cli: str, profile: str, *args: str) -> dict:
    # Fixed argument list to the user's own Databricks CLI, no shell.
    r = subprocess.run(  # noqa: S603
        [cli, *args, "-p", profile, "-o", "json"],
        capture_output=True,
        text=True,
        encoding="utf-8",  # the CLI writes UTF-8; never the Windows code page
        check=False,
    )
    if r.returncode != 0:
        raise GovernanceError(r.stderr.strip()[:500])
    return json.loads(r.stdout or "{}")


def execute(cli: str, profile: str, warehouse_id: str, stmt: str) -> dict:
    body = {"warehouse_id": warehouse_id, "wait_timeout": "50s", "statement": stmt}
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fh:
        json.dump(body, fh)
    try:
        return _cli(cli, profile, "api", "post", "/api/2.0/sql/statements", "--json", "@" + fh.name)
    finally:
        os.unlink(fh.name)


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("action", choices=("apply", "verify", "show"))
    p.add_argument("--profile", required=True, help="Databricks CLI profile (your own login)")
    p.add_argument("--var", action="append", default=[], help="name=value")
    p.add_argument("--cli", default=os.environ.get("DATABRICKS_CLI", "databricks"))
    args = p.parse_args(argv)
    params = {"catalog": "workspace"}
    params.update(dict(v.split("=", 1) for v in args.var))
    files = APPLY_FILES if args.action in ("apply", "show") else VERIFY_FILES
    stmts = governance_statements(files, params)
    if args.action != "verify" and not grants_enabled(params):
        print("analytics_principal=none: 20_grants.sql skipped (no grantable principal)")
    if args.action == "show":
        for name, stmt in stmts:
            print(f"-- {name}\n{stmt};\n")
        return 0
    warehouse_id = _cli(args.cli, args.profile, "warehouses", "list")[0]["id"]
    failed = 0
    for name, stmt in stmts:
        r = execute(args.cli, args.profile, warehouse_id, stmt)
        state = r.get("status", {}).get("state")
        print(f"[{name}] {state}: {' '.join(stmt.split())[:100]}")
        if state != "SUCCEEDED":
            failed += 1
            print("    " + str(r.get("status", {}).get("error", {}).get("message", ""))[:400])
            continue
        cols = [c["name"] for c in r.get("manifest", {}).get("schema", {}).get("columns", [])]
        for row in (r.get("result", {}).get("data_array") or [])[:50]:
            print("    " + " | ".join(f"{c}={v}" for c, v in zip(cols, row, strict=False)))
    print(f"{len(stmts) - failed} of {len(stmts)} statements succeeded")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
