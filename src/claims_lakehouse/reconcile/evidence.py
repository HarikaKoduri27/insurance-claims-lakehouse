"""Aggregate-only evidence: the guard that keeps record-level data out of Git, and the
renderer that turns the evidence JSON into the tables of docs/reconciliation.md.

The committed evidence file may hold counts, totals, statuses and check results only.
``assert_aggregate_only`` rejects anything shaped like a record: identifier or
personal-date keys, exact dates in values, long lists, deep nesting, long strings.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
EVIDENCE_FILE = ROOT / "docs" / "evidence" / "reconciliation_summary.json"
REPORT_FILE = ROOT / "docs" / "reconciliation.md"

TOP_LEVEL_KEYS = frozenset(
    {
        "schema_version",
        "content",
        "record_origin",
        "data_cutoff",
        "min_contracts",
        "source",
        "landing",
        "bronze",
        "silver",
        "gold",
        "stages",
        "batches",
        "idempotency",
        "scd2",
        "leakage",
        "privacy",
        "suppression",
        "claim_type_sample",
        "populations",
        "gates",
        "test_runs",
    }
)
# Key fragments that identify a record or a person. Matched against lower-cased keys.
FORBIDDEN_KEY_PARTS = (
    "contract_id",
    "policy_id",
    "customer",
    "birth",
    "licence_date",
    "date_driving",
    "date_start",
    "date_last_renewal",
    "date_next_renewal",
    "date_lapse",
    "period_start_date",
    "period_end_date",
    "effective_from",
    "effective_to",
    "source_line",
    "raw_line",
    "email",
    "phone",
    "address",
)
FORBIDDEN_KEYS = frozenset({"id", "ids", "row", "rows_sample", "records", "record"})
DATE_PATTERNS = (
    re.compile(r"\b(19|20)\d{2}-\d{2}-\d{2}\b"),
    re.compile(r"\b\d{1,2}/\d{1,2}/(19|20)\d{2}\b"),
)
DATE_VALUE_KEYS = frozenset({"data_cutoff"})  # pipeline parameters, not personal dates
MAX_LIST = 64
MAX_DEPTH = 6
MAX_STRING = 400


class EvidenceError(ValueError):
    """The evidence would contain record-level or personal data."""


def assert_aggregate_only(evidence: dict) -> None:
    unknown = set(evidence) - TOP_LEVEL_KEYS
    if unknown:
        raise EvidenceError(f"unexpected top-level keys: {sorted(unknown)}")
    _check(evidence, "$", 0, None)


def _check(value, path: str, depth: int, key: str | None) -> None:
    if depth > MAX_DEPTH:
        raise EvidenceError(f"{path}: nested deeper than {MAX_DEPTH}")
    if isinstance(value, dict):
        for k, v in value.items():
            if not isinstance(k, str):
                raise EvidenceError(f"{path}: non-string key {k!r}")
            low = k.lower()
            if low in FORBIDDEN_KEYS or any(part in low for part in FORBIDDEN_KEY_PARTS):
                raise EvidenceError(f"{path}.{k}: record-level or personal key")
            _check(v, f"{path}.{k}", depth + 1, k)
    elif isinstance(value, list):
        if len(value) > MAX_LIST:
            raise EvidenceError(f"{path}: list of {len(value)} items (max {MAX_LIST})")
        for i, v in enumerate(value):
            _check(v, f"{path}[{i}]", depth + 1, key)
    elif isinstance(value, str):
        if len(value) > MAX_STRING:
            raise EvidenceError(f"{path}: string longer than {MAX_STRING}")
        if key not in DATE_VALUE_KEYS and any(p.search(value) for p in DATE_PATTERNS):
            raise EvidenceError(f"{path}: contains an exact date")
    elif value is not None and not isinstance(value, bool | int | float):
        raise EvidenceError(f"{path}: unsupported type {type(value).__name__}")


def write_evidence(evidence: dict, path: Path = EVIDENCE_FILE) -> None:
    assert_aggregate_only(evidence)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(evidence, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    tmp.replace(path)


def load_evidence(path: Path = EVIDENCE_FILE) -> dict:
    evidence = json.loads(path.read_text(encoding="utf-8"))
    assert_aggregate_only(evidence)
    return evidence


# ------------------------------------------------------------------ rendering


def _n(v) -> str:
    if v is None:
        return "–"
    if isinstance(v, bool):
        return "yes" if v else "no"
    if isinstance(v, int):
        return f"{v:,}"
    if isinstance(v, float):
        return f"{v:,.2f}"
    if isinstance(v, str) and re.fullmatch(r"-?\d+\.\d+", v):
        whole, frac = v.split(".")
        return f"{int(whole):,}.{frac}"
    return str(v)


def _r(v, digits: int = 4) -> str:
    return "–" if v is None else f"{v:.{digits}f}"


def _table(header: list[str], rows: list[list]) -> str:
    out = ["| " + " | ".join(header) + " |", "|" + "|".join("---" for _ in header) + "|"]
    out += ["| " + " | ".join(_n(c) for c in r) + " |" for r in rows]
    return "\n".join(out)


def render_blocks(ev: dict) -> dict[str, str]:
    blocks: dict[str, str] = {}

    gates = list(ev["gates"]) + list((ev.get("test_runs") or {}).get("gates", []))
    counts = {
        s: sum(1 for g in gates if g["status"] == s) for s in ("PASS", "FAIL", "NOT IMPLEMENTED")
    }
    blocks["gates"] = (
        f"**{counts['PASS']} PASS · {counts['FAIL']} FAIL · {counts['NOT IMPLEMENTED']} NOT IMPLEMENTED**"
        + ("" if ev.get("test_runs") else " (test-run gates not attested yet)")
        + "\n\n"
        + _table(
            ["#", "Check", "Expected", "Actual", "Status", "Evidence"],
            [
                [
                    g["gate"],
                    g["check"],
                    g["expected"],
                    g["actual"],
                    f"**{g['status']}**",
                    g["evidence"],
                ]
                for g in gates
            ],
        )
    )

    blocks["stages"] = _table(
        [
            "Stage",
            "Rows",
            "Premium €",
            "Claim cost €",
            "Exposure (years)",
            "Difference to previous stage and explanation",
        ],
        [
            [
                s["stage"],
                s["rows"],
                s["premium"],
                s["claims_cost"],
                s["exposure_years"],
                s["explanation"],
            ]
            for s in ev["stages"]
        ],
    )

    sample = ev["claim_type_sample"]
    blocks["sample"] = _table(
        ["Stage", "Rows", "Cost by type €", "Explanation"],
        [[s["stage"], s["rows"], s["cost_by_type"], s["explanation"]] for s in sample["stages"]],
    )

    pops = ev["populations"]
    blocks["populations"] = _table(
        [
            "Scope",
            "Population",
            "Periods",
            "Premium €",
            "Claim cost €",
            "Claims",
            "Exposure",
            "Claims ratio",
            "Frequency",
            "Ties to Silver",
        ],
        [
            [
                p["scope"],
                p["population"],
                p["periods"],
                p["premium"],
                p["claims_cost"],
                p["claims_count"],
                p["exposure_years"],
                _r(p["claims_ratio"]),
                _r(p["claim_frequency"]),
                p["ties_to_silver"],
            ]
            for p in pops
        ],
    )

    b = ev["batches"]
    blocks["batches"] = (
        f"**{b['balanced']}/{b['count']} batches balanced** at every layer "
        f"(source = landed + quarantined; Bronze = landed; Bronze quarantine = quarantined; "
        f"Silver + parse errors = Bronze).\n\n"
        + _table(
            [
                "Renewal month",
                "Source",
                "Landed",
                "Quarantined",
                "Bronze",
                "Bronze quarantine",
                "Silver",
                "Parse errors",
                "Balanced",
            ],
            [
                [
                    m["month"],
                    m["source_rows"],
                    m["landed_rows"],
                    m["quarantined_rows"],
                    m["bronze_rows"],
                    m["bronze_quarantine_rows"],
                    m["silver_rows"],
                    m["parse_error_rows"],
                    m["balanced"],
                ]
                for m in b["by_month"]
            ],
        )
    )

    i = ev["idempotency"]
    blocks["idempotency"] = _table(
        ["Layer", "First run", "Rerun", "Evidence"],
        [
            [layer["layer"], layer["first_run"], layer["rerun"], layer["evidence"]]
            for layer in i["layers"]
        ],
    )

    sc = ev["scd2"]
    lk = ev["leakage"]
    pv = ev["privacy"]
    su = ev["suppression"]
    blocks["controls"] = "\n".join(
        [
            "| Control | Result |",
            "|---|---|",
            f"| SCD2 versions / contracts / current versions | {_n(sc['versions'])} / {_n(sc['contracts'])} / {_n(sc['current_versions'])} |",
            f"| Overlapping version pairs | {_n(sc['overlapping_version_pairs'])} |",
            f"| Contracts without exactly one current version | {_n(sc['contracts_without_exactly_one_current'])} |",
            f"| Empty or inverted effective ranges | {_n(sc['empty_or_inverted_ranges'])} |",
            f"| Fact rows checked / without exactly one version / with the wrong version | {_n(sc['fact_rows_checked'])} / {_n(sc['fact_rows_without_exactly_one_version'])} / {_n(sc['fact_rows_with_wrong_version'])} |",
            f"| Leakage: rows whose `prior_*` features differ from an independent recompute over strictly earlier periods | {_n(lk['prior_feature_mismatches'])} of {_n(lk['rows_checked'])} |",
            f"| Leakage: first periods with non-zero prior features | {_n(lk['first_period_nonzero_prior'])} |",
            f"| Leakage: feature allow-list overlaps targets / excluded columns | {_n(lk['feature_target_overlap'])} / {_n(lk['feature_excluded_overlap'])} |",
            f"| Leakage: Bronze-only snapshot columns in Silver | {_n(lk['bronze_only_columns_in_silver'])} |",
            f"| Privacy: exact dates in `silver.policy_period` / in Gold tables | {_n(pv['silver_exact_date_columns'])} / {_n(pv['gold_exact_date_or_age_columns'])} |",
            f"| Privacy: restricted date rows = Silver contracts | {_n(pv['restricted_date_rows'])} = {_n(pv['silver_contracts'])} |",
            f"| Suppression: cells / below {su['min_contracts']} / complementary | {_n(su['cells'])} / {_n(su['suppressed_below_min'])} / {_n(su['suppressed_complementary'])} |",
            f"| Suppression: smallest published cell (contracts) | {_n(su['min_published_contracts'])} |",
            f"| Suppression audit: recoverable cells / small unions | {_n(su['recoverable_cells'])} / {_n(su['recoverable_small_unions'])} |",
        ]
    )
    return blocks


def apply_blocks(text: str, blocks: dict[str, str]) -> str:
    for name, body in blocks.items():
        start, end = f"<!-- BEGIN GENERATED: {name} -->", f"<!-- END GENERATED: {name} -->"
        if start not in text or end not in text:
            raise EvidenceError(f"report has no generated block '{name}'")
        head, rest = text.split(start, 1)
        _, tail = rest.split(end, 1)
        text = f"{head}{start}\n{body}\n{end}{tail}"
    return text


def render_report(ev: dict, path: Path = REPORT_FILE) -> bool:
    """Rewrite the generated blocks of the report; returns True if the file changed."""
    old = path.read_text(encoding="utf-8")
    new = apply_blocks(old, render_blocks(ev))
    if new != old:
        path.write_text(new, encoding="utf-8")
    return new != old
