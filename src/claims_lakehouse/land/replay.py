"""Replay the source policy-period file into date-partitioned landing batches.

This is a deterministic replay of historical records, not a CDC feed:

* rows are grouped by the calendar month of ``Date_last_renewal`` and landed in
  chronological order under ``renewal_year=YYYY/renewal_month=MM/``;
* each landed data file holds the source header and the source lines **byte for byte**;
  metadata goes into a separate ``_batch.json``;
* rows that fail a business rule go to a quarantine file with reason codes; rows that
  cannot be read or placed in a partition go to a rejected file; nothing is dropped;
* re-running a batch is a no-op (same ``batch_id`` + verified checksums), so the landed
  record count never grows on rerun.
"""

from __future__ import annotations

import csv
import hashlib
import json
import os
import shutil
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path

from claims_lakehouse.config import Settings

MAIN_FILE = "Motor vehicle insurance data.csv"
SAMPLE_FILE = "sample type claim.csv"
DELIMITER = ";"
PIPELINE_STEP = "landing-v1"

MAIN_HEADER = (
    "ID", "Date_start_contract", "Date_last_renewal", "Date_next_renewal", "Date_birth",
    "Date_driving_licence", "Distribution_channel", "Seniority", "Policies_in_force",
    "Max_policies", "Max_products", "Lapse", "Date_lapse", "Payment", "Premium",
    "Cost_claims_year", "N_claims_year", "N_claims_history", "R_Claims_history",
    "Type_risk", "Area", "Second_driver", "Year_matriculation", "Power",
    "Cylinder_capacity", "Value_vehicle", "N_doors", "Type_fuel", "Length", "Weight",
)  # fmt: skip
SAMPLE_HEADER = ("ID", "Cost_claims_year", "Cost_claims_by_type", "Claims_type")

# Business-rule failures: the row is readable but must not flow downstream unreviewed.
QUARANTINE_REASONS = {
    "START_AFTER_RENEWAL": "Date_start_contract is after Date_last_renewal",
    "LICENCE_AFTER_RENEWAL": "Date_driving_licence is after Date_last_renewal",
    "INVALID_DATE": "a date column other than Date_last_renewal is not DD/MM/YYYY",
}
# Structural failures: the row cannot be read or assigned to a partition.
REJECT_REASONS = {
    "NOT_UTF8": "line is not valid UTF-8",
    "FIELD_COUNT_MISMATCH": "number of fields differs from the header",
    "UNREADABLE_RENEWAL_DATE": "Date_last_renewal is not DD/MM/YYYY",
}
RECORD_ORIGINS = ("source", "synthetic_fixture")


class LandingError(RuntimeError):
    pass


class SchemaMismatchError(LandingError):
    pass


class BatchConflictError(LandingError):
    pass


class LandingIntegrityError(LandingError):
    pass


# ---------------------------------------------------------------- parsing


def parse_source_date(value: str) -> date:
    """Strict DD/MM/YYYY, the only format the source uses."""
    return datetime.strptime(value, "%d/%m/%Y").date()


def renewal_partition(value: str) -> tuple[int, int]:
    """(renewal_year, renewal_month) for a Date_last_renewal source value."""
    d = parse_source_date(value)
    return d.year, d.month


def quarantine_reasons(fields: dict[str, str]) -> tuple[str, ...]:
    """Reason codes for a readable row; empty tuple means the row lands normally.

    Structural gaps (Power=0, missing Type_fuel/Length, N_doors=0 on motorbikes and
    agricultural vehicles) are deliberately NOT checked here: they are documented
    properties of the source, not errors (DD-016).
    """
    renewal = parse_source_date(fields["Date_last_renewal"])
    reasons: list[str] = []
    parsed: dict[str, date] = {}
    for col in ("Date_start_contract", "Date_next_renewal", "Date_birth", "Date_driving_licence"):
        try:
            parsed[col] = parse_source_date(fields[col])
        except ValueError:
            reasons.append("INVALID_DATE")
    if fields["Date_lapse"]:
        try:
            parse_source_date(fields["Date_lapse"])
        except ValueError:
            reasons.append("INVALID_DATE")
    if "Date_start_contract" in parsed and parsed["Date_start_contract"] > renewal:
        reasons.append("START_AFTER_RENEWAL")
    if "Date_driving_licence" in parsed and parsed["Date_driving_licence"] > renewal:
        reasons.append("LICENCE_AFTER_RENEWAL")
    return tuple(dict.fromkeys(reasons))  # de-duplicate, keep order


@dataclass(frozen=True)
class SourceRow:
    line_number: int  # 1-based line in the source file (header = 1)
    raw: bytes  # the exact source line, including its line ending
    fields: dict[str, str]


@dataclass
class BatchPlan:
    year: int
    month: int
    landed: list[SourceRow] = field(default_factory=list)
    quarantined: list[tuple[SourceRow, tuple[str, ...]]] = field(default_factory=list)

    @property
    def key(self) -> str:
        return f"{self.year:04d}{self.month:02d}"

    @property
    def label(self) -> str:
        return f"{self.year:04d}-{self.month:02d}"

    @property
    def source_rows(self) -> int:
        return len(self.landed) + len(self.quarantined)


@dataclass
class SourcePlan:
    header: bytes
    batches: list[BatchPlan]  # chronological
    rejected: list[tuple[int, bytes, str]]  # (line_number, raw, reason)
    total_rows: int


def split_lines(data: bytes) -> list[bytes]:
    return data.splitlines(keepends=True)


def ensure_line_ending(raw: bytes, ending: bytes) -> bytes:
    return raw if raw.endswith((b"\n", b"\r")) else raw + ending


def plan_source(path: Path) -> SourcePlan:
    """Read the source file and assign every row to a batch, quarantine or reject."""
    lines = split_lines(path.read_bytes())
    if not lines:
        raise SchemaMismatchError(f"{path.name}: file is empty")
    header = lines[0]
    columns = tuple(header.decode("utf-8-sig").rstrip("\r\n").split(DELIMITER))
    if columns != MAIN_HEADER:
        raise SchemaMismatchError(f"{path.name}: header differs from the expected 30 columns")

    batches: dict[tuple[int, int], BatchPlan] = {}
    rejected: list[tuple[int, bytes, str]] = []
    total = 0
    for number, raw in enumerate(lines[1:], start=2):
        if not raw.strip():
            continue  # blank line: not a record
        total += 1
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            rejected.append((number, raw, "NOT_UTF8"))
            continue
        values = text.rstrip("\r\n").split(DELIMITER)
        if len(values) != len(MAIN_HEADER):
            rejected.append((number, raw, "FIELD_COUNT_MISMATCH"))
            continue
        fields = dict(zip(MAIN_HEADER, values, strict=True))
        try:
            year, month = renewal_partition(fields["Date_last_renewal"])
        except ValueError:
            rejected.append((number, raw, "UNREADABLE_RENEWAL_DATE"))
            continue
        row = SourceRow(number, raw, fields)
        plan = batches.setdefault((year, month), BatchPlan(year, month))
        reasons = quarantine_reasons(fields)
        if reasons:
            plan.quarantined.append((row, reasons))
        else:
            plan.landed.append(row)
    ordered = [batches[k] for k in sorted(batches)]
    return SourcePlan(header=header, batches=ordered, rejected=rejected, total_rows=total)


# ---------------------------------------------------------------- file helpers


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    return sha256_bytes(path.read_bytes())


def atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def atomic_write_json(path: Path, payload: dict) -> None:
    atomic_write(path, (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8"))


def line_ending_of(header: bytes) -> bytes:
    return b"\r\n" if header.endswith(b"\r\n") else b"\n"


# ---------------------------------------------------------------- landing


@dataclass
class LandingContext:
    landing_dir: Path
    source_file: str
    source_sha256: str
    header: bytes
    record_origin: str
    now: str  # ISO UTC timestamp for batches landed in this run

    @property
    def sha12(self) -> str:
        return self.source_sha256[:12]


def batch_dir(landing_dir: Path, year: int, month: int) -> Path:
    return landing_dir / "policy_period" / f"renewal_year={year:04d}" / f"renewal_month={month:02d}"


def quarantine_dir(landing_dir: Path, year: int, month: int) -> Path:
    return (
        landing_dir
        / "quarantine"
        / "policy_period"
        / f"renewal_year={year:04d}"
        / f"renewal_month={month:02d}"
    )


def _verify_existing(meta: dict, part_dir: Path, q_dir: Path) -> None:
    landed = part_dir / meta["landed_file"]
    if not landed.is_file() or sha256_file(landed) != meta["landed_sha256"]:
        raise LandingIntegrityError(f"{meta['batch_id']}: landed file missing or altered")
    if meta.get("quarantine_file"):
        qfile = q_dir / meta["quarantine_file"]
        if not qfile.is_file() or sha256_file(qfile) != meta["quarantine_sha256"]:
            raise LandingIntegrityError(f"{meta['batch_id']}: quarantine file missing or altered")


def land_batch(plan: BatchPlan, ctx: LandingContext, replace: bool = False) -> dict:
    """Land one renewal-month batch. Returns its metadata plus a ``status`` field."""
    batch_id = f"pp-{plan.key}-{ctx.sha12}"
    part_dir = batch_dir(ctx.landing_dir, plan.year, plan.month)
    q_dir = quarantine_dir(ctx.landing_dir, plan.year, plan.month)
    meta_path = part_dir / "_batch.json"

    if meta_path.is_file():
        existing = json.loads(meta_path.read_text(encoding="utf-8"))
        if existing["batch_id"] == batch_id:
            _verify_existing(existing, part_dir, q_dir)
            return {**existing, "status": "already_landed"}
        if not replace:
            raise BatchConflictError(
                f"{plan.label}: partition holds {existing['batch_id']}, source gives {batch_id}. "
                "The source changed; rerun with --replace to overwrite this partition."
            )
        shutil.rmtree(part_dir)
        shutil.rmtree(q_dir, ignore_errors=True)

    eol = line_ending_of(ctx.header)
    landed_bytes = ctx.header + b"".join(ensure_line_ending(r.raw, eol) for r in plan.landed)
    landed_name = f"part-{plan.key}.csv"
    atomic_write(part_dir / landed_name, landed_bytes)

    quarantine_name = quarantine_sha = None
    if plan.quarantined:
        q_header = ctx.header.rstrip(b"\r\n") + b";dq_reason_codes;source_line_number" + eol
        q_rows = [
            row.raw.rstrip(b"\r\n") + f";{'|'.join(reasons)};{row.line_number}".encode() + eol
            for row, reasons in plan.quarantined
        ]
        q_bytes = q_header + b"".join(q_rows)
        quarantine_name = f"quarantine-{plan.key}.csv"
        atomic_write(q_dir / quarantine_name, q_bytes)
        quarantine_sha = sha256_bytes(q_bytes)

    all_rows = plan.landed + [r for r, _ in plan.quarantined]
    line_counts = Counter(r.raw.rstrip(b"\r\n") for r in all_rows)
    key_counts = Counter((r.fields["ID"], r.fields["Date_last_renewal"]) for r in all_rows)
    reason_counts = Counter(code for _, reasons in plan.quarantined for code in reasons)
    renewals = sorted(parse_source_date(r.fields["Date_last_renewal"]) for r in all_rows)
    line_numbers = [r.line_number for r in all_rows]

    meta = {
        "batch_id": batch_id,
        "dataset": "policy_period",
        "record_origin": ctx.record_origin,
        "renewal_year": plan.year,
        "renewal_month": plan.month,
        "period_start_min": renewals[0].isoformat(),
        "period_start_max": renewals[-1].isoformat(),
        "source_file": ctx.source_file,
        "source_sha256": ctx.source_sha256,
        "source_line_min": min(line_numbers),
        "source_line_max": max(line_numbers),
        "ingested_at": ctx.now,
        "pipeline_step": PIPELINE_STEP,
        "source_rows": plan.source_rows,
        "landed_rows": len(plan.landed),
        "quarantined_rows": len(plan.quarantined),
        "quarantine_reason_counts": dict(sorted(reason_counts.items())),
        "duplicate_rows": sum(c - 1 for c in line_counts.values() if c > 1),
        "duplicate_keys": sum(c - 1 for c in key_counts.values() if c > 1),
        "duplicate_handling": "kept at landing; removed in Silver",
        "landed_file": landed_name,
        "landed_sha256": sha256_bytes(landed_bytes),
        "quarantine_file": quarantine_name,
        "quarantine_sha256": quarantine_sha,
    }
    atomic_write_json(meta_path, meta)  # written last: its presence marks a complete batch
    return {**meta, "status": "landed"}


def land_rejected(rejected: list[tuple[int, bytes, str]], ctx: LandingContext) -> dict:
    """Write unreadable rows (if any) with reason codes. Idempotent by source checksum."""
    path = ctx.landing_dir / "rejected" / "policy_period" / f"rejected-{ctx.sha12}.csv"
    if not rejected:
        return {"rejected_rows": 0, "rejected_file": None, "rejected_reason_counts": {}}
    eol = line_ending_of(ctx.header)
    body = (
        b"source_line_number;reject_reason;raw_line_hex"
        + eol
        + b"".join(f"{n};{reason};{raw.hex()}".encode() + eol for n, raw, reason in rejected)
    )
    if not path.is_file() or path.read_bytes() != body:
        atomic_write(path, body)
    return {
        "rejected_rows": len(rejected),
        "rejected_file": path.relative_to(ctx.landing_dir).as_posix(),
        "rejected_reason_counts": dict(Counter(r for _, _, r in rejected)),
    }


def land_claim_type_sample(path: Path, ctx_root: Path, now: str, record_origin: str) -> dict:
    """Land the supplementary sample as one batch, byte-identical (duplicates kept)."""
    data = path.read_bytes()
    lines = split_lines(data)
    columns = tuple(lines[0].decode("utf-8-sig").rstrip("\r\n").split(DELIMITER))
    if columns != SAMPLE_HEADER:
        raise SchemaMismatchError(f"{path.name}: unexpected header {columns}")
    sha = sha256_bytes(data)
    batch_id = f"cts-v2-{sha[:12]}"
    part_dir = ctx_root / "claim_type_sample" / "source_version=2"
    meta_path = part_dir / "_batch.json"
    if meta_path.is_file():
        existing = json.loads(meta_path.read_text(encoding="utf-8"))
        if existing["batch_id"] == batch_id:
            if sha256_file(part_dir / existing["landed_file"]) != existing["landed_sha256"]:
                raise LandingIntegrityError(f"{batch_id}: landed file altered")
            return {**existing, "status": "already_landed"}
        raise BatchConflictError(
            f"claim_type_sample holds {existing['batch_id']}, source gives {batch_id}"
        )
    rows = [ln for ln in lines[1:] if ln.strip()]
    counts = Counter(r.rstrip(b"\r\n") for r in rows)
    atomic_write(part_dir / "part-0000.csv", data)
    meta = {
        "batch_id": batch_id,
        "dataset": "claim_type_sample",
        "is_sample": True,
        "record_origin": record_origin,
        "source_file": path.name,
        "source_sha256": sha,
        "ingested_at": now,
        "pipeline_step": PIPELINE_STEP,
        "source_rows": len(rows),
        "landed_rows": len(rows),
        "quarantined_rows": 0,
        "duplicate_rows": sum(c - 1 for c in counts.values() if c > 1),
        "duplicate_handling": "kept at landing; removed in Silver",
        "landed_file": "part-0000.csv",
        "landed_sha256": sha,
    }
    atomic_write_json(meta_path, meta)
    return {**meta, "status": "landed"}


# ---------------------------------------------------------------- control files


def load_ledger(landing_dir: Path) -> dict:
    path = landing_dir / "_control" / "batch_ledger.json"
    if path.is_file():
        return json.loads(path.read_text(encoding="utf-8"))
    return {"batches": {}}


def write_control(landing_dir: Path, ledger: dict, summary: dict) -> None:
    control = landing_dir / "_control"
    atomic_write_json(control / "batch_ledger.json", ledger)
    atomic_write_json(control / "reconciliation_summary.json", summary)
    entries = sorted(
        (b for b in ledger["batches"].values() if b["dataset"] == "policy_period"),
        key=lambda b: (b["renewal_year"], b["renewal_month"]),
    )
    rows = [
        {
            "batch_id": b["batch_id"],
            "renewal_year": b["renewal_year"],
            "renewal_month": b["renewal_month"],
            "source_rows": b["source_rows"],
            "landed_rows": b["landed_rows"],
            "quarantined_rows": b["quarantined_rows"],
            "START_AFTER_RENEWAL": b["quarantine_reason_counts"].get("START_AFTER_RENEWAL", 0),
            "LICENCE_AFTER_RENEWAL": b["quarantine_reason_counts"].get("LICENCE_AFTER_RENEWAL", 0),
            "INVALID_DATE": b["quarantine_reason_counts"].get("INVALID_DATE", 0),
            "duplicate_rows": b["duplicate_rows"],
            "duplicate_keys": b["duplicate_keys"],
            "out_of_order": b.get("out_of_order", False),
            "balanced": b["source_rows"] == b["landed_rows"] + b["quarantined_rows"],
        }
        for b in entries
    ]
    tmp = control / "reconciliation.csv.tmp"
    with tmp.open("w", newline="", encoding="utf-8") as fh:
        fieldnames = list(rows[0]) if rows else ["batch_id"]
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    os.replace(tmp, control / "reconciliation.csv")


# ---------------------------------------------------------------- orchestration


def _month_key(label: str) -> tuple[int, int]:
    year, month = label.split("-")
    return int(year), int(month)


def select_batches(
    batches: Iterable[BatchPlan], through: str | None = None, only: str | None = None
) -> list[BatchPlan]:
    selected = list(batches)
    if only:
        target = _month_key(only)
        selected = [b for b in selected if (b.year, b.month) == target]
        if not selected:
            raise LandingError(f"no source rows renew in {only}")
    if through:
        limit = _month_key(through)
        selected = [b for b in selected if (b.year, b.month) <= limit]
    return selected


def verify_against_manifest(data_dir: Path, source: Path, sha: str) -> None:
    manifest_path = data_dir / "manifest.json"
    if not manifest_path.is_file():
        raise LandingError("data/manifest.json not found: run scripts/download_data.py first")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    expected = {f["file"]: f["sha256"] for f in manifest["files"]}
    if expected.get(source.name) != sha:
        raise LandingIntegrityError(f"{source.name}: SHA-256 differs from the verified manifest")


def run(
    settings: Settings,
    through: str | None = None,
    only: str | None = None,
    replace: bool = False,
    include_sample: bool = True,
    record_origin: str = "source",
    source_path: Path | None = None,
    sample_path: Path | None = None,
) -> dict:
    """Plan, land and reconcile. Returns a run report (also persisted under _control/)."""
    if settings.storage != "local":
        raise NotImplementedError(
            f"STORAGE={settings.storage} is not implemented yet (local only in step 4)"
        )
    if record_origin not in RECORD_ORIGINS:
        raise LandingError(f"record_origin must be one of {RECORD_ORIGINS}")

    source = source_path or settings.raw_dir / MAIN_FILE
    is_fixture = "fixtures" in source.resolve().parts
    if record_origin == "source" and is_fixture:
        raise LandingError("test fixtures cannot be landed as record_origin='source'")
    if record_origin == "synthetic_fixture" and not is_fixture:
        raise LandingError("synthetic records may only come from tests/fixtures/")
    if not source.is_file():
        raise LandingError(f"{source} not found: run scripts/download_data.py first")

    source_sha = sha256_file(source)
    if record_origin == "source":
        verify_against_manifest(settings.data_dir, source, source_sha)

    now = datetime.now(UTC).isoformat(timespec="seconds")
    plan = plan_source(source)
    ctx = LandingContext(
        landing_dir=settings.landing_dir,
        source_file=source.name,
        source_sha256=source_sha,
        header=plan.header,
        record_origin=record_origin,
        now=now,
    )
    ledger = load_ledger(settings.landing_dir)

    results = []
    for batch in select_batches(plan.batches, through, only):
        latest = max(
            (
                (b["renewal_year"], b["renewal_month"])
                for b in ledger["batches"].values()
                if b["dataset"] == "policy_period"
            ),
            default=None,
        )
        result = land_batch(batch, ctx, replace=replace)
        entry = {k: v for k, v in result.items() if k != "status"}
        if result["status"] == "landed":
            entry["out_of_order"] = latest is not None and (batch.year, batch.month) < latest
            ledger["batches"][result["batch_id"]] = entry
        else:  # already landed: keep the existing ledger entry, rebuild it if lost
            entry = ledger["batches"].setdefault(result["batch_id"], entry)
        results.append({**entry, "status": result["status"]})

    rejected = land_rejected(plan.rejected, ctx)

    sample = None
    if include_sample:
        spath = sample_path or settings.raw_dir / SAMPLE_FILE
        sample = land_claim_type_sample(spath, settings.landing_dir, now, record_origin)
        ledger["batches"].setdefault(
            sample["batch_id"], {k: v for k, v in sample.items() if k != "status"}
        )

    pp = [b for b in ledger["batches"].values() if b["dataset"] == "policy_period"]
    landed_total = sum(b["landed_rows"] for b in pp)
    quarantined_total = sum(b["quarantined_rows"] for b in pp)
    all_months_landed = len(pp) == len(plan.batches)
    summary = {
        "source_file": source.name,
        "source_sha256": source_sha,
        "source_rows": plan.total_rows,
        "batches_in_source": len(plan.batches),
        "batches_landed": len(pp),
        "landed_rows": landed_total,
        "quarantined_rows": quarantined_total,
        "quarantine_reason_counts": dict(
            sorted(sum((Counter(b["quarantine_reason_counts"]) for b in pp), Counter()).items())
        ),
        **rejected,
        "duplicate_rows": sum(b["duplicate_rows"] for b in pp),
        "duplicate_keys": sum(b["duplicate_keys"] for b in pp),
        "complete": all_months_landed,
        "balanced": (
            plan.total_rows == landed_total + quarantined_total + rejected["rejected_rows"]
            if all_months_landed
            else None
        ),
        "claim_type_sample": (
            {k: sample[k] for k in ("batch_id", "source_rows", "landed_rows", "duplicate_rows")}
            if sample
            else None
        ),
    }
    write_control(settings.landing_dir, ledger, summary)
    return {"batches": results, "summary": summary}
