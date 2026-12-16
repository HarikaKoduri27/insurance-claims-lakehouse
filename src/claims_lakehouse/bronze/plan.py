"""Engine-free Bronze logic: discovery, checkpoint state, schema gate, reconciliation.

Nothing here imports Spark, so it is unit-tested on any machine.
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from claims_lakehouse.land.replay import MAIN_HEADER, SAMPLE_HEADER

# Required audit columns (in this order), then lineage columns. All other Bronze columns
# are source columns, stored as the exact source strings.
AUDIT_COLUMNS = ("ingested_at", "source_file", "batch_id", "record_origin")
LINEAGE_COLUMNS = (
    "landing_file",
    "landing_line_number",
    "source_sha256",
    "landed_at",
    "renewal_year",
    "renewal_month",
    "_rescued_data",
)
NON_SOURCE_COLUMNS = frozenset(AUDIT_COLUMNS + LINEAGE_COLUMNS)

QUARANTINE_EXTRA = ("dq_reason_codes", "source_line_number")


class BronzeError(RuntimeError):
    pass


class SchemaDriftError(BronzeError):
    """Incoming columns are missing or renamed: needs a reviewed decision, not a guess."""


class BatchConflictError(BronzeError):
    """A partition was already ingested under a different batch_id (source changed)."""


class IntegrityError(BronzeError):
    pass


@dataclass(frozen=True)
class BronzeTable:
    name: str  # table name inside the bronze schema
    contract: tuple[str, ...]  # expected source header for the first batch


POLICY_PERIOD_RAW = BronzeTable("policy_period_raw", MAIN_HEADER)
POLICY_PERIOD_QUARANTINE = BronzeTable("policy_period_quarantine", MAIN_HEADER + QUARANTINE_EXTRA)
CLAIM_TYPE_SAMPLE_RAW = BronzeTable("claim_type_sample_raw", SAMPLE_HEADER)
TABLES = (POLICY_PERIOD_RAW, POLICY_PERIOD_QUARANTINE, CLAIM_TYPE_SAMPLE_RAW)


@dataclass(frozen=True)
class IngestTask:
    """One landed file to ingest into one Bronze table."""

    table: BronzeTable
    batch_id: str
    file: Path
    expected_sha256: str
    expected_rows: int
    meta: dict
    landing_file: str  # path relative to the landing root, for lineage

    @property
    def period(self) -> tuple[int, int] | None:
        if "renewal_year" in self.meta:
            return self.meta["renewal_year"], self.meta["renewal_month"]
        return None


# ---------------------------------------------------------------- discovery


def discover_tasks(landing_dir: Path) -> list[IngestTask]:
    """Completed landing batches (those with _batch.json), in chronological order.

    `_batch.json` is written last by the landing step, so a batch without it is still
    being written and is ignored until a later run.
    """
    tasks: list[IngestTask] = []
    for meta_path in sorted((landing_dir / "policy_period").glob("*/*/_batch.json")):
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        part_dir = meta_path.parent
        tasks.append(_task(POLICY_PERIOD_RAW, meta, part_dir / meta["landed_file"],
                           meta["landed_sha256"], meta["landed_rows"], landing_dir))  # fmt: skip
        if meta.get("quarantine_file"):
            q_dir = (
                landing_dir / "quarantine" / "policy_period" / part_dir.parent.name / part_dir.name
            )
            tasks.append(_task(POLICY_PERIOD_QUARANTINE, meta, q_dir / meta["quarantine_file"],
                               meta["quarantine_sha256"], meta["quarantined_rows"],
                               landing_dir))  # fmt: skip
    for meta_path in sorted((landing_dir / "claim_type_sample").glob("*/_batch.json")):
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        tasks.append(_task(CLAIM_TYPE_SAMPLE_RAW, meta, meta_path.parent / meta["landed_file"],
                           meta["landed_sha256"], meta["landed_rows"], landing_dir))  # fmt: skip
    tasks.sort(key=lambda t: (t.period is None, t.period or (0, 0), t.table.name))
    return tasks


def _task(table, meta, file, sha, rows, landing_dir) -> IngestTask:
    return IngestTask(
        table=table,
        batch_id=meta["batch_id"],
        file=file,
        expected_sha256=sha,
        expected_rows=rows,
        meta=meta,
        landing_file=file.relative_to(landing_dir).as_posix(),
    )


def verify_file(task: IngestTask) -> None:
    if not task.file.is_file():
        raise IntegrityError(f"{task.batch_id}: landed file missing: {task.landing_file}")
    actual = hashlib.sha256(task.file.read_bytes()).hexdigest()
    if actual != task.expected_sha256:
        raise IntegrityError(f"{task.batch_id}: {task.landing_file} changed since landing")


def read_header(path: Path) -> tuple[str, ...]:
    with path.open("rb") as fh:
        first = fh.readline()
    return tuple(first.decode("utf-8-sig").rstrip("\r\n").split(";"))


# ---------------------------------------------------------------- checkpoint


@dataclass
class Checkpoint:
    """Processed-batch state for one Bronze table.

    The Delta table is the source of truth: on start-up, batch_ids found in the table
    but missing here (a crash after the Delta commit, or a deleted checkpoint) are
    recovered instead of being ingested again.
    """

    path: Path
    entries: dict[str, dict] = field(default_factory=dict)
    schema_log: list[dict] = field(default_factory=list)

    @classmethod
    def load(cls, checkpoint_dir: Path, table: BronzeTable) -> Checkpoint:
        path = checkpoint_dir / "bronze" / table.name / "state.json"
        if path.is_file():
            data = json.loads(path.read_text(encoding="utf-8"))
            return cls(path, data.get("entries", {}), data.get("schema_log", []))
        return cls(path)

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(self.path.name + ".tmp")
        payload = {"entries": self.entries, "schema_log": self.schema_log}
        tmp.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.replace(tmp, self.path)

    @property
    def next_seq(self) -> int:
        return 1 + max((e["arrival_seq"] for e in self.entries.values()), default=0)

    @property
    def latest_period(self) -> tuple[int, int] | None:
        periods = [tuple(e["period"]) for e in self.entries.values() if e.get("period")]
        return max(periods) if periods else None

    def record(self, task: IngestTask, rows: int, rescued: int, status: str) -> dict:
        latest = self.latest_period
        entry = {
            "batch_id": task.batch_id,
            "landing_file": task.landing_file,
            "period": list(task.period) if task.period else None,
            "rows": rows,
            "rescued_rows": rescued,
            "status": status,  # ingested | recovered
            "arrival_seq": self.next_seq,
            "out_of_order": bool(task.period and latest and task.period < latest),
            "processed_at": datetime.now(UTC).isoformat(timespec="seconds"),
        }
        self.entries[task.batch_id] = entry
        return entry


def check_conflicts(task: IngestTask, checkpoint: Checkpoint) -> None:
    """Refuse a new batch_id for a period that is already in Bronze."""
    if task.period is None:
        others = [e for e in checkpoint.entries.values() if e["batch_id"] != task.batch_id]
        if others:
            raise BatchConflictError(
                f"{task.table.name}: already holds {others[0]['batch_id']}, landing offers "
                f"{task.batch_id}. Superseding a batch needs an explicit, reviewed step."
            )
        return
    for e in checkpoint.entries.values():
        if e.get("period") and tuple(e["period"]) == task.period and e["batch_id"] != task.batch_id:
            raise BatchConflictError(
                f"{task.table.name}: period {task.period} already ingested as {e['batch_id']}, "
                f"landing now offers {task.batch_id}. Superseding needs a reviewed step."
            )


# ---------------------------------------------------------------- schema gate


@dataclass(frozen=True)
class SchemaDecision:
    new_columns: tuple[str, ...]

    @property
    def evolves(self) -> bool:
        return bool(self.new_columns)


def schema_gate(
    table: BronzeTable, current_source_columns: list[str] | None, incoming: tuple[str, ...]
) -> SchemaDecision:
    """Additive new columns are accepted (schema evolution); missing ones stop the run.

    Mirrors Auto Loader's ``addNewColumns`` mode: new columns are added as nullable
    strings, rows from earlier batches read them as null. A missing or renamed column
    is never guessed: the run stops with SchemaDriftError.
    """
    if len(set(incoming)) != len(incoming):
        raise SchemaDriftError(f"{table.name}: duplicate column names in header")
    if NON_SOURCE_COLUMNS & set(incoming):
        clash = sorted(NON_SOURCE_COLUMNS & set(incoming))
        raise SchemaDriftError(f"{table.name}: header uses reserved audit column names {clash}")
    base = list(current_source_columns) if current_source_columns else list(table.contract)
    missing = [c for c in base if c not in incoming]
    if missing:
        raise SchemaDriftError(f"{table.name}: incoming batch lacks columns {missing}")
    return SchemaDecision(tuple(c for c in incoming if c not in base))


# ---------------------------------------------------------------- reconciliation


def reconcile(
    tasks: list[IngestTask],
    bronze_counts: dict[str, dict[str, dict]],
    landing_summary: dict | None,
) -> dict:
    """Compare landing metadata with what the Bronze tables actually hold.

    ``bronze_counts[table][batch_id] = {"rows": n, "rescued_rows": m}`` comes from
    querying the Delta tables, not from the checkpoint.
    """
    raw = bronze_counts.get(POLICY_PERIOD_RAW.name, {})
    quar = bronze_counts.get(POLICY_PERIOD_QUARANTINE.name, {})
    sample = bronze_counts.get(CLAIM_TYPE_SAMPLE_RAW.name, {})

    batches = []
    for t in (t for t in tasks if t.table is POLICY_PERIOD_RAW):
        b_rows = raw.get(t.batch_id, {}).get("rows", 0)
        q_rows = quar.get(t.batch_id, {}).get("rows", 0)
        batches.append(
            {
                "batch_id": t.batch_id,
                "renewal_year": t.meta["renewal_year"],
                "renewal_month": t.meta["renewal_month"],
                "landed_rows": t.meta["landed_rows"],
                "bronze_rows": b_rows,
                "bronze_rescued_rows": raw.get(t.batch_id, {}).get("rescued_rows", 0),
                "landing_quarantined_rows": t.meta["quarantined_rows"],
                "bronze_quarantine_rows": q_rows,
                "balanced": b_rows == t.meta["landed_rows"]
                and q_rows == t.meta["quarantined_rows"],
            }
        )
    sample_tasks = [t for t in tasks if t.table is CLAIM_TYPE_SAMPLE_RAW]

    landed = sum(b["landed_rows"] for b in batches)
    bronze = sum(b["bronze_rows"] for b in batches)
    q_landed = sum(b["landing_quarantined_rows"] for b in batches)
    q_bronze = sum(b["bronze_quarantine_rows"] for b in batches)
    if landing_summary:
        source_rows = landing_summary["source_rows"]
        rejected = landing_summary["rejected_rows"]
    else:
        source_rows = sum(t.meta["source_rows"] for t in tasks if t.table is POLICY_PERIOD_RAW)
        rejected = 0
    orphan_ids = sorted(set(raw) - {b["batch_id"] for b in batches})
    summary = {
        "source_rows": source_rows,
        "landed_rows": landed,
        "bronze_rows": bronze,
        "bronze_rescued_rows": sum(b["bronze_rescued_rows"] for b in batches),
        "landing_quarantined_rows": q_landed,
        "bronze_quarantine_rows": q_bronze,
        "landing_rejected_rows": rejected,
        "batches_landed": len(batches),
        "batches_in_bronze": sum(1 for b in batches if b["batch_id"] in raw),
        "bronze_batches_without_landing": orphan_ids,
        "equation": "source_rows = bronze_rows + bronze_quarantine_rows + landing_rejected_rows",
        "balanced": (
            landed == bronze
            and q_landed == q_bronze
            and source_rows == bronze + q_bronze + rejected
            and not orphan_ids
        ),
        "claim_type_sample": {
            "landed_rows": sum(t.meta["landed_rows"] for t in sample_tasks),
            "bronze_rows": sum(v["rows"] for v in sample.values()),
            "duplicate_rows_kept": sum(t.meta.get("duplicate_rows", 0) for t in sample_tasks),
        },
    }
    return {"batches": batches, "summary": summary}
