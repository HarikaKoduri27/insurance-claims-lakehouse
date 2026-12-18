"""Engine-free Bronze logic (no Spark needed), on SYNTHETIC fixtures."""

import pickle

import pytest

from bronze_helpers import fixture_line, land_fixture, settings_for, write_landed_batch
from claims_lakehouse.bronze import plan
from claims_lakehouse.bronze.ingest import path_from_uri, task_for_file
from claims_lakehouse.bronze.plan import (
    CLAIM_TYPE_SAMPLE_RAW,
    POLICY_PERIOD_QUARANTINE,
    POLICY_PERIOD_RAW,
    Checkpoint,
)
from claims_lakehouse.land.replay import MAIN_HEADER

# ------------------------------------------------------------------ config


def test_lakehouse_settings_default_and_override(tmp_path):
    s = settings_for(tmp_path)
    assert s.lakehouse_dir == tmp_path / "lakehouse"
    assert s.bronze_schema == "bronze"
    from claims_lakehouse.config import ConfigError, Settings

    with pytest.raises(ConfigError):
        Settings.from_env(env={"BRONZE_SCHEMA": "bronze; DROP"}, dotenv_path=None)


# ------------------------------------------------------------------ discovery


def test_discovery_is_chronological_and_links_quarantine(tmp_path):
    land_fixture(tmp_path)
    tasks = plan.discover_tasks(tmp_path / "landing")
    periods = [t.period for t in tasks if t.table is POLICY_PERIOD_RAW]
    assert periods == sorted(periods)
    quarantine = [t for t in tasks if t.table is POLICY_PERIOD_QUARANTINE]
    assert quarantine and all(t.expected_rows > 0 for t in quarantine)
    raw_ids = {t.batch_id for t in tasks if t.table is POLICY_PERIOD_RAW}
    assert {t.batch_id for t in quarantine} <= raw_ids  # same batch_id as its partition
    assert [t.table for t in tasks].count(CLAIM_TYPE_SAMPLE_RAW) == 1


def test_batch_without_metadata_is_not_picked_up(tmp_path):
    land_fixture(tmp_path)
    meta = write_landed_batch(tmp_path / "landing", 2016, 5, list(MAIN_HEADER), [fixture_line()])
    meta_file = next((tmp_path / "landing").rglob("renewal_month=05/_batch.json"))
    meta_file.unlink()  # landing still "in progress"
    assert meta["batch_id"] not in {t.batch_id for t in plan.discover_tasks(tmp_path / "landing")}
    part = meta_file.parent / meta["landed_file"]
    with pytest.raises(plan.IntegrityError, match="incomplete"):
        task_for_file(POLICY_PERIOD_RAW, tmp_path / "landing", part)


def test_quarantine_task_works_with_a_pickled_table(tmp_path):
    """Databricks serverless runs foreachBatch in a separate process that receives a
    pickled copy of the BronzeTable, so table checks must compare by value (DD-032)."""
    land_fixture(tmp_path)
    landing = tmp_path / "landing"
    copy = pickle.loads(pickle.dumps(POLICY_PERIOD_QUARANTINE))
    assert copy is not POLICY_PERIOD_QUARANTINE and copy == POLICY_PERIOD_QUARANTINE
    for want in (t for t in plan.discover_tasks(landing) if t.table == POLICY_PERIOD_QUARANTINE):
        got = task_for_file(copy, landing, want.file)
        assert (got.batch_id, got.expected_rows, got.expected_sha256) == (
            want.batch_id, want.expected_rows, want.expected_sha256)  # fmt: skip


def test_tampered_landed_file_is_refused(tmp_path):
    land_fixture(tmp_path)
    task = plan.discover_tasks(tmp_path / "landing")[0]
    plan.verify_file(task)
    task.file.write_bytes(task.file.read_bytes() + b"9999;tampered\r\n")
    with pytest.raises(plan.IntegrityError, match="changed since landing"):
        plan.verify_file(task)


@pytest.mark.parametrize(
    "uri, expected",
    [
        ("file:///tmp/landing/a.csv", "/tmp/landing/a.csv"),
        ("file:/tmp/landing/a%20b.csv", "/tmp/landing/a b.csv"),
        ("dbfs:/Volumes/claims/landing/raw/a.csv", "/Volumes/claims/landing/raw/a.csv"),
        ("/Volumes/claims/landing/raw/a.csv", "/Volumes/claims/landing/raw/a.csv"),
    ],
)
def test_path_from_uri(uri, expected):
    assert path_from_uri(uri).as_posix() == expected


# ------------------------------------------------------------------ schema gate


def test_schema_gate_accepts_contract_and_additive_column():
    assert not plan.schema_gate(POLICY_PERIOD_RAW, None, MAIN_HEADER).evolves
    d = plan.schema_gate(POLICY_PERIOD_RAW, list(MAIN_HEADER), MAIN_HEADER + ("New_col",))
    assert d.new_columns == ("New_col",)
    # once evolved, the new column is part of the current schema
    current = list(MAIN_HEADER) + ["New_col"]
    assert not plan.schema_gate(POLICY_PERIOD_RAW, current, MAIN_HEADER + ("New_col",)).evolves


def test_schema_gate_missing_or_renamed_column_stops():
    renamed = tuple("Premium_eur" if c == "Premium" else c for c in MAIN_HEADER)
    with pytest.raises(plan.SchemaDriftError, match="Premium"):
        plan.schema_gate(POLICY_PERIOD_RAW, list(MAIN_HEADER), renamed)
    with pytest.raises(plan.SchemaDriftError):
        plan.schema_gate(POLICY_PERIOD_RAW, None, MAIN_HEADER[:-1])


def test_schema_gate_rejects_duplicate_and_reserved_names():
    with pytest.raises(plan.SchemaDriftError, match="duplicate"):
        plan.schema_gate(POLICY_PERIOD_RAW, None, MAIN_HEADER + ("ID",))
    with pytest.raises(plan.SchemaDriftError, match="reserved"):
        plan.schema_gate(POLICY_PERIOD_RAW, None, MAIN_HEADER + ("batch_id",))


def test_new_column_in_later_batch_is_still_missing_check_against_evolved_schema():
    evolved = list(MAIN_HEADER) + ["New_col"]
    with pytest.raises(plan.SchemaDriftError, match="New_col"):
        plan.schema_gate(POLICY_PERIOD_RAW, evolved, MAIN_HEADER)


# ------------------------------------------------------------------ checkpoint


def test_checkpoint_roundtrip_and_out_of_order_flag(tmp_path):
    land_fixture(tmp_path)
    tasks = [t for t in plan.discover_tasks(tmp_path / "landing") if t.table is POLICY_PERIOD_RAW]
    cp = Checkpoint.load(tmp_path / "cp", POLICY_PERIOD_RAW)
    late, early = tasks[-1], tasks[0]
    e1 = cp.record(late, 1, 0, "ingested")
    e2 = cp.record(early, 1, 0, "ingested")
    assert not e1["out_of_order"] and e2["out_of_order"]
    assert (e1["arrival_seq"], e2["arrival_seq"]) == (1, 2)
    cp.save()
    again = Checkpoint.load(tmp_path / "cp", POLICY_PERIOD_RAW)
    assert again.entries == cp.entries


def test_new_batch_id_for_ingested_period_is_a_conflict(tmp_path):
    land_fixture(tmp_path)
    task = next(
        t for t in plan.discover_tasks(tmp_path / "landing") if t.table is POLICY_PERIOD_RAW
    )
    cp = Checkpoint.load(tmp_path / "cp", POLICY_PERIOD_RAW)
    cp.record(task, 1, 0, "ingested")
    plan.check_conflicts(task, cp)  # same batch_id: fine
    changed = plan.IngestTask(**{**task.__dict__, "batch_id": "pp-xxxxxx-changed"})
    with pytest.raises(plan.BatchConflictError, match="already ingested"):
        plan.check_conflicts(changed, cp)


# ------------------------------------------------------------------ reconciliation


def _counts_from_tasks(tasks, drop=None):
    counts = {}
    for t in tasks:
        if t.batch_id == drop and t.table is POLICY_PERIOD_RAW:
            continue
        counts.setdefault(t.table.name, {})[t.batch_id] = {"rows": t.expected_rows,
                                                           "rescued_rows": 0}  # fmt: skip
    return counts


def test_reconciliation_balances_and_detects_missing_batch(tmp_path):
    summary = land_fixture(tmp_path)["summary"]
    tasks = plan.discover_tasks(tmp_path / "landing")
    landing_summary = {"source_rows": summary["source_rows"],
                       "rejected_rows": summary["rejected_rows"]}  # fmt: skip
    ok = plan.reconcile(tasks, _counts_from_tasks(tasks), landing_summary)["summary"]
    assert ok["balanced"]
    assert (
        ok["source_rows"]
        == ok["bronze_rows"] + ok["bronze_quarantine_rows"] + ok["landing_rejected_rows"]
    )
    missing = tasks[0].batch_id
    bad = plan.reconcile(tasks, _counts_from_tasks(tasks, drop=missing), landing_summary)
    assert not bad["summary"]["balanced"]
    assert [b["batch_id"] for b in bad["batches"] if not b["balanced"]] == [missing]


def test_reconciliation_flags_bronze_batch_with_no_landing(tmp_path):
    land_fixture(tmp_path)
    tasks = plan.discover_tasks(tmp_path / "landing")
    counts = _counts_from_tasks(tasks)
    counts[POLICY_PERIOD_RAW.name]["pp-000000-orphan"] = {"rows": 1, "rescued_rows": 0}
    rec = plan.reconcile(tasks, counts, None)["summary"]
    assert rec["bronze_batches_without_landing"] == ["pp-000000-orphan"]
    assert not rec["balanced"]
