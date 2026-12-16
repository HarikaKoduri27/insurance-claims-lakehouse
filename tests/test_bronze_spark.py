"""Bronze on Spark + Delta Lake OSS, on SYNTHETIC fixtures.

Covers: column/value preservation, NA handling, audit columns, idempotent rerun,
duplicate file replay, out-of-order arrival, checkpoint loss and crash recovery,
schema evolution, schema drift refusal, malformed rows, reconciliation, Delta naming.
"""

import json
import shutil

import pytest

from bronze_helpers import fixture_line, land_fixture, settings_for, write_landed_batch
from claims_lakehouse.bronze import ingest, plan
from claims_lakehouse.bronze.plan import (
    AUDIT_COLUMNS,
    POLICY_PERIOD_QUARANTINE,
    POLICY_PERIOD_RAW,
    Checkpoint,
)
from claims_lakehouse.bronze.spark_io import Target
from claims_lakehouse.land.replay import MAIN_HEADER

pytestmark = pytest.mark.spark


def bronze(spark, tmp_path):
    return ingest.run(settings_for(tmp_path), spark=spark)


def table(spark, tmp_path, t=POLICY_PERIOD_RAW):
    return Target.for_table(settings_for(tmp_path), t).read(spark)


def delta_version(spark, tmp_path, t=POLICY_PERIOD_RAW):
    from delta.tables import DeltaTable

    loc = Target.for_table(settings_for(tmp_path), t).location
    return DeltaTable.forPath(spark, loc).history(1).collect()[0]["version"]


def ingested(report):
    return [r for r in report["runs"] if r["status"] == "ingested"]


# ------------------------------------------------------------ naming / storage


def test_tables_use_three_level_names_and_local_delta_paths(spark, tmp_path):
    land_fixture(tmp_path)
    report = bronze(spark, tmp_path)
    t = report["tables"][POLICY_PERIOD_RAW.name]
    assert t["fqn"] == "claims.bronze.policy_period_raw"
    assert t["location"].replace("\\", "/").endswith("lakehouse/claims/bronze/policy_period_raw")
    from delta.tables import DeltaTable

    assert DeltaTable.isDeltaTable(spark, t["location"])


# ------------------------------------------------------------ preservation


def test_every_source_column_and_value_preserved_exactly(spark, tmp_path):
    land_fixture(tmp_path)
    bronze(spark, tmp_path)
    df = table(spark, tmp_path)
    assert df.columns[: len(MAIN_HEADER)] == list(MAIN_HEADER)
    assert dict(df.dtypes)["Premium"] == "string"  # no type coercion in Bronze

    expected = []
    for t in plan.discover_tasks(tmp_path / "landing"):
        if t.table is POLICY_PERIOD_RAW:
            lines = t.file.read_bytes().decode().splitlines()[1:]
            expected += [
                (t.landing_file, i + 2, tuple(ln.split(";"))) for i, ln in enumerate(lines)
            ]
    actual = [
        (r["landing_file"], r["landing_line_number"], tuple(r[c] for c in MAIN_HEADER))
        for r in df.collect()
    ]
    assert sorted(actual) == sorted(expected)  # duplicates kept, nothing trimmed or cast


def test_na_stays_literal_and_empty_stays_empty(spark, tmp_path):
    land_fixture(tmp_path)
    bronze(spark, tmp_path)
    df = table(spark, tmp_path)
    motorbike = df.where("ID = '9006'").collect()[0]
    assert motorbike["Type_fuel"] == "NA" and motorbike["Length"] == "NA"
    assert df.where("Type_fuel IS NULL OR Date_lapse IS NULL").count() == 0
    assert df.where("Date_lapse = ''").count() > 0


def test_audit_columns_present_and_populated(spark, tmp_path):
    land_fixture(tmp_path)
    bronze(spark, tmp_path)
    df = table(spark, tmp_path)
    for c in AUDIT_COLUMNS:
        assert df.where(f"{c} IS NULL").count() == 0, c
    assert {r["record_origin"] for r in df.select("record_origin").distinct().collect()} == {
        "synthetic_fixture"
    }
    assert {r["source_file"] for r in df.select("source_file").distinct().collect()} == {
        "policy_periods_synthetic.csv"
    }
    metas = {
        t.batch_id
        for t in plan.discover_tasks(tmp_path / "landing")
        if t.table is POLICY_PERIOD_RAW and t.expected_rows > 0
    }
    assert {r["batch_id"] for r in df.select("batch_id").distinct().collect()} == metas
    assert dict(df.dtypes)["ingested_at"] == "timestamp"


def test_quarantine_table_keeps_reason_codes(spark, tmp_path):
    land_fixture(tmp_path)
    bronze(spark, tmp_path)
    q = table(spark, tmp_path, POLICY_PERIOD_QUARANTINE)
    reasons = {r["ID"]: r["dq_reason_codes"] for r in q.collect()}
    assert set(reasons) == {"9003", "9004", "9005"}
    assert "START_AFTER_RENEWAL" in reasons["9003"]
    assert "LICENCE_AFTER_RENEWAL" in reasons["9004"]


# ------------------------------------------------------------ idempotency


def test_rerun_ingests_nothing_and_commits_nothing(spark, tmp_path):
    land_fixture(tmp_path)
    first = bronze(spark, tmp_path)
    v = delta_version(spark, tmp_path)
    n = table(spark, tmp_path).count()
    second = bronze(spark, tmp_path)
    assert ingested(first) and not ingested(second)
    assert table(spark, tmp_path).count() == n
    assert delta_version(spark, tmp_path) == v
    assert second["summary"]["balanced"]


def test_duplicate_batch_file_replay_is_skipped(spark, tmp_path):
    land_fixture(tmp_path)
    bronze(spark, tmp_path)
    n = table(spark, tmp_path).count()
    # The same landed batch shows up again under another file name.
    original = next((tmp_path / "landing" / "policy_period").rglob("part-*.csv"))
    shutil.copy(original, original.with_name(original.stem + "-redelivered.csv"))
    report = bronze(spark, tmp_path)
    assert not ingested(report)
    assert [r["status"] for r in report["runs"]] == ["skipped_already_in_bronze"]
    assert table(spark, tmp_path).count() == n


def test_lost_checkpoints_recover_without_duplicates(spark, tmp_path):
    land_fixture(tmp_path)
    bronze(spark, tmp_path)
    n = table(spark, tmp_path).count()
    shutil.rmtree(tmp_path / "lakehouse" / "_checkpoints")  # stream + Bronze state gone
    report = bronze(spark, tmp_path)
    assert not ingested(report)
    assert table(spark, tmp_path).count() == n
    cp = Checkpoint.load(tmp_path / "lakehouse" / "_checkpoints", POLICY_PERIOD_RAW)
    assert cp.entries and {e["status"] for e in cp.entries.values()} == {"recovered"}
    # months whose rows were all quarantined land 0 rows; they are recovered too
    assert any(e["rows"] == 0 for e in cp.entries.values())


def test_zero_row_batch_is_recorded_in_delta_history(spark, tmp_path):
    land_fixture(tmp_path)
    report = bronze(spark, tmp_path)
    empty = [b for b in report["batches"] if b["landed_rows"] == 0]
    assert empty and all(b["balanced"] for b in empty)  # all-quarantined months
    target = Target.for_table(settings_for(tmp_path), POLICY_PERIOD_RAW)
    assert {b["batch_id"] for b in empty} <= target.committed_batch_ids(spark)


def test_crash_after_commit_before_checkpoint_is_recovered(spark, tmp_path, monkeypatch):
    land_fixture(tmp_path)
    real_save = Checkpoint.save
    calls = {"n": 0}

    def crash_on_second_save(self):
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("simulated crash")
        real_save(self)

    monkeypatch.setattr(Checkpoint, "save", crash_on_second_save)
    with pytest.raises(Exception, match="simulated crash"):
        bronze(spark, tmp_path)
    monkeypatch.setattr(Checkpoint, "save", real_save)
    report = bronze(spark, tmp_path)
    assert report["summary"]["balanced"]
    df = table(spark, tmp_path)
    assert df.count() == report["summary"]["landed_rows"]  # no batch written twice
    statuses = {r["status"] for r in report["runs"]}
    assert "skipped_already_in_bronze" in statuses


# ------------------------------------------------------------ out of order


def test_out_of_order_arrival_is_ingested_and_flagged(spark, tmp_path):
    land_fixture(tmp_path, only="2017-01")
    bronze(spark, tmp_path)
    land_fixture(tmp_path, only="2016-12")  # an earlier period arrives later
    report = bronze(spark, tmp_path)
    late = ingested(report)
    assert [r["period"] for r in late if r["table"] == "policy_period_raw"] == [[2016, 12]]
    assert late[0]["out_of_order"] is True
    land_fixture(tmp_path)  # the rest
    final = bronze(spark, tmp_path)
    assert final["summary"]["balanced"]
    assert table(spark, tmp_path).count() == final["summary"]["landed_rows"]


# ------------------------------------------------------------ schema evolution / drift


def test_new_column_is_added_and_logged(spark, tmp_path):
    land_fixture(tmp_path)
    bronze(spark, tmp_path)
    header = [*MAIN_HEADER, "New_col"]
    meta = write_landed_batch(tmp_path / "landing", 2016, 5, header,
                              [fixture_line(9201) + ";hello"])  # fmt: skip
    report = bronze(spark, tmp_path)
    df = table(spark, tmp_path)
    assert "New_col" in df.columns
    assert df.where(f"batch_id = '{meta['batch_id']}'").collect()[0]["New_col"] == "hello"
    assert df.where("New_col IS NULL").count() == df.count() - 1  # older rows: null
    log = report["schema_log"][POLICY_PERIOD_RAW.name]
    assert log == [{"batch_id": meta["batch_id"], "added_columns": ["New_col"], "at": log[0]["at"]}]


def test_missing_column_stops_and_writes_nothing(spark, tmp_path):
    land_fixture(tmp_path)
    bronze(spark, tmp_path)
    v = delta_version(spark, tmp_path)
    header = [c for c in MAIN_HEADER if c != "Premium"]
    line = ";".join(f for i, f in enumerate(fixture_line(9202).split(";")) if i != 14)
    write_landed_batch(tmp_path / "landing", 2016, 5, header, [line])
    with pytest.raises(Exception, match="lacks columns"):
        bronze(spark, tmp_path)
    assert delta_version(spark, tmp_path) == v


def test_malformed_row_is_rescued_not_dropped(spark, tmp_path):
    land_fixture(tmp_path)
    bronze(spark, tmp_path)
    bad = fixture_line(9203, n_fields=29)
    meta = write_landed_batch(tmp_path / "landing", 2016, 5, list(MAIN_HEADER),
                              [fixture_line(9204), bad])  # fmt: skip
    report = bronze(spark, tmp_path)
    rows = table(spark, tmp_path).where(f"batch_id = '{meta['batch_id']}'").collect()
    assert len(rows) == 2
    rescued = [r for r in rows if r["_rescued_data"] is not None]
    assert len(rescued) == 1 and rescued[0]["_rescued_data"] == bad
    assert rescued[0]["ID"] is None
    batch = next(b for b in report["batches"] if b["batch_id"] == meta["batch_id"])
    assert batch["bronze_rescued_rows"] == 1 and batch["balanced"]


def test_fixture_and_source_records_are_never_mixed(spark, tmp_path):
    land_fixture(tmp_path)
    bronze(spark, tmp_path)
    write_landed_batch(tmp_path / "landing", 2016, 5, list(MAIN_HEADER), [fixture_line()],
                       origin="source")  # fmt: skip
    with pytest.raises(Exception, match="refusing to mix"):
        bronze(spark, tmp_path)


# ------------------------------------------------------------ reconciliation


def test_reconciliation_equation_and_report_files(spark, tmp_path):
    landing = land_fixture(tmp_path)["summary"]
    s = bronze(spark, tmp_path)["summary"]
    assert s["balanced"]
    assert s["bronze_rows"] == landing["landed_rows"]
    assert s["bronze_quarantine_rows"] == landing["quarantined_rows"]
    assert (
        s["source_rows"]
        == s["bronze_rows"] + s["bronze_quarantine_rows"] + s["landing_rejected_rows"]
    )
    assert s["claim_type_sample"]["bronze_rows"] == s["claim_type_sample"]["landed_rows"]
    control = tmp_path / "lakehouse" / "_control"
    saved = json.loads((control / "bronze_reconciliation.json").read_text(encoding="utf-8"))
    assert saved["summary"]["balanced"]
    assert (control / "bronze_reconciliation.csv").is_file()
