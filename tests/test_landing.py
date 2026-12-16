"""Landing / replay tests on SYNTHETIC fixtures (tests/fixtures/synthetic/).

The real data is exercised separately in test_landing_realdata.py.
"""

import csv
import json
import shutil
from collections import Counter
from pathlib import Path

import pytest

from claims_lakehouse.config import Settings
from claims_lakehouse.land import replay

FIXTURES = Path(__file__).parent / "fixtures" / "synthetic"
GOOD = FIXTURES / "policy_periods_synthetic.csv"
MALFORMED = FIXTURES / "policy_periods_malformed_synthetic.csv"
SAMPLE = FIXTURES / "claim_type_sample_synthetic.csv"


def settings_for(tmp_path: Path, **extra) -> Settings:
    env = {"DATA_DIR": str(tmp_path), "LANDING_DIR": str(tmp_path / "landing"), **extra}
    return Settings.from_env(env=env, dotenv_path=None)


def land(tmp_path, source=GOOD, **kw):
    kw.setdefault("sample_path", SAMPLE)
    return replay.run(
        settings_for(tmp_path), record_origin="synthetic_fixture", source_path=source, **kw
    )


def data_lines(path: Path) -> list[bytes]:
    return path.read_bytes().splitlines(keepends=True)[1:]


def landed_files(landing: Path) -> list[Path]:
    return sorted((landing / "policy_period").rglob("part-*.csv"))


# ------------------------------------------------------------- partitioning / ordering


@pytest.mark.parametrize(
    "value, expected",
    [("31/12/2016", (2016, 12)), ("01/01/2017", (2017, 1)), ("29/02/2016", (2016, 2))],
)
def test_renewal_partition_including_year_boundaries(value, expected):
    assert replay.renewal_partition(value) == expected


@pytest.mark.parametrize("value", ["2016-12-31", "31/13/2016", "", "30/02/2017"])
def test_renewal_partition_is_strict(value):
    with pytest.raises(ValueError):
        replay.renewal_partition(value)


def test_batches_are_chronological_regardless_of_file_order():
    plan = replay.plan_source(GOOD)
    labels = [b.label for b in plan.batches]
    assert labels == sorted(labels)
    assert labels[0] == "2015-11"  # that row sits near the end of the file
    assert "2016-12" in labels and "2017-01" in labels  # boundary rows split correctly


def test_partition_directories_follow_documented_layout(tmp_path):
    land(tmp_path)
    dirs = {
        p.parent.relative_to(tmp_path / "landing").as_posix()
        for p in landed_files(tmp_path / "landing")
    }
    assert "policy_period/renewal_year=2016/renewal_month=12" in dirs
    assert "policy_period/renewal_year=2017/renewal_month=01" in dirs


# ------------------------------------------------------------- quarantine rules


def test_quarantine_reason_codes_on_fixture(tmp_path):
    land(tmp_path)
    reasons = {}
    for qfile in (tmp_path / "landing" / "quarantine").rglob("quarantine-*.csv"):
        with qfile.open(newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh, delimiter=";"):
                reasons[row["ID"]] = row["dq_reason_codes"]
    assert reasons == {
        "9003": "START_AFTER_RENEWAL",
        "9004": "LICENCE_AFTER_RENEWAL",
        "9005": "START_AFTER_RENEWAL|LICENCE_AFTER_RENEWAL",
    }


def test_structural_motorbike_gap_is_not_quarantined(tmp_path):
    land(tmp_path)
    landed_ids = {
        line.split(b";")[0] for f in landed_files(tmp_path / "landing") for line in data_lines(f)
    }
    assert b"9006" in landed_ids  # Power=0, Type_fuel=NA, Length=NA, N_doors=0


def test_quarantine_reasons_function_directly():
    base = dict.fromkeys(replay.MAIN_HEADER, "")
    base.update(
        Date_start_contract="01/01/2016",
        Date_last_renewal="01/01/2016",
        Date_next_renewal="01/01/2017",
        Date_birth="01/01/1980",
        Date_driving_licence="01/01/2000",
    )
    assert replay.quarantine_reasons(base) == ()
    assert replay.quarantine_reasons({**base, "Date_lapse": "bad"}) == ("INVALID_DATE",)
    assert replay.quarantine_reasons({**base, "Date_start_contract": "02/01/2016"}) == (
        "START_AFTER_RENEWAL",
    )


# ------------------------------------------------------------- preservation


def test_source_lines_and_columns_preserved_byte_for_byte(tmp_path):
    land(tmp_path)
    landing = tmp_path / "landing"
    source_header = GOOD.read_bytes().splitlines(keepends=True)[0]
    out = Counter()
    for f in landed_files(landing):
        assert f.read_bytes().splitlines(keepends=True)[0] == source_header
        out.update(data_lines(f))
    for qfile in (landing / "quarantine").rglob("*.csv"):
        for line in data_lines(qfile):  # original fields + 2 appended columns
            original = b";".join(line.rstrip(b"\r\n").split(b";")[:-2]) + b"\r\n"
            out[original] += 1
    assert out == Counter(data_lines(GOOD))  # nothing dropped, altered or invented


def test_metadata_is_separate_and_complete(tmp_path):
    land(tmp_path)
    meta_file = next((tmp_path / "landing" / "policy_period").rglob("_batch.json"))
    meta = json.loads(meta_file.read_text(encoding="utf-8"))
    for key in ("batch_id", "ingested_at", "source_file", "source_sha256", "renewal_year",
                "renewal_month", "period_start_min", "period_start_max",
                "record_origin"):  # fmt: skip
        assert key in meta
    assert meta["record_origin"] == "synthetic_fixture"
    assert meta["batch_id"].startswith(f"pp-{meta['renewal_year']:04d}{meta['renewal_month']:02d}-")


# ------------------------------------------------------------- idempotency


def test_full_rerun_does_not_increase_landed_records(tmp_path):
    first = land(tmp_path)
    landing = tmp_path / "landing"
    before = {f: f.read_bytes() for f in landed_files(landing)}
    count_before = sum(len(data_lines(f)) for f in before)

    second = land(tmp_path)
    after = {f: f.read_bytes() for f in landed_files(landing)}
    assert {b["status"] for b in second["batches"]} == {"already_landed"}
    assert after == before
    assert sum(len(data_lines(f)) for f in after) == count_before
    assert second["summary"] == first["summary"]


def test_single_batch_rerun_is_a_no_op(tmp_path):
    land(tmp_path)
    ledger_before = (tmp_path / "landing" / "_control" / "batch_ledger.json").read_bytes()
    again = land(tmp_path, only="2017-01")
    assert [b["status"] for b in again["batches"]] == ["already_landed"]
    assert (tmp_path / "landing" / "_control" / "batch_ledger.json").read_bytes() == ledger_before


def test_tampered_landed_file_is_detected(tmp_path):
    land(tmp_path)
    target = landed_files(tmp_path / "landing")[0]
    target.write_bytes(target.read_bytes() + b"9999;tampered\r\n")
    with pytest.raises(replay.LandingIntegrityError):
        land(tmp_path)


def test_changed_source_conflicts_unless_replace(tmp_path):
    src = tmp_path / "fixtures" / "changed.csv"
    src.parent.mkdir()
    shutil.copy(GOOD, src)
    land(tmp_path, source=src)
    src.write_bytes(src.read_bytes().replace(b"300.00", b"301.00", 1))
    with pytest.raises(replay.BatchConflictError):
        land(tmp_path, source=src)
    report = land(tmp_path, source=src, replace=True)
    assert all(b["status"] == "landed" for b in report["batches"])


def test_out_of_order_landing_is_recorded(tmp_path):
    land(tmp_path, only="2017-01")
    land(tmp_path, only="2016-06")
    ledger = json.loads((tmp_path / "landing" / "_control" / "batch_ledger.json").read_text())
    flags = {
        b["renewal_month"]: b["out_of_order"]
        for b in ledger["batches"].values()
        if b["dataset"] == "policy_period"
    }
    assert flags == {1: False, 6: True}


# ------------------------------------------------------------- reconciliation


def test_reconciliation_balances_source_landed_quarantined(tmp_path):
    s = land(tmp_path)["summary"]
    assert s["source_rows"] == 9
    assert (s["landed_rows"], s["quarantined_rows"], s["rejected_rows"]) == (6, 3, 0)
    assert s["quarantine_reason_counts"] == {"LICENCE_AFTER_RENEWAL": 2, "START_AFTER_RENEWAL": 2}
    assert s["duplicate_rows"] == 1 and s["duplicate_keys"] == 1
    assert s["complete"] and s["balanced"]
    with (tmp_path / "landing" / "_control" / "reconciliation.csv").open(encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert all(r["balanced"] == "True" for r in rows)
    assert sum(int(r["source_rows"]) for r in rows) == s["source_rows"]


def test_partial_run_is_not_reported_as_balanced(tmp_path):
    s = land(tmp_path, through="2016-06")["summary"]
    assert s["complete"] is False and s["balanced"] is None


def test_unreadable_rows_are_rejected_with_reasons(tmp_path):
    s = land(tmp_path, source=MALFORMED)["summary"]
    assert s["rejected_rows"] == 2
    assert s["rejected_reason_counts"] == {"UNREADABLE_RENEWAL_DATE": 1, "FIELD_COUNT_MISMATCH": 1}
    assert s["source_rows"] == s["landed_rows"] + s["quarantined_rows"] + s["rejected_rows"]
    assert s["balanced"]


def test_claim_type_sample_landed_whole_with_duplicates_counted(tmp_path):
    s = land(tmp_path)["summary"]["claim_type_sample"]
    assert (s["source_rows"], s["landed_rows"], s["duplicate_rows"]) == (3, 3, 1)
    landed = tmp_path / "landing" / "claim_type_sample" / "source_version=2" / "part-0000.csv"
    assert landed.read_bytes() == SAMPLE.read_bytes()


# ------------------------------------------------------------- guards


def test_synthetic_records_cannot_be_landed_as_source(tmp_path):
    with pytest.raises(replay.LandingError, match="fixtures"):
        replay.run(settings_for(tmp_path), source_path=GOOD, sample_path=SAMPLE)


def test_synthetic_origin_only_from_fixture_folder(tmp_path):
    outside = tmp_path / "elsewhere.csv"
    shutil.copy(GOOD, outside)
    with pytest.raises(replay.LandingError, match="fixtures"):
        replay.run(settings_for(tmp_path), record_origin="synthetic_fixture", source_path=outside)


def test_unimplemented_storage_fails_clearly(tmp_path):
    s = settings_for(tmp_path, STORAGE="volume")
    with pytest.raises(NotImplementedError, match="volume"):
        replay.run(s, record_origin="synthetic_fixture", source_path=GOOD)
