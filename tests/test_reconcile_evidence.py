"""Evidence guard, report rendering and reconciliation invariants (no Spark)."""

import copy

import pytest

from claims_lakehouse.reconcile import evidence as E
from claims_lakehouse.reconcile.run import pipeline_gates

COMMITTED = E.EVIDENCE_FILE.is_file()


def minimal(**extra) -> dict:
    return {"schema_version": 1, "content": "aggregates", "data_cutoff": "2018-12-31", **extra}


# ------------------------------------------------------------------ guard


def test_guard_accepts_aggregates():
    E.assert_aggregate_only(
        minimal(
            source={"rows": 10, "premium": "12.50"},
            batches={"by_month": [{"month": "2016-03", "source_rows": 4}]},
        )
    )


@pytest.mark.parametrize(
    "payload",
    [
        {"source": {"contract_id": 123}},
        {"source": {"ID": 123}},
        {"batches": {"by_month": [{"date_birth": "x"}]}},
        {"privacy": {"birth_date_min": "1950"}},
        {"landing": {"note": "first renewal on 2016-03-01"}},
        {"landing": {"note": "renewed 01/03/2016"}},
        {"gold": {"period_start_date": "2016"}},
        {"silver": {"records": [1, 2]}},
        {"stages": list(range(65))},
        {"leakage": {"x": "y" * 401}},
        {"source": {"raw_line_hex": "ab"}},
        {"unexpected_section": 1},
        {"source": {"a": {"b": {"c": {"d": {"e": {"f": {"g": 1}}}}}}}},
        {"source": {"blob": b"bytes"}},
    ],
)
def test_guard_rejects_record_level_or_personal_data(payload):
    with pytest.raises(E.EvidenceError):
        E.assert_aggregate_only(minimal(**payload))


def test_data_cutoff_is_the_only_date_allowed():
    with pytest.raises(E.EvidenceError):
        E.assert_aggregate_only(minimal(source={"data_cutoff_copy": "2018-12-31"}))


def test_write_evidence_refuses_bad_payload(tmp_path):
    with pytest.raises(E.EvidenceError):
        E.write_evidence(minimal(source={"contract_id": 1}), tmp_path / "e.json")
    assert not (tmp_path / "e.json").exists()


# ------------------------------------------------------------------ committed evidence


@pytest.mark.skipif(not COMMITTED, reason="evidence not generated yet")
def test_committed_evidence_is_aggregate_only_and_report_is_in_sync():
    ev = E.load_evidence()  # runs the guard
    text = E.REPORT_FILE.read_text(encoding="utf-8")
    assert E.apply_blocks(text, E.render_blocks(ev)) == text, (
        "run: python -m claims_lakehouse.reconcile render"
    )
    assert ev["record_origin"] == "source"
    assert len(E.EVIDENCE_FILE.read_bytes()) < 200_000  # a summary, not a dump


@pytest.mark.skipif(not COMMITTED, reason="evidence not generated yet")
def test_committed_gates_pass_or_are_marked_not_implemented():
    ev = E.load_evidence()
    gates = ev["gates"] + (ev["test_runs"] or {}).get("gates", [])
    assert {g["status"] for g in gates} <= {"PASS", "NOT IMPLEMENTED"}
    pending = [g["check"] for g in gates if g["status"] == "NOT IMPLEMENTED"]
    assert any("Unity Catalog" in c for c in pending) and any("Auto Loader" in c for c in pending)
    assert pipeline_gates(ev) == ev["gates"]  # statuses are recomputable from the numbers


@pytest.mark.skipif(not COMMITTED, reason="evidence not generated yet")
@pytest.mark.parametrize(
    ("path", "gate"),
    [
        (("landing", "quarantined_rows"), "G01"),
        (("bronze", "rows"), "G02"),
        (("gold", "fact_rows"), "G04"),
        (("silver", "exposure_years"), "G06"),
        (("scd2", "overlapping_version_pairs"), "G12"),
        (("leakage", "prior_feature_mismatches"), "G13"),
        (("privacy", "gold_exact_date_or_age_columns"), "G14"),
        (("suppression", "recoverable_cells"), "G15"),
        (("claim_type_sample", "fact_columns_from_sample"), "G16"),
    ],
)
def test_a_broken_invariant_fails_its_gate(path, gate):
    ev = copy.deepcopy(E.load_evidence())
    section, key = path
    ev[section][key] = ev[section][key] + 1
    status = {g["gate"]: g["status"] for g in pipeline_gates(ev)}
    assert status[gate] == "FAIL"


@pytest.mark.skipif(not COMMITTED, reason="evidence not generated yet")
def test_unbalanced_batch_fails_the_batch_gate():
    ev = copy.deepcopy(E.load_evidence())
    ev["batches"]["balanced"] -= 1
    assert {g["gate"]: g["status"] for g in pipeline_gates(ev)}["G07"] == "FAIL"


@pytest.mark.skipif(not COMMITTED, reason="evidence not generated yet")
def test_committed_evidence_accounts_for_every_difference():
    ev = E.load_evidence()
    s, la, sv, gd = ev["source"], ev["landing"], ev["silver"], ev["gold"]
    assert s["rows"] == la["landed_rows"] + la["quarantined_rows"] + la["rejected_rows"]
    assert (
        gd["fact_rows"]
        == sv["rows"]
        == la["landed_rows"] - sv["superseded_versions"] - sv["parse_error_rows"]
    )
    assert sv["zero_exposure_rows"] == sv["lapsed_at_renewal_rows"] + sv["lapse_before_period_rows"]
    ct = ev["claim_type_sample"]
    assert ct["bronze_rows"] - ct["silver_duplicates_removed"] == ct["silver_rows"]
    assert ct["gold_published_rows"] + ct["gold_suppressed_rows"] == ct["silver_rows"]
