"""End-to-end reconciliation on SYNTHETIC fixtures (CI): the pipeline runs twice."""

import pytest

from bronze_helpers import settings_for
from claims_lakehouse.reconcile import evidence as E
from claims_lakehouse.reconcile.run import build
from gold_helpers import GOLD_FIXTURE, GOLD_SAMPLE

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def ev(spark, tmp_path_factory):
    tmp = tmp_path_factory.mktemp("e2e")
    return build(
        settings_for(tmp),
        spark=spark,
        source_path=GOLD_FIXTURE,
        sample_path=GOLD_SAMPLE,
        record_origin="synthetic_fixture",
    )


def test_every_pipeline_gate_passes(ev):
    failed = [(g["gate"], g["check"], g["actual"]) for g in ev["gates"] if g["status"] == "FAIL"]
    assert failed == []
    assert sum(g["status"] == "NOT IMPLEMENTED" for g in ev["gates"]) == 3


def test_evidence_is_aggregate_only(ev):
    E.assert_aggregate_only(ev)
    assert ev["record_origin"] == "synthetic_fixture"


def test_counts_and_money_tie_from_source_to_gold(ev):
    assert ev["source"]["rows"] == ev["gold"]["fact_rows"] == 80
    assert ev["source"]["premium"] == ev["gold"]["premium"]
    assert ev["source"]["claims_cost"] == ev["gold"]["claims_cost"]
    assert ev["silver"]["zero_exposure_rows"] == 15  # 12 lapsed at renewal + 3 before the period
    assert ev["silver"]["immature_rows"] == 10
    assert [s["stage"] for s in ev["stages"]][0] == "Source file"


def test_batches_and_idempotency(ev):
    assert ev["batches"]["balanced"] == ev["batches"]["count"] == ev["batches"]["in_source"] == 4
    i = ev["idempotency"]
    assert set(i["landing"]["rerun_batch_status"]) == {"already_landed"}
    assert i["landing"]["files_unchanged"] and i["bronze"]["delta_unchanged"]
    assert i["silver"]["rerun_rows_changed"] == 0 and i["gold"]["rerun_rows_changed"] == 0


def test_claim_type_sample_lineage(ev):
    ct = ev["claim_type_sample"]
    assert (ct["source_rows"], ct["silver_rows"], ct["silver_duplicates_removed"]) == (28, 27, 1)
    assert ct["gold_published_rows"] + ct["gold_suppressed_rows"] == 27
    assert ct["fact_columns_from_sample"] == 0


def test_scd2_and_leakage(ev):
    assert ev["scd2"]["overlapping_version_pairs"] == 0
    assert ev["scd2"]["fact_rows_without_exactly_one_version"] == 0
    assert ev["leakage"]["prior_feature_mismatches"] == 0
    assert ev["leakage"]["rows_checked"] == 80


def test_render_fills_every_block(ev, tmp_path):
    names = E.render_blocks(ev)
    report = tmp_path / "r.md"
    report.write_text(
        "".join(f"<!-- BEGIN GENERATED: {n} -->\n<!-- END GENERATED: {n} -->\n" for n in names),
        encoding="utf-8",
    )
    assert E.render_report(ev, report)
    assert "G07" in report.read_text(encoding="utf-8")
