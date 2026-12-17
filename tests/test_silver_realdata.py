"""Silver on the REAL data (Docker: data/ mounted). Lands, ingests Bronze, builds Silver,
then reruns Silver. Pins the counts the reconciliation must explain."""

import json
from decimal import Decimal
from pathlib import Path

import pytest

from claims_lakehouse.bronze import ingest
from claims_lakehouse.config import Settings
from claims_lakehouse.land import replay
from claims_lakehouse.silver import run as silver

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"

pytestmark = [
    pytest.mark.realdata,
    pytest.mark.spark,
    pytest.mark.skipif(
        not (RAW / replay.MAIN_FILE).is_file() or not (ROOT / "data" / "manifest.json").is_file(),
        reason="real data not downloaded (run scripts/download_data.py)",
    ),
]


@pytest.fixture(scope="module")
def runs(spark, tmp_path_factory):
    tmp = tmp_path_factory.mktemp("real_silver")
    settings = Settings.from_env(
        env={
            "DATA_DIR": str(ROOT / "data"),
            "LANDING_DIR": str(tmp / "landing"),
            "LAKEHOUSE_DIR": str(tmp / "lakehouse"),
            "CHECKPOINT_DIR": str(tmp / "lakehouse" / "_checkpoints"),
        },
        dotenv_path=None,
    )
    replay.run(settings)
    ingest.run(settings, spark=spark)
    first = silver.run(settings, spark=spark)
    second = silver.run(settings, spark=spark)
    evidence = ROOT / "data" / "evidence"
    evidence.mkdir(parents=True, exist_ok=True)
    (evidence / "silver_reconciliation_realdata.json").write_text(
        json.dumps({"first": first, "second": second}, indent=2, default=str), encoding="utf-8"
    )
    return first, second


def test_real_silver_reconciles_to_bronze(runs):
    s = runs[0]["summary"]
    assert s["bronze_rows_processed"] == s["bronze_rows_total"] == 105_457
    assert s["batches_processed"] == 37
    assert s["silver_rows"] == 105_457
    assert s["superseded_versions"] == 0 and s["parse_error_rows"] == 0
    assert s["rows_with_parse_errors_retained"] == 0
    assert s["bronze_quarantine_rows"] == 98  # separate, not read by Silver
    assert s["balanced"]


def test_real_silver_null_conversions_and_flags(runs):
    s = runs[0]["summary"]
    assert s["bronze_fuel_na"] == s["silver_fuel_null"] == 1_761
    assert s["bronze_length_na"] == s["silver_length_null"]
    assert s["bronze_date_lapse_empty"] == s["silver_lapse_date_null"] == 70_332
    assert s["power_missing_rows"] == 1_761
    assert s["lapsed_at_renewal_rows"] == 14_431
    assert s["lapse_in_period_rows"] == 3_518
    assert s["lapse_before_period_rows"] == 404
    assert s["mature_rows"] == 69_689 and s["immature_rows"] == 35_768
    assert s["immature_rows_not_2018"] == 0
    assert s["zero_exposure_rows"] == s["lapsed_at_renewal_rows"] + s["lapse_before_period_rows"]


def test_real_lapse_before_period_zero_exposure_values_kept(runs):
    """DD-022 on the real data: 404 rows stay, exposure 0, premium and cost unchanged."""
    s = runs[0]["summary"]
    assert s["silver_rows"] == 105_457 and s["lapse_before_period_rows"] == 404
    assert s["exposure_years_lapse_before_period"] == 0
    # Before DD-022: 74,277.22, of which these rows carried 332.24. The difference of the
    # two rounded figures is 73,944.98; the total rounded once is 73,944.99 (confirmed run).
    assert s["exposure_years_total"] == pytest.approx(73_944.99, abs=0.005)
    assert s["exposure_years_mature"] == pytest.approx(57_496.33, abs=0.005)
    assert s["premium_lapse_before_period"] == Decimal("130032.57")
    assert s["claims_cost_lapse_before_period"] == 0
    sens = {(r["scope"], r["population"]): r for r in runs[0]["metric_sensitivity"]}
    full, head = sens[("all", "all_periods")], sens[("all", "headline_excl_both")]
    assert full["periods"] == 105_457 and head["periods"] == 105_457 - 14_431 - 404
    assert full["annual_premium"] == s["premium_total"]
    assert head["exposure_years"] == full["exposure_years"] == s["exposure_years_total"]


def test_real_silver_scd2_and_continuity(runs):
    s = runs[0]["summary"]
    assert s["continuity_gaps"] == 0 and s["continuity_overlaps"] == 0
    assert s["dim_current_versions"] == s["dim_contracts"] == s["silver_contracts"]
    assert s["restricted_date_rows"] == s["silver_contracts"]
    assert s["dim_continuity_gaps"] == 0


def test_real_claim_type_sample_deduplicated(runs):
    s = runs[0]["summary"]
    assert (s["sample_bronze_rows"], s["sample_silver_rows"], s["sample_duplicates_removed"]) == (
        7_366,
        7_234,
        132,
    )
    assert s["sample_source_rows_represented"] == 7_366 and s["sample_parse_failures"] == 0


def test_real_silver_rerun_is_a_no_op(runs):
    first, second = runs
    assert second["run"]["batches_processed_this_run"] == []
    assert second["summary"] == first["summary"]
