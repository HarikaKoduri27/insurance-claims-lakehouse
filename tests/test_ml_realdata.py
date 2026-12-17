"""Step 9 on the REAL data (Docker: data/ mounted). Lands, builds Bronze and Silver in a
temporary lakehouse, trains, logs to a temporary local MLflow store and scores to Gold.

Pins only what the pipeline must reconcile to (populations tie to the Step 8 evidence)
and structural guarantees. Model metrics are reported, not asserted to beat anything:
they are whatever the run produces. The aggregate results go to data/evidence/
(gitignored) for the write-up.
"""

import json
from pathlib import Path

import pytest

from claims_lakehouse.config import Settings
from claims_lakehouse.land import replay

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
def out(spark, tmp_path_factory):
    pytest.importorskip("sklearn")
    pytest.importorskip("mlflow")
    from claims_lakehouse.bronze import ingest
    from claims_lakehouse.ml import run as ml_run
    from claims_lakehouse.silver import run as silver

    tmp = tmp_path_factory.mktemp("real_ml")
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
    silver.run(settings, spark=spark)
    result = ml_run.run(settings, spark=spark, mlflow_dir=tmp / "mlflow")
    evidence = ROOT / "data" / "evidence"
    evidence.mkdir(parents=True, exist_ok=True)
    control = settings.lakehouse_dir / "_control"
    for name in ("ml_results.json", "ml_evaluation.md"):
        (evidence / f"realdata_{name}").write_text(
            (control / name).read_text(encoding="utf-8"), encoding="utf-8"
        )
    return result


def test_real_populations_tie_to_step8_evidence(out):
    p = out["results"]["populations"]
    assert p["all_silver_periods"] == 105_457
    assert p["excluded_zero_exposure_periods"] == 14_431 + 404
    assert p["excluded_other_periods"] == 0
    # train + test = mature headline population of the reconciliation evidence
    assert p["train"]["periods"] + p["test"]["periods"] == 58_940
    assert round(p["train"]["exposure_years"] + p["test"]["exposure_years"], 1) == round(
        57_496.33, 1
    )
    assert p["immature_2018"]["periods"] == 90_622 - 58_940
    assert (
        p["selection_fit"]["periods"] + p["selection_validation"]["periods"]
        == (p["train"]["periods"])
    )


def test_real_ablation_and_strata_are_reported(out):
    r = out["results"]
    assert set(r["variants"]) == {"full", "ablation"}
    p = r["populations"]
    assert (
        p["test_first_observed"]["periods"] + p["test_later_observed"]["periods"]
        == (p["test"]["periods"])
    )
    assert r["prior_policies_in_force_zero_iff_first_observed"]
    assert r["drift"]["composition_2016_vs_2017"]["check_parts_sum_to_total"]


def test_real_metrics_are_reported_against_baselines(out):
    tm = out["results"]["test_metrics"]
    assert {"freq_glm", "freq_gbm", "freq_null"} == set(tm["frequency"])
    assert {"sev_glm", "sev_gbm", "sev_null"} == set(tm["severity"])
    for m in tm["frequency"].values():
        assert m["actual_claims"] == tm["frequency"]["freq_null"]["actual_claims"]
    # single-feature-leak alarm from the ML plan: no near-perfect ranking
    for v in out["results"]["variants"].values():
        t = v["test_metrics"]
        for m in (*t["frequency"].values(), *t["expected_cost"].values()):
            assert m["gini_normalized"] is None or m["gini_normalized"] < 0.9


def test_real_queue_and_suppression(out):
    s, q, summary = out["scores"], out["queue"], out["summary"]
    assert len(s) == 90_622
    for cohort, g in s.groupby("scoring_cohort"):
        assert abs(len(q[q["scoring_cohort"] == cohort]) - len(g) / 10) <= 1
    published = summary[~summary["suppressed"]]
    assert (published["contracts"] >= 10).all()
    assert summary.loc[summary["suppressed"], "contracts"].isna().all()
    assert summary.loc[summary["is_immature"], "actual_claims_cost_eur"].isna().all()
    cols = " ".join(q.columns).lower()
    assert "birth" not in cols and "licence" not in cols and "band" not in cols


def test_real_mlflow_registry_entries(out):
    m = out["results"]["mlflow"]
    assert set(m["registered_models"]) == {
        "frequency",
        "severity",
        "frequency_ablation",
        "severity_ablation",
    }
    assert all(v["version"] >= 1 for v in m["registered_models"].values())
    assert "evaluation/calibration_deciles.json" in m["parent_run_artifacts"]
    json.dumps(out["results"], default=str)  # results are serializable aggregates
