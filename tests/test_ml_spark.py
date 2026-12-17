"""ML pipeline on SYNTHETIC fixtures through the real code path (land -> Bronze -> Silver ->
model frame -> train -> MLflow -> Gold scores). Runs in CI and Docker (Spark required)."""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("sklearn")
pytest.importorskip("mlflow")

from bronze_helpers import settings_for  # noqa: E402
from claims_lakehouse.ml import features, score  # noqa: E402
from claims_lakehouse.ml import run as ml_run  # noqa: E402
from claims_lakehouse.ml import train as tr  # noqa: E402
from claims_lakehouse.silver.sql_runner import sql_dir  # noqa: E402
from ml_helpers import CHANGE_FROM, ML_FIXTURE_FUTURE_CHANGED, build_ml_silver  # noqa: E402

pytestmark = pytest.mark.spark

FRAME_COLUMNS = [
    "contract_id",
    "period_start_date",
    "renewal_month_key",
    "is_mature",
    "in_headline",
    "exposure_years",
    "claims_count",
    "claims_cost",
    *features.FEATURES,
    "record_origin",
]


@pytest.fixture(scope="module")
def base(spark, tmp_path_factory):
    tmp = tmp_path_factory.mktemp("ml_base")
    settings = build_ml_silver(spark, tmp)
    mlflow_dir = tmp / "mlflow"
    out = ml_run.run(settings, spark=spark, mlflow_dir=mlflow_dir)
    return {"settings": settings, "tmp": tmp, "mlflow_dir": mlflow_dir, **out}


@pytest.fixture(scope="module")
def changed(spark, tmp_path_factory):
    tmp = tmp_path_factory.mktemp("ml_changed")
    settings = build_ml_silver(spark, tmp, ML_FIXTURE_FUTURE_CHANGED)
    frame = tr.load_frame(spark, settings)
    return {"frame": frame, **tr.train(frame)}


def _keyed(frame: pd.DataFrame) -> pd.DataFrame:
    f = frame.copy()
    f["period_start_date"] = pd.to_datetime(f["period_start_date"])
    return f.set_index(["contract_id", "period_start_date"]).sort_index()


# ---------------------------------------------------------------- model frame


def test_model_frame_selects_only_allow_listed_columns(spark, base):
    frame = tr.load_frame(spark, base["settings"])
    assert sorted(frame.columns) == sorted(FRAME_COLUMNS)
    assert len(frame.columns) == len(FRAME_COLUMNS)
    sql = (sql_dir() / "ml" / "01_model_frame.sql").read_text(encoding="utf-8").lower()
    body = sql.split("select", 1)[1]
    for banned in (
        "claims_history",
        "seniority",
        "max_polic",
        "max_product",
        "payment",
        "vehicle_value",
        "birth",
        "licence",
        "age_at_period_start",
        "driving_experience_years",
        "vehicle_age_years",
        "annual_premium",
        "lapse_in_period",
    ):
        assert banned not in body.replace("prior_policies_in_force", ""), banned
    assert (frame["record_origin"] == "synthetic_fixture").all()


def test_fixture_spans_train_test_and_immature_windows(base):
    pops = base["results"]["populations"]
    for name in ("train", "test", "immature_2018"):
        assert pops[name]["periods"] > 0, name
    assert pops["excluded_other_periods"] == 0
    f = base["frame"]
    assert (f.loc[f["population"].isin(["train", "test"]), "is_mature"]).all()
    assert (f.groupby("contract_id").size() > 1).any()


# ---------------------------------------------------------------- end-to-end leakage


def test_future_changes_do_not_change_earlier_features_targets_or_predictions(base, changed):
    a, b = _keyed(base["frame"]), _keyed(changed["frame"])
    assert a.index.equals(b.index)
    early = a.index.get_level_values("period_start_date") < pd.Timestamp(CHANGE_FROM)
    late = ~early
    feats = list(features.FEATURES)
    # the fixture really changes the future: outcomes after the cut-off differ
    assert not a.loc[late, "claims_count"].equals(b.loc[late, "claims_count"])
    # ... and nothing about an earlier period does
    pd.testing.assert_frame_equal(a.loc[early, feats], b.loc[early, feats])
    pd.testing.assert_frame_equal(
        a.loc[early, ["claims_count", "claims_cost", "exposure_years", "population"]],
        b.loc[early, ["claims_count", "claims_cost", "exposure_years", "population"]],
    )
    # periods in the test window depend only on earlier periods too
    in_test = a["population"].eq("test")
    pd.testing.assert_frame_equal(a.loc[in_test, feats], b.loc[in_test, feats])
    # identical training data -> identical models -> identical predictions
    Xa = features.feature_matrix(a.loc[early].reset_index())
    for name, model in base["models"].items():
        assert np.array_equal(model.predict(Xa), changed["models"][name].predict(Xa)), name
    ra, rb = base["results"], changed["results"]
    assert ra["populations"]["train"] == rb["populations"]["train"]
    assert ra["selection"] == rb["selection"]


def test_snapshot_columns_never_reach_the_model_frame(base, changed):
    """The changed fixture also alters N_claims_history, Seniority, Max_*, Payment and
    Value_vehicle on every row: no feature of any period may move because of that."""
    a, b = _keyed(base["frame"]), _keyed(changed["frame"])
    first = a["prior_periods_observed"].eq(0)
    pd.testing.assert_frame_equal(
        a.loc[first, list(features.FEATURES)], b.loc[first, list(features.FEATURES)]
    )


# ---------------------------------------------------------------- MLflow


def test_mlflow_run_artifacts_and_registry(base):
    import mlflow
    from mlflow import MlflowClient

    uri = tr.tracking_uri(base["mlflow_dir"])
    client = MlflowClient(uri, uri)
    exp = client.get_experiment_by_name(tr.EXPERIMENT)
    assert exp is not None
    m = base["results"]["mlflow"]
    parent = client.get_run(m["_run_ids"]["parent"])
    p = parent.data.params
    assert p["seed"] == str(tr.SEED)
    assert p["split_train"] == "2015-11 to 2017-06" and p["split_test"] == "2017-07 to 2017-12"
    assert p["features"] == ",".join(features.FEATURES)
    assert int(p["train_periods"]) == base["results"]["populations"]["train"]["periods"]
    assert "git_commit" in parent.data.tags
    for a in (
        "feature_config.json",
        "evaluation/test_metrics.json",
        "evaluation/calibration_deciles.json",
        "evaluation/segment_calibration.json",
        "evaluation/drift.json",
        "evaluation/selection.json",
        "evaluation/ablation.json",
        "evaluation/by_observation.json",
    ):
        assert a in m["parent_run_artifacts"], a
    cfg = mlflow.artifacts.load_dict(f"{parent.info.artifact_uri}/feature_config.json")
    assert cfg["features"]["numeric"] == list(features.NUMERIC)
    for name in m["child_runs"]:
        run = client.get_run(m["_run_ids"][name])
        assert run.data.params["seed"] == str(tr.SEED)
        assert any(k.startswith("test_") for k in run.data.metrics)
    assert set(m["registered_models"]) == {
        "frequency",
        "severity",
        "frequency_ablation",
        "severity_ablation",
    }
    assert len(m["child_runs"]) == 10
    for reg in m["registered_models"].values():
        fs = reg["feature_set"]
        mv = client.get_model_version_by_alias(reg["name"], tr.ALIAS)
        assert int(mv.version) == reg["version"]
        assert mv.tags["feature_set"] == fs
        target = "frequency" if reg["estimator"].startswith("freq") else "severity"
        assert reg["estimator"] == base["results"]["variants"][fs]["selection"][target]["selected"]
        loaded = mlflow.sklearn.load_model(f"models:/{reg['name']}@{tr.ALIAS}")
        X = features.feature_matrix(base["frame"].head(20), fs)
        own = base["models"] if fs == "full" else base["ablation_models"]
        assert np.allclose(loaded.predict(X), own[reg["estimator"]].predict(X))


# ---------------------------------------------------------------- Gold tables


def test_gold_ml_tables_written_and_private(spark, base):
    from claims_lakehouse.bronze.spark_io import Target

    s = base["settings"]
    t = {k: Target.named(s, s.gold_schema, n).read(spark) for k, n in score.ML_TABLES.items()}
    assert t["t_ml_policy_score"].count() == len(base["scores"])
    assert t["t_ml_review_queue"].count() == len(base["queue"])
    for df in t.values():
        cols = [c.lower() for c in df.columns]
        for bad in ("birth", "licence", "age_at", "experience_years", "vehicle_age_years"):
            assert not any(bad in c for c in cols)
    q = t["t_ml_review_queue"]
    assert set(q.columns) == set(score.QUEUE_COLUMNS)
    summary = t["t_ml_review_queue_summary"].toPandas()
    published = summary[~summary["suppressed"]]
    assert (published["contracts"] >= 10).all()
    assert summary.loc[summary["suppressed"], "contracts"].isna().all()
    imm = t["t_ml_policy_score"].where("scoring_cohort = 'immature_2018'")
    assert imm.count() > 0 and imm.where("NOT is_immature").count() == 0
    assert (settings_for(base["tmp"]).lakehouse_dir / "_control" / "ml_results.json").is_file()


def test_rerun_reproduces_gold_scores(spark, base, tmp_path: Path):
    again = ml_run.run(base["settings"], spark=spark, mlflow_dir=None, write=False)
    a = base["scores"].drop(columns=["frequency_model", "severity_model"])
    b = again["scores"].drop(columns=["frequency_model", "severity_model"])
    pd.testing.assert_frame_equal(a, b)
