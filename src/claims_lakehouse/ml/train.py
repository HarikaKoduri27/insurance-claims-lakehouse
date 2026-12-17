"""Training, selection, evaluation and MLflow logging (step 9).

Order of work:
1. Build the model frame from Silver (``sql/ml/01_model_frame.sql``) and assign each period
   to train / test / immature_2018 / excluded.
2. Selection: fit GLM baseline and GBM challenger on Nov 2015-Dec 2016, compare on the
   validation slice Jan-Jun 2017 (still inside the training window). The test set is
   never used to choose.
3. Refit every model on the full training window, evaluate all of them on the test set.
4. Log parameters, metrics, artifacts and models to a local MLflow store (SQLite) and
   register the selected frequency and severity models in the local model registry.
"""

from __future__ import annotations

import json
import os
import platform
import subprocess
from pathlib import Path

import numpy as np
import pandas as pd

from claims_lakehouse.ml import drift, evaluate
from claims_lakehouse.ml.features import (
    ABLATION_REMOVED,
    CATEGORICAL,
    EXCLUDED,
    FEATURE_FAMILIES,
    FEATURE_SETS,
    FEATURES,
    NUMERIC,
    PRIMARY,
    SPLIT,
    assign_population,
    feature_matrix,
    features_for,
    first_observed,
)
from claims_lakehouse.ml.models import MODEL_FAMILY, SEED, TWEEDIE_POWER, fit, intercepts

EXPERIMENT = "claims-lakehouse-step9"
REGISTERED = {
    ("full", "frequency"): "claims_frequency",
    ("full", "severity"): "claims_severity",
    ("ablation", "frequency"): "claims_frequency_ablation",
    ("ablation", "severity"): "claims_severity_ablation",
}
ALIAS = "selected"
# skops (MLflow 3 sklearn format) refuses types it has not been told to trust: our own GLM
# transform and the gradient-boosting tree predictor. Safe here only because this job writes
# the model files itself into a local store; never load models from an untrusted store.
TRUSTED_TYPES = [
    "claims_lakehouse.ml.models.glm_numeric",
    "functools.partial",
    "sklearn.ensemble._hist_gradient_boosting.predictor.TreePredictor",
    "sklearn.utils.validation.check_array",
    "sklearn._loss.loss.HalfTweedieLoss",
    "sklearn._loss.loss.HalfPoissonLoss",
    "sklearn._loss.loss.HalfGammaLoss",
]
SEGMENTS = ("risk_type", "area", "distribution_channel", "age_band")


class SplitError(RuntimeError):
    pass


def load_frame(spark, settings) -> pd.DataFrame:
    from claims_lakehouse.silver import run as silver
    from claims_lakehouse.silver.sql_runner import run_file, sql_dir

    params = {"t_policy_period": silver.targets(settings)["t_policy_period"].sql_ref}
    sdf = run_file(spark, sql_dir() / "ml" / "01_model_frame.sql", params)
    frame = pd.DataFrame.from_records([r.asDict() for r in sdf.collect()], columns=sdf.columns)
    for c in ("exposure_years", "claims_cost", "prior_claims_cost"):
        frame[c] = frame[c].astype("float64")
    for c in (
        "claims_count",
        "prior_claims_count",
        "prior_periods_observed",
        "prior_policies_in_force",
    ):
        frame[c] = frame[c].astype("int64")
    return frame


def split_frame(frame: pd.DataFrame, split=SPLIT) -> pd.DataFrame:
    if not split.train_start <= split.train_end < split.test_start <= split.test_end:
        raise SplitError(f"train window must end before the test window starts: {split}")
    if split.test_end.year >= 2018:
        raise SplitError("2018 periods are immature and may not be evaluated")
    frame = frame.copy()
    frame["population"] = assign_population(frame, split)
    start = pd.to_datetime(frame["period_start_date"])
    tr, te = start[frame["population"] == "train"], start[frame["population"] == "test"]
    if len(tr) and len(te) and not tr.max() < te.min():
        raise SplitError("a training period starts on or after a test period")
    if (start[frame["population"].isin(["train", "test"])].dt.year >= 2018).any():
        raise SplitError("2018 periods reached training or test")
    return frame


def _pred(models, name, X):
    return np.maximum(models[name].predict(X), evaluate.EPS)


FREQ, SEV = ("freq_glm", "freq_gbm"), ("sev_glm", "sev_gbm")


def _select(feature_set: str, fpart: pd.DataFrame, vpart: pd.DataFrame) -> dict:
    """Pre-fixed rule: the challenger is chosen only if its validation deviance is lower."""
    Xf, Xv = feature_matrix(fpart, feature_set), feature_matrix(vpart, feature_set)
    vnull = intercepts(fpart)
    selection = {}
    for target, (base, chal), metric in (
        ("frequency", FREQ, "mean_poisson_deviance"),
        ("severity", SEV, "mean_gamma_deviance"),
    ):
        scores = {}
        for name in (base, chal):
            m = fit(name, Xf, fpart, feature_set)
            p = np.maximum(m.predict(Xv), evaluate.EPS)
            res = (
                evaluate.frequency_metrics(vpart, p, vnull["freq_null"].value)
                if target == "frequency"
                else evaluate.severity_metrics(vpart, p, vnull["sev_null"].value)
            )
            scores[name] = res[metric]
        chosen = chal if scores[chal] < scores[base] else base
        selection[target] = {
            "metric": metric,
            "validation": {k: round(v, 6) for k, v in scores.items()},
            "selected": chosen,
            "rule": "challenger only if its validation deviance is lower than the baseline's",
        }
    return selection


def _evaluate(te: pd.DataFrame, rate: dict, sev: dict, pp: dict, nulls: dict, sel: dict) -> dict:
    f_null, s_null, pp_null = (nulls[k].value for k in ("freq_null", "sev_null", "pp_null"))
    out = {
        "population": drift.population_summary(te),
        "test_metrics": {
            "frequency": {n: evaluate.frequency_metrics(te, r, f_null) for n, r in rate.items()},
            "severity": {n: evaluate.severity_metrics(te, s, s_null) for n, s in sev.items()},
            "expected_cost": {n: evaluate.cost_metrics(te, p, pp_null) for n, p in pp.items()},
        },
    }
    if len(te) >= 10:
        out["calibration"] = {
            "frequency_selected": evaluate.deciles(te, rate[sel["frequency"]], "claims_count"),
            "frequency_baseline": evaluate.deciles(te, rate["freq_glm"], "claims_count"),
            "cost_selected": evaluate.deciles(te, pp["selected"], "claims_cost"),
            "cost_baseline": evaluate.deciles(te, pp["baseline_glm_x_glm"], "claims_cost"),
        }
    return out


def _variant(feature_set: str, tr, te, fpart, vpart) -> dict:
    selection = _select(feature_set, fpart, vpart)
    X_tr, X_te = feature_matrix(tr, feature_set), feature_matrix(te, feature_set)
    models = {name: fit(name, X_tr, tr, feature_set) for name in MODEL_FAMILY}
    nulls = intercepts(tr)
    rate = {n: _pred(models, n, X_te) for n in FREQ}
    rate["freq_null"] = nulls["freq_null"].predict(X_te)
    sev = {n: _pred(models, n, X_te) for n in SEV}
    sev["sev_null"] = nulls["sev_null"].predict(X_te)
    sel = {t: selection[t]["selected"] for t in ("frequency", "severity")}
    pp = {
        "intercept_only": nulls["pp_null"].predict(X_te),
        "baseline_glm_x_glm": rate["freq_glm"] * sev["sev_glm"],
        "challenger_gbm_x_gbm": rate["freq_gbm"] * sev["sev_gbm"],
        "selected": rate[sel["frequency"]] * sev[sel["severity"]],
        "alternative_tweedie_glm": _pred(models, "tweedie_glm", X_te),
    }
    overall = _evaluate(te, rate, sev, pp, nulls, sel)
    first = first_observed(te).to_numpy()
    by_observation = {}
    for label, mask in (("first_observed", first), ("later_observed", ~first)):
        sub = te[mask].reset_index(drop=True)
        by_observation[label] = _evaluate(
            sub,
            {k: v[mask] for k, v in rate.items()},
            {k: v[mask] for k, v in sev.items()},
            {k: v[mask] for k, v in pp.items()},
            nulls,
            sel,
        )
    return {
        "feature_set": feature_set,
        "features": list(features_for(feature_set)),
        "selection": selection,
        "test_metrics": overall["test_metrics"],
        "calibration": overall["calibration"],
        "segment_calibration": [
            row
            for s in SEGMENTS
            for row in evaluate.segment_calibration(te, rate[sel["frequency"]], pp["selected"], s)
        ],
        "by_observation": by_observation,
        "_models": models,
    }


def train(frame: pd.DataFrame, mlflow_dir: Path | None = None, seed: int = SEED) -> dict:
    if seed != SEED:
        raise ValueError("the random seed is fixed in models.SEED")
    frame = split_frame(frame)
    pop = frame["population"]
    tr, te, im = (
        frame[pop == p].reset_index(drop=True) for p in ("train", "test", "immature_2018")
    )
    # selection slices inside the training window
    vstart = pd.Timestamp(SPLIT.validation_start)
    fit_mask = pd.to_datetime(tr["period_start_date"]) < vstart
    fpart, vpart = tr[fit_mask].reset_index(drop=True), tr[~fit_mask].reset_index(drop=True)

    variants = {fs: _variant(fs, tr, te, fpart, vpart) for fs in FEATURE_SETS}
    full = variants[PRIMARY]
    models = full["_models"]
    sel_f = full["selection"]["frequency"]["selected"]
    nulls = intercepts(tr)

    # ---- drift and immature monitoring (never evaluation)
    X_im = feature_matrix(im)
    im_rate = _pred(models, sel_f, X_im) if len(im) else np.array([])
    immature = {
        **drift.population_summary(im),
        "expected_claims_selected_model": round(float((im_rate * im["exposure_years"]).sum()), 2),
        "note": "claims still developing at the 2019 extract; monitoring only",
    }
    eligible = frame[pop.isin(["train", "test", "immature_2018"])]
    drift_report = {
        "populations": {
            "train": drift.population_summary(tr),
            "test": drift.population_summary(te),
            "immature_2018": drift.population_summary(im),
        },
        "psi_train_vs_test": drift.feature_drift(tr, te),
        "psi_train_vs_immature": [
            {"feature": d["feature"], "psi": d["psi"]} for d in drift.feature_drift(tr, im)
        ]
        if len(im)
        else [],
        "segment_frequency": [
            r for s in SEGMENTS for r in drift.segment_frequency({"train": tr, "test": te}, s)
        ],
        "by_renewal_half": drift.by_renewal_half(eligible),
        "by_renewal_half_and_observation": drift.by_half_and_observation(eligible),
        "composition_2016_vs_2017": drift.composition_effect(frame[pop.isin(["train", "test"])]),
        "test_actual_to_expected_selected": full["test_metrics"]["frequency"][sel_f][
            "actual_to_expected"
        ],
    }

    excluded = frame[pop.str.startswith("excluded")]
    public_variant = {
        k: {kk: vv for kk, vv in v.items() if kk != "_models"} for k, v in variants.items()
    }
    results = {
        "seed": SEED,
        "split": SPLIT.as_months(),
        "primary_feature_set": PRIMARY,
        "feature_families": {k: list(v) for k, v in FEATURE_FAMILIES.items()},
        "features": {"categorical": list(CATEGORICAL), "numeric": list(NUMERIC)},
        "feature_sets": {k: list(features_for(k)) for k in FEATURE_SETS},
        "ablation_removed": list(ABLATION_REMOVED),
        "excluded_features": EXCLUDED,
        "populations": {
            "train": drift.population_summary(tr),
            "selection_fit": drift.population_summary(fpart),
            "selection_validation": drift.population_summary(vpart),
            "test": drift.population_summary(te),
            "test_first_observed": drift.population_summary(te[first_observed(te)]),
            "test_later_observed": drift.population_summary(te[~first_observed(te)]),
            "immature_2018": drift.population_summary(im),
            "excluded_zero_exposure_periods": int((pop == "excluded_zero_exposure").sum()),
            "excluded_other_periods": int((pop == "excluded_other").sum()),
            "excluded_periods": int(len(excluded)),
            "all_silver_periods": int(len(frame)),
        },
        "prior_policies_in_force_zero_iff_first_observed": bool(
            (frame["prior_policies_in_force"].eq(0) == first_observed(frame)).all()
        ),
        "selection": full["selection"],
        "intercepts_from_training": {
            "frequency": round(nulls["freq_null"].value, 6),
            "severity_eur": round(nulls["sev_null"].value, 2),
            "pure_premium_eur": round(nulls["pp_null"].value, 2),
        },
        "test_metrics": _round(full["test_metrics"]),
        "calibration": full["calibration"],
        "segment_calibration": full["segment_calibration"],
        "variants": _round(public_variant),
        "drift": _round(drift_report),
        "immature_2018_monitoring": _round(immature),
    }
    all_models = {
        **models,
        **{f"ablation_{k}": v for k, v in variants["ablation"]["_models"].items()},
    }
    if mlflow_dir is not None:
        results["mlflow"] = log_to_mlflow(mlflow_dir, all_models, results)
    return {
        "results": results,
        "models": models,
        "ablation_models": variants["ablation"]["_models"],
        "frame": frame,
    }


def _round(obj, nd: int = 6):
    if isinstance(obj, float):
        return round(obj, nd)
    if isinstance(obj, dict):
        return {k: _round(v, nd) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_round(v, nd) for v in obj]
    return obj


# ------------------------------------------------------------------ MLflow


def tracking_uri(mlflow_dir: Path) -> str:
    return f"sqlite:///{(Path(mlflow_dir).resolve() / 'mlflow.db').as_posix()}"


def _git_commit() -> str:
    try:
        out = subprocess.run(  # noqa: S603
            ["git", "rev-parse", "--short", "HEAD"],  # noqa: S607
            capture_output=True,
            text=True,
            check=True,
            cwd=Path(__file__).resolve().parent,
        )
        return out.stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def log_to_mlflow(mlflow_dir: Path, models: dict, results: dict) -> dict:
    os.environ.setdefault("GIT_PYTHON_REFRESH", "quiet")  # no git in the Docker image
    import mlflow
    import sklearn
    from mlflow import MlflowClient

    mlflow_dir = Path(mlflow_dir).resolve()
    mlflow_dir.mkdir(parents=True, exist_ok=True)
    uri = tracking_uri(mlflow_dir)
    mlflow.set_tracking_uri(uri)
    mlflow.set_registry_uri(uri)
    exp = mlflow.get_experiment_by_name(EXPERIMENT)
    exp_id = (
        exp.experiment_id
        if exp
        else mlflow.create_experiment(
            EXPERIMENT, artifact_location=(mlflow_dir / "artifacts").as_uri()
        )
    )
    client = MlflowClient(uri, uri)
    reqs = [f"scikit-learn=={sklearn.__version__}"]
    pops = results["populations"]
    feature_config = {
        "families": results["feature_families"],
        "features": results["features"],
        "excluded": results["excluded_features"],
        "feature_sets": results["feature_sets"],
        "primary_feature_set": results["primary_feature_set"],
        "ablation_removed": results["ablation_removed"],
    }
    runs, registered = {}, {}
    with mlflow.start_run(experiment_id=exp_id, run_name="step9-training") as parent:
        mlflow.set_tags(
            {
                "step": "9",
                "git_commit": _git_commit(),
                "python": platform.python_version(),
                "sklearn": sklearn.__version__,
                "mlflow": mlflow.__version__,
                "data": "Mendeley 10.17632/5cxyb5fp4f.2 (verified SHA-256)",
                "note": "local tracking and registry only; not a production model",
            }
        )
        mlflow.log_params(
            {
                "seed": SEED,
                "tweedie_power": TWEEDIE_POWER,
                **{f"split_{k}": v for k, v in results["split"].items()},
                "features": ",".join(FEATURES),
                "train_periods": pops["train"]["periods"],
                "train_exposure_years": pops["train"]["exposure_years"],
                "test_periods": pops["test"]["periods"],
                "test_exposure_years": pops["test"]["exposure_years"],
                "selected_frequency": results["selection"]["frequency"]["selected"],
                "selected_severity": results["selection"]["severity"]["selected"],
                "ablation_features": ",".join(results["feature_sets"]["ablation"]),
                "ablation_selected_frequency": results["variants"]["ablation"]["selection"][
                    "frequency"
                ]["selected"],
                "ablation_selected_severity": results["variants"]["ablation"]["selection"][
                    "severity"
                ]["selected"],
            }
        )
        mlflow.log_dict(feature_config, "feature_config.json")
        mlflow.log_dict(results["test_metrics"], "evaluation/test_metrics.json")
        mlflow.log_dict(results["selection"], "evaluation/selection.json")
        mlflow.log_dict(results["calibration"], "evaluation/calibration_deciles.json")
        mlflow.log_dict(
            {"rows": results["segment_calibration"]}, "evaluation/segment_calibration.json"
        )
        mlflow.log_dict(results["drift"], "evaluation/drift.json")
        mlflow.log_dict(results["variants"]["ablation"], "evaluation/ablation.json")
        mlflow.log_dict(
            {k: v["by_observation"] for k, v in results["variants"].items()},
            "evaluation/by_observation.json",
        )
        for name, model in models.items():
            fs, base = ("ablation", name[9:]) if name.startswith("ablation_") else (PRIMARY, name)
            target, role = MODEL_FAMILY[base]
            with mlflow.start_run(run_name=name, nested=True) as run:
                est = model.named_steps["model"]
                params = {
                    k: v
                    for k, v in est.get_params().items()
                    if isinstance(v, int | float | str | bool)
                }
                mlflow.log_params(
                    {"target": target, "role": role, "feature_set": fs, "seed": SEED, **params}
                )
                metrics = _model_metrics(base, results["variants"][fs])
                if metrics:
                    mlflow.log_metrics(metrics)
                info = mlflow.sklearn.log_model(
                    model,
                    name="model",
                    pip_requirements=reqs,
                    skops_trusted_types=TRUSTED_TYPES,
                )
                runs[name] = {"run_id": run.info.run_id, "model_uri": info.model_uri}
        for (fs, target), reg_name in REGISTERED.items():
            chosen = results["variants"][fs]["selection"][target]["selected"]
            run_name = chosen if fs == PRIMARY else f"ablation_{chosen}"
            mv = mlflow.register_model(runs[run_name]["model_uri"], reg_name)
            client.set_registered_model_alias(reg_name, ALIAS, mv.version)
            client.set_model_version_tag(reg_name, mv.version, "estimator", chosen)
            client.set_model_version_tag(reg_name, mv.version, "seed", str(SEED))
            client.set_model_version_tag(reg_name, mv.version, "feature_set", fs)
            registered[target if fs == PRIMARY else f"{target}_ablation"] = {
                "name": reg_name,
                "version": int(mv.version),
                "alias": ALIAS,
                "estimator": chosen,
                "feature_set": fs,
            }
        parent_id = parent.info.run_id
    artifacts = sorted(a.path for a in client.list_artifacts(parent_id)) + sorted(
        a.path for a in client.list_artifacts(parent_id, "evaluation")
    )
    return {
        "experiment": EXPERIMENT,
        "tracking": "local SQLite store + local artifact directory (no remote server)",
        "parent_run_artifacts": artifacts,
        "child_runs": sorted(runs),
        "registered_models": registered,
        "_run_ids": {k: v["run_id"] for k, v in runs.items()} | {"parent": parent_id},
    }


def _model_metrics(name: str, results: dict) -> dict:
    tm = results["test_metrics"]
    keys = {
        "freq_glm": ("frequency", "freq_glm"),
        "freq_gbm": ("frequency", "freq_gbm"),
        "sev_glm": ("severity", "sev_glm"),
        "sev_gbm": ("severity", "sev_gbm"),
        "tweedie_glm": ("expected_cost", "alternative_tweedie_glm"),
    }[name]
    return {
        f"test_{k}": float(v)
        for k, v in tm[keys[0]][keys[1]].items()
        if isinstance(v, int | float) and v is not None
    }


def dumps(results: dict) -> str:
    return json.dumps({k: v for k, v in results.items() if k != "mlflow"}, indent=2, sort_keys=True)
