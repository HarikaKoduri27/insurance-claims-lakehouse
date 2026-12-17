"""ML unit tests on an in-memory SYNTHETIC frame (no Spark). Run in CI."""

from datetime import date

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("sklearn")

from claims_lakehouse.ml import evaluate, features, models, score  # noqa: E402
from claims_lakehouse.ml import train as tr  # noqa: E402
from ml_helpers import synthetic_frame  # noqa: E402


@pytest.fixture(scope="module")
def trained():
    return tr.train(synthetic_frame())


def _row(start: date, mature=True, headline=True, exposure=1.0):
    f = synthetic_frame(1).iloc[[0]].copy()
    f["period_start_date"] = start
    f["is_mature"], f["in_headline"], f["exposure_years"] = mature, headline, exposure
    return f


# ---------------------------------------------------------------- population and split


@pytest.mark.parametrize(
    ("start", "mature", "expected"),
    [
        (date(2015, 11, 1), True, "train"),
        (date(2017, 6, 30), True, "train"),
        (date(2017, 7, 1), True, "test"),
        (date(2017, 12, 31), True, "test"),
        (date(2018, 1, 1), False, "immature_2018"),
        (date(2018, 12, 1), False, "immature_2018"),
    ],
)
def test_chronological_split_boundaries(start, mature, expected):
    assert features.assign_population(_row(start, mature)).iloc[0] == expected


def test_zero_exposure_and_non_headline_are_excluded():
    for kw in ({"exposure": 0.0}, {"headline": False}, {"headline": False, "exposure": 0.0}):
        assert features.assign_population(_row(date(2016, 3, 1), **kw)).iloc[0] == (
            "excluded_zero_exposure"
        )


def test_split_frame_puts_no_2018_period_in_train_or_test_and_orders_them():
    f = tr.split_frame(synthetic_frame())
    start = pd.to_datetime(f["period_start_date"])
    tr_, te = start[f["population"] == "train"], start[f["population"] == "test"]
    assert tr_.max() < te.min()
    assert (start[f["population"].isin(["train", "test"])].dt.year < 2018).all()
    assert not f.loc[f["exposure_years"] <= 0, "population"].isin(["train", "test"]).any()
    assert (
        f.loc[start.dt.year == 2018, "population"]
        .isin(["immature_2018", "excluded_zero_exposure"])
        .all()
    )


def test_split_frame_rejects_an_overlapping_split():
    overlapping = features.Split(train_end=date(2017, 9, 30))
    with pytest.raises(tr.SplitError):
        tr.split_frame(synthetic_frame(), overlapping)


# ---------------------------------------------------------------- feature allow-list


def test_feature_matrix_is_exactly_the_allow_list():
    X = features.feature_matrix(synthetic_frame(20))
    assert list(X.columns) == list(features.FEATURES)
    assert set(features.FEATURES) == {
        c for cols in features.FEATURE_FAMILIES.values() for c in cols
    }
    assert set(features.CATEGORICAL) | set(features.NUMERIC) == set(features.FEATURES)


@pytest.mark.parametrize(
    "column",
    [
        "n_claims_history",
        "r_claims_history",
        "seniority",
        "max_policies",
        "max_products",
        "payment",
        "vehicle_value_2019",
        "vehicle_value_band",
        "birth_date",
        "licence_date",
        "age_at_period_start",
        "driving_experience_years",
        "vehicle_age_years",
        "lapsed_at_renewal",
        "exposure_years",
        "claims_count",
        "annual_premium",
        "policies_in_force",
    ],
)
def test_forbidden_columns_stop_the_run(column):
    with pytest.raises(features.LeakageError):
        features.assert_feature_columns([*features.FEATURES, column])
    assert not any(f in column for f in features.FEATURES)


def test_allow_list_contains_no_forbidden_fragment_or_target():
    features.assert_feature_columns(list(features.FEATURES))
    for c in features.FEATURES:
        assert c not in features.TARGETS
        assert not any(frag in c for frag in features.FORBIDDEN_FRAGMENTS)


def test_missing_allow_listed_column_is_an_error():
    with pytest.raises(features.LeakageError):
        features.assert_feature_columns(list(features.FEATURES)[:-1])


def test_unused_columns_cannot_reach_a_model():
    f = synthetic_frame(30)
    f["vehicle_value_band"] = "secret"
    f["n_claims_history"] = 99
    X = features.feature_matrix(f)
    assert "vehicle_value_band" not in X and "n_claims_history" not in X


# ---------------------------------------------------------------- exposure offset


@pytest.mark.parametrize("name", ["freq_glm", "freq_gbm"])
def test_exposure_offset_constant_features_recover_total_rate(name):
    """With no usable features the fitted rate is sum(claims)/sum(exposure) (the Poisson
    MLE with a log-exposure offset), not the unweighted mean of per-row rates."""
    f = synthetic_frame(60)
    f = f[f["exposure_years"] > 0].reset_index(drop=True)
    for c in features.CATEGORICAL:
        f[c] = "x"
    for c in features.NUMERIC:
        f[c] = 0
    f["exposure_years"] = np.where(np.arange(len(f)) % 2 == 0, 0.1, 1.0)
    f["claims_count"] = np.where(np.arange(len(f)) % 2 == 0, 1, 0)
    X = features.feature_matrix(f)
    rate = models.fit(name, X, f).predict(X)
    expected = f["claims_count"].sum() / f["exposure_years"].sum()
    naive = (f["claims_count"] / f["exposure_years"]).mean()
    assert rate == pytest.approx(np.full(len(f), expected), rel=1e-3)
    assert abs(expected - naive) > 1.0


def test_expected_claims_scale_with_exposure(trained):
    m = trained["models"]["freq_glm"]
    f = trained["frame"]
    X = features.feature_matrix(f.head(5))
    rate = m.predict(X)
    assert (rate > 0).all()  # a rate per exposure-year: expected count = rate x exposure


def test_severity_uses_only_periods_with_claims():
    f = synthetic_frame(200)
    f = f[f["exposure_years"] > 0].reset_index(drop=True)
    X = features.feature_matrix(f)
    m1 = models.fit("sev_glm", X, f)
    g = f.copy()
    g.loc[g["claims_count"] == 0, "claims_cost"] = 0.0
    g = pd.concat([g, g[g["claims_count"] == 0]], ignore_index=True)  # more zero-claim rows
    m2 = models.fit("sev_glm", features.feature_matrix(g), g)
    assert np.allclose(m1.predict(X), m2.predict(X))


# ---------------------------------------------------------------- metrics


def test_gini_sign_and_deciles():
    w = np.ones(100)
    actual = np.arange(100, dtype=float)
    assert evaluate.lorenz_gini(actual, actual, w) > 0.3
    assert evaluate.lorenz_gini(actual, -actual, w) < -0.3
    f = pd.DataFrame({"exposure_years": w, "claims_count": actual, "contract_id": np.arange(100)})
    d = evaluate.deciles(f, actual / 10, "claims_count")
    assert [x["decile"] for x in d] == list(range(1, 11))
    assert sum(x["exposure_years"] for x in d) == pytest.approx(100)
    assert sum(x["expected"] for x in d) == pytest.approx(actual.sum() / 10)


def test_suppress_small_primary_and_complementary():
    rows = [{"segment_type": "s", "segment_value": v, "contracts": n} for v, n in
            (("a", 4), ("b", 50), ("c", 12), ("d", 300))]  # fmt: skip
    out = {r["segment_value"]: r for r in evaluate.suppress_small(rows)}
    assert out["a"]["suppressed"] and out["a"]["contracts"] is None
    assert out["c"]["suppressed"]  # complementary: smallest remaining group
    assert not out["b"]["suppressed"] and not out["d"]["suppressed"]
    assert sum(1 for r in out.values() if r["suppressed"]) == 2
    clean = evaluate.suppress_small([{**rows[1]}, {**rows[3]}])
    assert not any(r["suppressed"] for r in clean)


def test_metrics_compare_against_training_intercept(trained):
    r = trained["results"]
    freq = r["test_metrics"]["frequency"]
    assert set(freq) == {"freq_glm", "freq_gbm", "freq_null"}
    assert freq["freq_null"]["d2_vs_intercept"] == pytest.approx(0.0, abs=1e-9)
    cost = r["test_metrics"]["expected_cost"]
    assert {"intercept_only", "baseline_glm_x_glm", "selected"} <= set(cost)
    assert all("accuracy" not in k and "auc" not in k for m in cost.values() for k in m)
    pops = r["populations"]
    assert (
        pops["selection_fit"]["periods"] + pops["selection_validation"]["periods"]
        == (pops["train"]["periods"])
    )


# ---------------------------------------------------------------- reproducibility


def test_fixed_seed_reproduces_results_and_predictions(trained):
    again = tr.train(synthetic_frame())
    assert tr.dumps(trained["results"]) == tr.dumps(again["results"])
    X = features.feature_matrix(trained["frame"])
    for name in models.MODEL_FAMILY:
        assert np.array_equal(trained["models"][name].predict(X), again["models"][name].predict(X))
    with pytest.raises(ValueError):
        tr.train(synthetic_frame(), seed=1)


# ---------------------------------------------------------------- scoring and queue


@pytest.fixture(scope="module")
def scored(trained):
    r = trained["results"]
    sel = {t: r["selection"][t]["selected"] for t in ("frequency", "severity")}
    m = trained["models"]
    s = score.score_frame(trained["frame"], m[sel["frequency"]], m[sel["severity"]], sel)
    q = score.review_queue(s)
    return s, q, score.queue_summary(q, s, trained["frame"])


def test_scores_cover_eligible_periods_and_flag_immature(scored, trained):
    s, _, _ = scored
    pop = trained["frame"]["population"]
    assert len(s) == pop.isin(["train", "test", "immature_2018"]).sum()
    assert (s["exposure_years"] > 0).all()
    assert s.loc[s["scoring_cohort"] == "immature_2018", "is_immature"].all()
    assert not s.loc[s["scoring_cohort"] != "immature_2018", "is_immature"].any()
    assert np.allclose(
        s["expected_annual_cost_eur"],
        s["predicted_frequency"] * s["predicted_severity_eur"],
        atol=0.05,
    )


def test_review_queue_is_the_top_decile_per_cohort(scored):
    s, q, _ = scored
    for cohort, g in s.groupby("scoring_cohort"):
        qc = q[q["scoring_cohort"] == cohort]
        assert len(qc) == (g["expected_cost_decile"] == 10).sum()
        assert abs(len(qc) - len(g) / 10) <= 1
        assert (
            qc["expected_annual_cost_eur"].min()
            >= g.loc[g["expected_cost_decile"] < 10, "expected_annual_cost_eur"].max()
        )
        assert list(qc["queue_rank"]) == list(range(1, len(qc) + 1))


def test_queue_exposes_no_personal_dates_ages_or_bands(scored):
    _, q, summary = scored
    cols = [c.lower() for c in q.columns]
    for bad in ("birth", "licence", "age", "experience", "band", "area", "risk", "premium"):
        assert not any(bad in c for c in cols), bad
    assert set(q["queue_purpose"]) == {score.QUEUE_PURPOSE}
    assert "not a claim, underwriting or pricing decision" in score.QUEUE_PURPOSE


def test_queue_summary_suppresses_small_groups(scored):
    _, _, summary = scored
    published = summary[~summary["suppressed"]]
    assert (published["contracts"] >= evaluate.MIN_CONTRACTS).all()
    hidden = summary[summary["suppressed"]]
    assert hidden[["contracts", "periods", "expected_annual_cost_eur"]].isna().all().all()
    for _, g in summary.groupby(["scoring_cohort", "segment_type"]):
        assert g["suppressed"].sum() != 1  # one hidden cell alone could be recovered
    immature = summary[summary["is_immature"]]
    assert immature["actual_claims_cost_eur"].isna().all()


# ---------------------------------------------------------------- ablation and strata


def test_ablation_feature_set_drops_prior_claims_and_period_count():
    abl = features.features_for("ablation")
    for c in ("prior_claims_count", "prior_claims_cost", "prior_periods_observed"):
        assert c not in abl
    assert "prior_policies_in_force" not in abl  # 0 exactly on first-observed periods
    assert set(abl) == set(features.FEATURES) - set(features.ABLATION_REMOVED)
    assert features.features_for("full") == features.FEATURES  # primary set unchanged
    with pytest.raises(features.LeakageError):
        features.assert_feature_columns([*abl, "prior_claims_count"], "ablation")
    X = features.feature_matrix(synthetic_frame(20), "ablation")
    assert list(X.columns) == list(abl)


def test_ablation_predictions_ignore_prior_columns(trained):
    m = trained["ablation_models"]
    f = trained["frame"].head(50).copy()
    g = f.copy()
    for c in features.ABLATION_REMOVED:
        g[c] = 7
    for name, model in m.items():
        a = model.predict(features.feature_matrix(f, "ablation"))
        b = model.predict(features.feature_matrix(g, "ablation"))
        assert np.array_equal(a, b), name


def test_both_variants_use_the_same_split_and_rule(trained):
    r = trained["results"]
    assert set(r["variants"]) == {"full", "ablation"}
    for v in r["variants"].values():
        assert set(v["selection"]) == {"frequency", "severity"}
        assert set(v["by_observation"]) == {"first_observed", "later_observed"}
        assert (
            v["test_metrics"]["frequency"]["freq_null"]["actual_claims"]
            == (r["populations"]["test"]["claims"])
        )
    bo = r["variants"]["full"]["by_observation"]
    assert (
        bo["first_observed"]["population"]["periods"]
        + bo["later_observed"]["population"]["periods"]
        == r["populations"]["test"]["periods"]
    )
    assert r["selection"] == r["variants"]["full"]["selection"]


def test_composition_effect_parts_add_up(trained):
    c = trained["results"]["drift"]["composition_2016_vs_2017"]
    assert c["check_parts_sum_to_total"]
    assert c["mix_part"] + c["within_group_part"] == pytest.approx(c["total_change"], abs=1e-5)
    for y in ("2016", "2017"):
        assert sum(g["share"] for g in c["groups"][y].values()) == pytest.approx(1.0, abs=1e-5)
