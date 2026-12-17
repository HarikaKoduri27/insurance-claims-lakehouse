"""Model definitions (step 9). Hyperparameters are fixed in advance, not tuned on test.

Exposure: frequency models are fitted on the rate ``claims_count / exposure_years`` with
``sample_weight = exposure_years``. For the log-link Poisson loss this has the same
minimiser as a count model with a ``log(exposure_years)`` offset:
    w * (mu - (y / w) * log(mu)) = (w * mu) - y * log(w * mu) + const.
Predicted counts are ``rate * exposure``. Severity models are fitted on periods with at
least one claim, target ``claims_cost / claims_count``, weight ``claims_count``: zero-claim
periods carry no severity information and are handled by the frequency model.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.linear_model import GammaRegressor, PoissonRegressor, TweedieRegressor
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import FunctionTransformer, OneHotEncoder, OrdinalEncoder, StandardScaler

from claims_lakehouse.ml.features import NUMERIC, PRIMARY, columns_for

SEED = 20170701
TWEEDIE_POWER = 1.5


def glm_numeric(X):
    """Bounded transforms for GLMs: counts capped, the euro amount on a log scale."""
    X = np.asarray(X, dtype="float64")
    out = np.empty_like(X)
    out[:, 0] = np.clip(X[:, 0], 0, 5)  # prior_claims_count
    out[:, 1] = np.log1p(np.clip(X[:, 1], 0, None))  # prior_claims_cost (euros)
    out[:, 2] = np.clip(X[:, 2], 0, 3)  # prior_periods_observed
    out[:, 3] = np.clip(X[:, 3], 0, 5)  # prior_policies_in_force
    return out


def _glm_pre(feature_set: str) -> ColumnTransformer:
    cat, num = columns_for(feature_set)
    parts = [("cat", OneHotEncoder(handle_unknown="ignore", sparse_output=False), list(cat))]
    if num:
        if tuple(num) != NUMERIC:
            raise ValueError("the GLM numeric transform expects all four lagged columns")
        steps = [("t", FunctionTransformer(glm_numeric)), ("s", StandardScaler())]
        parts.append(("num", Pipeline(steps), list(num)))
    return ColumnTransformer(parts)


def _gbm_pre(feature_set: str) -> ColumnTransformer:
    cat, num = columns_for(feature_set)
    enc = OrdinalEncoder(
        handle_unknown="use_encoded_value", unknown_value=-1, encoded_missing_value=-1
    )
    parts = [("cat", enc, list(cat))]
    if num:
        parts.append(("num", "passthrough", list(num)))
    return ColumnTransformer(parts)


def _gbm(loss: str, min_leaf: int, max_iter: int, n_cat: int) -> HistGradientBoostingRegressor:
    return HistGradientBoostingRegressor(
        loss=loss,
        learning_rate=0.05,
        max_iter=max_iter,
        max_leaf_nodes=15,
        min_samples_leaf=min_leaf,
        l2_regularization=1.0,
        categorical_features=list(range(n_cat)),
        early_stopping=False,
        random_state=SEED,
    )


def make(name: str, feature_set: str = PRIMARY) -> Pipeline:
    n_cat = len(columns_for(feature_set)[0])
    if name == "freq_glm":
        est = PoissonRegressor(alpha=1e-4, solver="newton-cholesky", max_iter=1000)
        return Pipeline([("pre", _glm_pre(feature_set)), ("model", est)])
    if name == "freq_gbm":
        return Pipeline(
            [("pre", _gbm_pre(feature_set)), ("model", _gbm("poisson", 500, 300, n_cat))]
        )
    if name == "sev_glm":
        est = GammaRegressor(alpha=1e-4, solver="newton-cholesky", max_iter=1000)
        return Pipeline([("pre", _glm_pre(feature_set)), ("model", est)])
    if name == "sev_gbm":
        return Pipeline([("pre", _gbm_pre(feature_set)), ("model", _gbm("gamma", 200, 200, n_cat))])
    if name == "tweedie_glm":
        est = TweedieRegressor(
            power=TWEEDIE_POWER, link="log", alpha=1e-4, solver="newton-cholesky", max_iter=1000
        )
        return Pipeline([("pre", _glm_pre(feature_set)), ("model", est)])
    raise ValueError(name)


MODEL_FAMILY = {
    "freq_glm": ("frequency", "baseline"),
    "freq_gbm": ("frequency", "challenger"),
    "sev_glm": ("severity", "baseline"),
    "sev_gbm": ("severity", "challenger"),
    "tweedie_glm": ("pure_premium", "alternative"),
}


def fit(name: str, X: pd.DataFrame, frame: pd.DataFrame, feature_set: str = PRIMARY) -> Pipeline:
    """Fit one model on the rows of ``frame`` (aligned with ``X``)."""
    model = make(name, feature_set)
    target = MODEL_FAMILY[name][0]
    if target == "frequency":
        w = frame["exposure_years"].to_numpy()
        model.fit(X, frame["claims_count"].to_numpy() / w, model__sample_weight=w)
    elif target == "severity":
        m = (frame["claims_count"] > 0).to_numpy()
        n = frame["claims_count"].to_numpy()[m]
        model.fit(X[m], frame["claims_cost"].to_numpy()[m] / n, model__sample_weight=n)
    else:
        w = frame["exposure_years"].to_numpy()
        model.fit(X, frame["claims_cost"].to_numpy() / w, model__sample_weight=w)
    return model


class Intercept:
    """Intercept-only reference: the training portfolio's rate, severity or pure premium."""

    def __init__(self, value: float):
        self.value = float(value)

    def predict(self, X) -> np.ndarray:
        return np.full(len(X), self.value)


def intercepts(frame: pd.DataFrame) -> dict[str, Intercept]:
    exp, n, cost = (
        frame["exposure_years"].sum(),
        frame["claims_count"].sum(),
        frame["claims_cost"].sum(),
    )
    return {
        "freq_null": Intercept(n / exp),
        "sev_null": Intercept(cost / n),
        "pp_null": Intercept(cost / exp),
    }
