"""Evaluation for count and cost targets (step 9). No accuracy or AUC: the targets are
counts and euro amounts, so the metrics are deviances, errors, calibration and ranking.

Definitions
- Mean Poisson deviance: exposure-weighted, on the claim rate (= count deviance / exposure).
- Mean Gamma deviance: claim-count-weighted, on severity, periods with claims only.
- Mean Tweedie deviance (power 1.5): exposure-weighted, on pure premium (cost / exposure).
- D² = 1 - deviance(model) / deviance(intercept-only model fitted on training data).
- MAE / RMSE: per period, actual claim cost vs expected cost (predicted pure premium x the
  period's realized exposure), euros.
- Ordered-Lorenz Gini: sort periods by prediction (ascending); plot cumulative exposure
  share against cumulative actual share; Gini = 1 - 2 x area under that curve. 0 = no
  ranking power. "Normalized" divides by the Gini of sorting by the actual values. It
  measures ranking only, not calibration, and is unstable when a few large claims
  dominate the actual total.
- Calibration by decile: periods sorted by prediction and cut into 10 groups of equal
  exposure; actual / expected (A/E) per group.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.metrics import mean_gamma_deviance, mean_poisson_deviance, mean_tweedie_deviance

from claims_lakehouse.ml.models import TWEEDIE_POWER

MIN_CONTRACTS = 10
EPS = 1e-12


def lorenz_gini(actual, pred, weight) -> float:
    actual, pred, weight = (np.asarray(a, dtype="float64") for a in (actual, pred, weight))
    order = np.lexsort((np.arange(len(pred)), pred))
    w = np.concatenate([[0.0], np.cumsum(weight[order])]) / weight.sum()
    a = np.concatenate([[0.0], np.cumsum(actual[order])]) / max(actual.sum(), EPS)
    area = np.trapezoid(a, w)
    return float(1.0 - 2.0 * area)


def normalized_gini(actual, pred, weight) -> tuple[float, float]:
    """Gini of the model and Gini of the perfect (actual-sorted) ordering."""
    weight = np.asarray(weight, dtype="float64")
    rate = np.asarray(actual, dtype="float64") / np.maximum(weight, EPS)
    return lorenz_gini(actual, pred, weight), lorenz_gini(actual, rate, weight)


def frequency_metrics(frame, rate_pred, null_rate) -> dict:
    w = frame["exposure_years"].to_numpy()
    y = frame["claims_count"].to_numpy() / w
    dev = mean_poisson_deviance(y, np.maximum(rate_pred, EPS), sample_weight=w)
    dev0 = mean_poisson_deviance(y, np.full(len(y), null_rate), sample_weight=w)
    g, g_oracle = normalized_gini(frame["claims_count"], rate_pred, w)
    expected = float((rate_pred * w).sum())
    return {
        "mean_poisson_deviance": float(dev),
        "d2_vs_intercept": float(1 - dev / dev0),
        "gini": g,
        "gini_normalized": g / g_oracle if g_oracle else None,
        "actual_claims": int(frame["claims_count"].sum()),
        "expected_claims": expected,
        "actual_to_expected": float(frame["claims_count"].sum() / expected),
    }


def severity_metrics(frame, sev_pred, null_sev) -> dict:
    m = (frame["claims_count"] > 0).to_numpy()
    n = frame["claims_count"].to_numpy()[m]
    y = frame["claims_cost"].to_numpy()[m] / n
    p = np.maximum(np.asarray(sev_pred)[m], EPS)
    dev = mean_gamma_deviance(y, p, sample_weight=n)
    dev0 = mean_gamma_deviance(y, np.full(len(y), null_sev), sample_weight=n)
    return {
        "periods_with_claims": int(m.sum()),
        "mean_gamma_deviance": float(dev),
        "d2_vs_intercept": float(1 - dev / dev0),
        "actual_mean_severity": float(
            frame["claims_cost"].sum() / max(frame["claims_count"].sum(), 1)
        ),
        "expected_severity_claim_weighted": float((p * n).sum() / n.sum()),
    }


def cost_metrics(frame, pp_pred, null_pp) -> dict:
    w = frame["exposure_years"].to_numpy()
    cost = frame["claims_cost"].to_numpy()
    expected = np.asarray(pp_pred) * w
    pp = cost / w
    dev = mean_tweedie_deviance(pp, np.maximum(pp_pred, EPS), sample_weight=w, power=TWEEDIE_POWER)
    dev0 = mean_tweedie_deviance(
        pp, np.full(len(pp), null_pp), sample_weight=w, power=TWEEDIE_POWER
    )
    g, g_oracle = normalized_gini(cost, pp_pred, w)
    return {
        "mean_tweedie_deviance_p1_5": float(dev),
        "d2_vs_intercept": float(1 - dev / dev0),
        "mae_eur": float(np.abs(cost - expected).mean()),
        "rmse_eur": float(np.sqrt(((cost - expected) ** 2).mean())),
        "gini": g,
        "gini_normalized": g / g_oracle if g_oracle else None,
        "actual_cost_eur": float(cost.sum()),
        "expected_cost_eur": float(expected.sum()),
        "actual_to_expected": float(cost.sum() / max(expected.sum(), EPS)),
    }


def deciles(frame, pred, value: str) -> list[dict]:
    """Equal-exposure deciles of ``pred`` with actual vs expected ``value`` (count or cost)."""
    w = frame["exposure_years"].to_numpy()
    order = np.lexsort((np.arange(len(pred)), pred))
    cum = np.cumsum(w[order]) / w.sum()
    dec = np.empty(len(pred), dtype=int)
    dec[order] = np.minimum((cum * 10 - 1e-9).astype(int), 9) + 1
    actual = frame[value].to_numpy()
    expected = np.asarray(pred) * w
    df = pd.DataFrame(
        {"d": dec, "w": w, "a": actual, "e": expected, "c": frame["contract_id"].to_numpy()}
    )
    out = []
    for d, g in df.groupby("d", sort=True):
        out.append(
            {
                "decile": int(d),
                "contracts": int(g["c"].nunique()),
                "periods": int(len(g)),
                "exposure_years": round(float(g["w"].sum()), 2),
                "actual": round(float(g["a"].sum()), 2),
                "expected": round(float(g["e"].sum()), 2),
                "actual_to_expected": round(float(g["a"].sum() / max(g["e"].sum(), EPS)), 4),
            }
        )
    return out


def suppress_small(rows: list[dict], key: str = "contracts") -> list[dict]:
    """Primary (< 10 contracts) + complementary suppression within one segment partition."""
    primary = [i for i, r in enumerate(rows) if r[key] < MIN_CONTRACTS]
    if not primary:
        return [{**r, "suppressed": False} for r in rows]
    order = sorted(
        range(len(rows)), key=lambda i: (rows[i][key], str(rows[i].get("segment_value")))
    )
    hidden: set[int] = set(primary)
    for i in order:
        if (
            len(hidden) >= max(2, len(primary))
            and sum(rows[j][key] for j in hidden) >= MIN_CONTRACTS
        ):
            break
        hidden.add(i)
    out = []
    for i, r in enumerate(rows):
        if i in hidden:
            out.append(
                {k: (v if k in ("segment_type", "segment_value") else None) for k, v in r.items()}
                | {"suppressed": True}
            )
        else:
            out.append({**r, "suppressed": False})
    return out


def segment_calibration(frame, rate_pred, pp_pred, segment: str) -> list[dict]:
    w = frame["exposure_years"].to_numpy()
    df = pd.DataFrame(
        {
            "s": frame[segment].astype(str).to_numpy(),
            "c": frame["contract_id"].to_numpy(),
            "w": w,
            "n": frame["claims_count"].to_numpy(),
            "en": np.asarray(rate_pred) * w,
            "cost": frame["claims_cost"].to_numpy(),
            "ecost": np.asarray(pp_pred) * w,
        }
    )
    rows = []
    for s, g in df.groupby("s", sort=True):
        rows.append(
            {
                "segment_type": segment,
                "segment_value": s,
                "contracts": int(g["c"].nunique()),
                "exposure_years": round(float(g["w"].sum()), 2),
                "actual_claims": int(g["n"].sum()),
                "expected_claims": round(float(g["en"].sum()), 2),
                "frequency_a_to_e": round(float(g["n"].sum() / max(g["en"].sum(), EPS)), 4),
                "actual_cost_eur": round(float(g["cost"].sum()), 2),
                "expected_cost_eur": round(float(g["ecost"].sum()), 2),
                "cost_a_to_e": round(float(g["cost"].sum() / max(g["ecost"].sum(), EPS)), 4),
            }
        )
    return suppress_small(rows)
