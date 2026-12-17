"""Population and feature drift between training, test and immature 2018 periods.

Descriptive only: the report shows what changed, never why. PSI (population stability
index) per feature = sum over categories of (p_test - p_train) * ln(p_test / p_train),
on period shares; a common reading is < 0.1 small, 0.1-0.25 moderate, > 0.25 large.
Categories with fewer than 10 contracts in either population are not shown (their
shares still enter the PSI).
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from claims_lakehouse.ml.evaluate import MIN_CONTRACTS
from claims_lakehouse.ml.features import CATEGORICAL

NUMERIC_BINS = {
    "prior_claims_count": ([-0.5, 0.5, 1.5, 2.5, np.inf], ["0", "1", "2", "3+"]),
    "prior_claims_cost": ([-0.5, 0.5, 500, 2000, np.inf], ["0", "1-500", "501-2000", "2000+"]),
    "prior_periods_observed": ([-0.5, 0.5, 1.5, np.inf], ["0", "1", "2+"]),
    "prior_policies_in_force": ([-0.5, 0.5, 1.5, 2.5, np.inf], ["0", "1", "2", "3+"]),
}


def binned(frame: pd.DataFrame, feature: str) -> pd.Series:
    if feature in NUMERIC_BINS:
        edges, labels = NUMERIC_BINS[feature]
        return pd.cut(frame[feature].astype("float64"), edges, labels=labels).astype(str)
    return frame[feature].astype(str)


def population_summary(frame: pd.DataFrame) -> dict:
    exp = float(frame["exposure_years"].sum())
    n = int(frame["claims_count"].sum())
    cost = float(frame["claims_cost"].sum())
    return {
        "periods": int(len(frame)),
        "contracts": int(frame["contract_id"].nunique()),
        "exposure_years": round(exp, 2),
        "claims": n,
        "claims_cost_eur": round(cost, 2),
        "claim_frequency": round(n / exp, 6) if exp else None,
        "claim_severity_eur": round(cost / n, 2) if n else None,
        "pure_premium_eur": round(cost / exp, 2) if exp else None,
        "first_observed_period_share": round(
            float((frame["prior_periods_observed"] == 0).mean()), 4
        )
        if len(frame)
        else None,
    }


def psi(a: pd.Series, b: pd.Series) -> float:
    cats = sorted(set(a) | set(b))
    pa = a.value_counts(normalize=True).reindex(cats, fill_value=0).to_numpy()
    pb = b.value_counts(normalize=True).reindex(cats, fill_value=0).to_numpy()
    pa, pb = np.clip(pa, 1e-6, None), np.clip(pb, 1e-6, None)
    return float(((pb - pa) * np.log(pb / pa)).sum())


def feature_drift(train: pd.DataFrame, test: pd.DataFrame) -> list[dict]:
    out = []
    for f in list(CATEGORICAL) + list(NUMERIC_BINS):
        a, b = binned(train, f), binned(test, f)
        shares = []
        for cat in sorted(set(a) | set(b)):
            ca = train.loc[a == cat, "contract_id"].nunique()
            cb = test.loc[b == cat, "contract_id"].nunique()
            small = ca < MIN_CONTRACTS or cb < MIN_CONTRACTS
            shares.append(
                {
                    "category": cat,
                    "train_share": None if small else round(float((a == cat).mean()), 4),
                    "test_share": None if small else round(float((b == cat).mean()), 4),
                    "suppressed": small,
                }
            )
        out.append({"feature": f, "psi": round(psi(a, b), 4), "categories": shares})
    return out


def segment_frequency(frames: dict[str, pd.DataFrame], segment: str) -> list[dict]:
    rows = []
    values = sorted(set().union(*(set(f[segment].astype(str)) for f in frames.values())))
    for v in values:
        row = {"segment_type": segment, "segment_value": v}
        small = False
        for name, f in frames.items():
            g = f[f[segment].astype(str) == v]
            small |= g["contract_id"].nunique() < MIN_CONTRACTS
            exp = g["exposure_years"].sum()
            row[f"{name}_exposure_years"] = round(float(exp), 2)
            row[f"{name}_frequency"] = (
                round(float(g["claims_count"].sum() / exp), 6) if exp else None
            )
        if small:
            row = {
                k: (v2 if k in ("segment_type", "segment_value") else None) for k, v2 in row.items()
            }
        rows.append({**row, "suppressed": small})
    return rows


def by_renewal_half(frame: pd.DataFrame) -> list[dict]:
    """Observed frequency by renewal half-year for every eligible population."""
    start = pd.to_datetime(frame["period_start_date"])
    half = start.dt.year.astype(str) + "-H" + np.where(start.dt.month <= 6, "1", "2")
    rows = []
    for h, g in frame.groupby(half, sort=True):
        s = population_summary(g)
        rows.append(
            {
                "renewal_half": h,
                "population": ",".join(sorted(g["population"].unique())),
                "periods": s["periods"],
                "exposure_years": s["exposure_years"],
                "claim_frequency": s["claim_frequency"],
                "claim_severity_eur": s["claim_severity_eur"],
            }
        )
    return rows


def observation_index(frame: pd.DataFrame) -> pd.Series:
    """1st / 2nd / 3rd+ observed period of the contract in the data (from the strict lag)."""
    n = frame["prior_periods_observed"].astype(int).clip(upper=2)
    return n.map({0: "1st", 1: "2nd", 2: "3rd+"})


def by_half_and_observation(frame: pd.DataFrame) -> list[dict]:
    """Exposure, claims and frequency by renewal half-year and observed-period index."""
    start = pd.to_datetime(frame["period_start_date"])
    half = start.dt.year.astype(str) + "-H" + np.where(start.dt.month <= 6, "1", "2")
    idx = observation_index(frame)
    rows = []
    for (h, o), g in frame.groupby([half, idx], sort=True):
        exp = float(g["exposure_years"].sum())
        rows.append(
            {
                "renewal_half": h,
                "observed_period": o,
                "periods": int(len(g)),
                "contracts": int(g["contract_id"].nunique()),
                "exposure_years": round(exp, 2),
                "claims": int(g["claims_count"].sum()),
                "claim_frequency": round(float(g["claims_count"].sum()) / exp, 6) if exp else None,
                "suppressed": bool(g["contract_id"].nunique() < MIN_CONTRACTS),
            }
        )
    return [
        r
        if not r["suppressed"]
        else {
            **{k: None for k in r},
            **{k: r[k] for k in ("renewal_half", "observed_period", "suppressed")},
        }
        for r in rows
    ]


def composition_effect(frame: pd.DataFrame) -> dict:
    """Shift-share split of the change in exposure-weighted frequency between renewal years
    2016 and 2017 (mature eligible periods): a mix part (exposure shares of 1st / 2nd /
    3rd+ observed periods change, rates held at 2016) and a within-group part (rates change,
    shares held at 2017). The two parts add up to the total change exactly. Arithmetic
    only: it says how much of the change sits in the mix, not why either moved."""
    year = pd.to_datetime(frame["period_start_date"]).dt.year
    idx = observation_index(frame)
    groups = {}
    for y in (2016, 2017):
        f = frame[year == y]
        exp = f["exposure_years"].sum()
        groups[y] = {
            o: {
                "share": float(g["exposure_years"].sum() / exp),
                "frequency": float(g["claims_count"].sum() / g["exposure_years"].sum()),
                "exposure_years": round(float(g["exposure_years"].sum()), 2),
                "claims": int(g["claims_count"].sum()),
            }
            for o, g in f.groupby(idx[year == y], sort=True)
        }
        groups[y]["_total"] = float(f["claims_count"].sum() / exp)
    cats = sorted({k for y in groups for k in groups[y] if not k.startswith("_")})

    def get(y, o, key):
        return groups[y].get(o, {}).get(key, 0.0)

    mix = sum(
        (get(2017, o, "share") - get(2016, o, "share")) * get(2016, o, "frequency") for o in cats
    )
    within = sum(
        get(2017, o, "share") * (get(2017, o, "frequency") - get(2016, o, "frequency"))
        for o in cats
    )
    total = groups[2017]["_total"] - groups[2016]["_total"]
    return {
        "frequency_2016": round(groups[2016]["_total"], 6),
        "frequency_2017": round(groups[2017]["_total"], 6),
        "total_change": round(total, 6),
        "mix_part": round(mix, 6),
        "within_group_part": round(within, 6),
        "mix_share_of_change": round(mix / total, 4) if total else None,
        "check_parts_sum_to_total": bool(abs(mix + within - total) < 1e-9),
        "groups": {
            str(y): {
                o: {
                    k: (round(v, 6) if isinstance(v, float) else v) for k, v in groups[y][o].items()
                }
                for o in cats
                if o in groups[y]
            }
            for y in (2016, 2017)
        },
    }
