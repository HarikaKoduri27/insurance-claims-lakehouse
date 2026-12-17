"""Step 9 feature contract: allow-list by approved family, exclusions, population and split.

Everything a model sees is listed here. ``assert_feature_columns`` is called on the
exact matrix passed to every fit and every prediction, so a column outside the
allow-list, or one that looks like a snapshot, look-ahead, outcome, target or exact
date, stops the run.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

import pandas as pd

# Approved feature families (step 9) -> columns. Availability: all are known at the start
# of the period (the renewal date). Bands come from Silver; no whole-year ages or dates.
FEATURE_FAMILIES: dict[str, tuple[str, ...]] = {
    "lagged_prior_claims": ("prior_claims_count", "prior_claims_cost", "prior_periods_observed"),
    "driver_age_band": ("age_band",),
    "driving_experience_band": ("experience_band",),
    "risk_type": ("risk_type",),
    "area": ("area",),
    "channel": ("distribution_channel",),
    "vehicle_bands": ("vehicle_age_band", "power_band", "fuel_type"),
    "policies_in_force_prior_period": ("prior_policies_in_force",),
}
CATEGORICAL: tuple[str, ...] = (
    "age_band",
    "experience_band",
    "risk_type",
    "area",
    "distribution_channel",
    "vehicle_age_band",
    "power_band",
    "fuel_type",
)
NUMERIC: tuple[str, ...] = (
    "prior_claims_count",
    "prior_claims_cost",
    "prior_periods_observed",
    "prior_policies_in_force",
)
FEATURES: tuple[str, ...] = CATEGORICAL + NUMERIC

# Feature sets. "full" is the approved primary set. "ablation" removes the whole lagged
# prior-claims family and the prior-period count, and also prior_policies_in_force: that
# column is 0 exactly on a contract's first observed period (it is the previous period's
# count, and every observed period has at least one policy in force), so keeping it would
# put the first-observed / later indicator back into the ablation.
ABLATION_REMOVED: tuple[str, ...] = (
    "prior_claims_count",
    "prior_claims_cost",
    "prior_periods_observed",
    "prior_policies_in_force",
)
FEATURE_SETS: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    "full": (CATEGORICAL, NUMERIC),
    "ablation": (CATEGORICAL, tuple(c for c in NUMERIC if c not in ABLATION_REMOVED)),
}
PRIMARY = "full"


def columns_for(feature_set: str = PRIMARY) -> tuple[tuple[str, ...], tuple[str, ...]]:
    if feature_set not in FEATURE_SETS:
        raise ValueError(f"unknown feature set: {feature_set}")
    return FEATURE_SETS[feature_set]


def features_for(feature_set: str = PRIMARY) -> tuple[str, ...]:
    cat, num = columns_for(feature_set)
    return cat + num


# Never features (step 9 exclusions and earlier decisions DD-007, DD-008).
EXCLUDED: dict[str, str] = {
    "N_claims_history / R_Claims_history": "snapshot incl. future periods; Bronze only",
    "Seniority, Max_policies, Max_products, Payment": "end-of-data snapshots; never leave Bronze",
    "vehicle_value_2019 / vehicle_value_band": "look-ahead: vehicle valued on 31/12/2019",
    "birth_date, licence_date": "exact personal dates; restricted schema only",
    "age_at_period_start, driving_experience_years, vehicle_age_years": "whole years; bands used",
    "policies_in_force (current period)": "concurrent with outcome; prior value used",
    "lapsed_at_renewal, lapse_in_period, lapse_before_period": "outcomes of the period",
    "exposure_years": "depends on in-period lapse: offset only",
    "contract_lapse_date": "outcome (lapse date)",
    "claims_count, claims_cost": "targets of the same period",
    "annual_premium": "not in an approved feature family (insurer's own pricing)",
    "has_second_driver, is_new_business, period_seq": "not in an approved feature family",
    "contract_id, period dates": "identifiers / keys; used only to split and join",
}
# Second line of defence: no feature name may contain any of these fragments.
FORBIDDEN_FRAGMENTS: tuple[str, ...] = (
    "history",
    "seniority",
    "max_",
    "payment",
    "2019",
    "value",
    "lapse",
    "birth",
    "licence",
    "date",
    "premium",
    "_id",
    "age_at",
    "_years",
    "exposure",
)
TARGETS = ("claims_count", "claims_cost")


class LeakageError(RuntimeError):
    """A column outside the approved allow-list reached a model."""


def assert_feature_columns(columns, feature_set: str = PRIMARY) -> None:
    cols = list(columns)
    allowed = list(features_for(feature_set))
    if cols != allowed:
        extra = sorted(set(cols) - set(allowed))
        missing = sorted(set(allowed) - set(cols))
        raise LeakageError(
            f"feature matrix differs from the allow-list: extra={extra} missing={missing}"
        )
    bad = [c for c in cols if c in TARGETS or any(f in c.lower() for f in FORBIDDEN_FRAGMENTS)]
    if bad:
        raise LeakageError(f"forbidden feature columns: {bad}")


def feature_matrix(frame: pd.DataFrame, feature_set: str = PRIMARY) -> pd.DataFrame:
    """The exact matrix given to models: allow-listed columns only, typed."""
    cat, num = columns_for(feature_set)
    X = frame.loc[:, list(cat + num)].copy()
    for c in cat:
        X[c] = X[c].astype("string").fillna("unknown").astype("category")
    for c in num:
        X[c] = pd.to_numeric(X[c]).fillna(0).astype("float64")
    assert_feature_columns(X.columns, feature_set)
    return X


def first_observed(frame: pd.DataFrame) -> pd.Series:
    """True on a contract's first period in the data (no earlier period observed)."""
    return frame["prior_periods_observed"].astype(int).eq(0)


# ------------------------------------------------------------------ population and split


@dataclass(frozen=True)
class Split:
    train_start: date = date(2015, 11, 1)
    train_end: date = date(2017, 6, 30)
    test_start: date = date(2017, 7, 1)
    test_end: date = date(2017, 12, 31)
    # model selection only: fit on train_start..fit_end, compare on validation_start..train_end
    validation_start: date = date(2017, 1, 1)

    def as_months(self) -> dict[str, str]:
        return {
            "train": f"{self.train_start:%Y-%m} to {self.train_end:%Y-%m}",
            "selection_fit": f"{self.train_start:%Y-%m} to 2016-12",
            "selection_validation": f"{self.validation_start:%Y-%m} to {self.train_end:%Y-%m}",
            "test": f"{self.test_start:%Y-%m} to {self.test_end:%Y-%m}",
            "immature_scoring": "2018-01 to 2018-12",
        }


SPLIT = Split()


def assign_population(frame: pd.DataFrame, split: Split = SPLIT) -> pd.Series:
    """train / test / immature_2018 / excluded_zero_exposure / excluded_other per period.

    Eligible for training and evaluation: mature, headline (not lapsed at renewal, not
    lapsed before the period) and exposure > 0. 2018 periods are never trained on or
    evaluated; eligible ones are scored separately as immature.
    """
    start = pd.to_datetime(frame["period_start_date"]).dt.date
    eligible = frame["in_headline"].astype(bool) & (frame["exposure_years"] > 0)
    mature = frame["is_mature"].astype(bool)
    pop = pd.Series("excluded_other", index=frame.index, dtype="object")
    pop[~eligible] = "excluded_zero_exposure"
    in_train = (start >= split.train_start) & (start <= split.train_end)
    in_test = (start >= split.test_start) & (start <= split.test_end)
    pop[eligible & mature & in_train] = "train"
    pop[eligible & mature & in_test] = "test"
    pop[eligible & ~mature] = "immature_2018"
    return pop
