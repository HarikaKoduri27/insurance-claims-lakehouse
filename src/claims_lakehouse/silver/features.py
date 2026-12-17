"""ML feature contract for silver.policy_period (DD-007, DD-008, ml_plan.md).

Silver itself trains nothing. This allow-list is what a later step may select as
features; tests prove it contains no leakage, snapshot or look-ahead column.
"""

from __future__ import annotations

# Columns a model may use as features (all known at the start of the period).
ML_FEATURE_COLUMNS: tuple[str, ...] = (
    "distribution_channel",
    "risk_type",
    "area",
    "has_second_driver",
    "age_at_period_start",
    "driving_experience_years",
    "vehicle_age_years",
    "power_hp",
    "power_missing",
    "cylinder_cc",
    "doors",
    "fuel_type",
    "length_m",
    "weight_kg",
    "is_new_business",
    "period_seq",
    "prior_periods_observed",
    "prior_claims_count",
    "prior_claims_cost",
    "prior_policies_in_force",
)

TARGET_COLUMNS: tuple[str, ...] = ("claims_count", "claims_cost")
OFFSET_COLUMN = "exposure_years"

# Never features, with the reason. Source columns that are Bronze-only never reach
# Silver at all; the Silver columns below exist for reporting but not for models.
EXCLUDED_FROM_FEATURES: dict[str, str] = {
    "N_claims_history": "leakage: whole-life snapshot incl. future periods (Bronze only)",
    "R_Claims_history": "leakage: built from N_claims_history (Bronze only)",
    "Seniority": "end-of-data snapshot (Bronze only)",
    "Max_policies": "end-of-data snapshot (Bronze only)",
    "Max_products": "end-of-data snapshot (Bronze only)",
    "Payment": "last payment method, end-of-data snapshot (Bronze only)",
    "vehicle_value_2019": "look-ahead: valued on 31/12/2019",
    "vehicle_value_band": "look-ahead: derived from the 2019 value",
    "policies_in_force": "concurrent with the outcome period; only the prior value is used",
    "lapse_count": "outcome period",
    "contract_lapse_date": "outcome",
    "lapsed_at_renewal": "outcome",
    "lapse_in_period": "outcome",
    "lapse_before_period": "outcome",
    "observed_end_date": "outcome (exposure)",
    "annual_premium": "insurer's own pricing; ablation only, after review",
    "claims_count": "target",
    "claims_cost": "target",
}

# Source columns that must never appear in any Silver table.
BRONZE_ONLY_SOURCE_COLUMNS: tuple[str, ...] = (
    "N_claims_history",
    "R_Claims_history",
    "Seniority",
    "Max_policies",
    "Max_products",
    "Payment",
)

# Exact personal dates: only in the restricted schema.
RESTRICTED_COLUMNS: tuple[str, ...] = ("birth_date", "licence_date")
