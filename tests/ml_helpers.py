"""Helpers for ML tests (SYNTHETIC data only).

``synthetic_frame`` builds an in-memory model frame with the same columns as
sql/ml/01_model_frame.sql. Values come from a seeded generator and are clearly fake
(contract ids 9601+, record_origin = 'synthetic_fixture'). They never touch a table.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd

from bronze_helpers import FIXTURES, SAMPLE, settings_for
from claims_lakehouse.bronze import ingest
from claims_lakehouse.land import replay
from claims_lakehouse.silver import run as silver

ML_FIXTURE = FIXTURES / "policy_periods_ml_synthetic.csv"
ML_FIXTURE_FUTURE_CHANGED = FIXTURES / "policy_periods_ml_future_changed_synthetic.csv"
CHANGE_FROM = date(2017, 7, 1)

AGE_BANDS = ["18-24", "25-34", "35-49", "50-64", "65+"]
EXP_BANDS = ["0-2", "3-9", "10+"]


def _month(i: int) -> date:
    y, m = divmod(10 + i, 12)
    return date(2015 + y, m + 1, 1)


def synthetic_frame(contracts: int = 400, seed: int = 7) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    rows = []
    for k in range(contracts):
        cid = 9601 + k
        start = k % 38  # renewal months Nov 2015 .. Dec 2018
        risk = str(rng.choice(["2", "3", "4"]))
        area = str(rng.integers(0, 2))
        age = AGE_BANDS[int(rng.integers(0, 5))]
        prior_n, prior_c, seq = 0, 0.0, 0
        for m in range(start, 38, 12):
            ps = _month(m)
            mature = ps < date(2018, 1, 1)
            lapsed = rng.random() < 0.05
            exposure = (
                0.0 if lapsed else (1.0 if mature else round(float(rng.uniform(0.1, 0.9)), 6))
            )
            rate = 0.3 + 0.4 * (risk == "4") + 0.3 * (age == "18-24")
            n = int(rng.poisson(rate * exposure))
            cost = float(np.round(rng.gamma(2.0, 400.0, n).sum(), 2))
            rows.append(
                {
                    "contract_id": cid,
                    "period_start_date": ps,
                    "renewal_month_key": ps.year * 100 + ps.month,
                    "is_mature": mature,
                    "in_headline": not lapsed,
                    "exposure_years": exposure,
                    "claims_count": n,
                    "claims_cost": cost,
                    "age_band": age,
                    "experience_band": EXP_BANDS[int(rng.integers(0, 3))],
                    "risk_type": risk,
                    "area": area,
                    "distribution_channel": str(rng.integers(0, 2)),
                    "vehicle_age_band": str(rng.choice(["0-4", "5-9", "10+"])),
                    "power_band": str(rng.choice(["<75", "75-99", "100+"])),
                    "fuel_type": str(rng.choice(["P", "D"])),
                    "prior_periods_observed": seq,
                    "prior_claims_count": prior_n,
                    "prior_claims_cost": prior_c,
                    "prior_policies_in_force": int(rng.integers(1, 3)) if seq else 0,
                    "record_origin": "synthetic_fixture",
                }
            )
            prior_n, prior_c, seq = prior_n + n, prior_c + cost, seq + 1
    return pd.DataFrame(rows)


def build_ml_silver(spark, tmp_path: Path, source: Path = ML_FIXTURE):
    settings = settings_for(tmp_path)
    replay.run(settings, record_origin="synthetic_fixture", source_path=source, sample_path=SAMPLE)
    ingest.run(settings, spark=spark)
    silver.run(settings, spark=spark)
    return settings
