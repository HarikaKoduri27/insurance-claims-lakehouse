"""Gold scoring job and policy review queue (step 9).

Scores every eligible period (headline population, exposure > 0) with the selected
frequency and severity models and writes three Gold tables, recomputed in full on each run:

  gold.ml_policy_score           one row per scored period (internal, row-level)
  gold.ml_review_queue           top expected-cost decile per scoring cohort (internal)
  gold.ml_review_queue_summary   queue by segment, suppressed (< 10 contracts + complementary)

Expected annual cost = predicted frequency x predicted severity: a full-year figure known
at the renewal date (it does not use the period's realized exposure, which depends on a
later lapse). Rows carry only the contract id, the renewal month, model outputs and flags:
no dates of birth or licence, no ages, no bands (segment detail is published only in the
suppressed summary).

This is a prioritization list for human review. It is not a claim decision, an
underwriting decision or a pricing recommendation, and nothing is triggered from it.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from claims_lakehouse.ml.evaluate import MIN_CONTRACTS, suppress_small
from claims_lakehouse.ml.features import feature_matrix

ML_TABLES = {
    "t_ml_policy_score": "ml_policy_score",
    "t_ml_review_queue": "ml_review_queue",
    "t_ml_review_queue_summary": "ml_review_queue_summary",
}
COHORTS = {
    "train": "train_in_sample",
    "test": "test_out_of_time",
    "immature_2018": "immature_2018",
}
QUEUE_SEGMENTS = ("risk_type", "area", "distribution_channel", "age_band")
SCORE_COLUMNS = [
    "contract_id",
    "period_start_date",
    "renewal_month_key",
    "scoring_cohort",
    "is_immature",
    "in_training_data",
    "predicted_frequency",
    "predicted_severity_eur",
    "expected_annual_cost_eur",
    "exposure_years",
    "expected_cost_observed_exposure_eur",
    "expected_cost_decile",
    "frequency_model",
    "severity_model",
    "record_origin",
]
QUEUE_COLUMNS = [
    "contract_id",
    "period_start_date",
    "renewal_month_key",
    "scoring_cohort",
    "is_immature",
    "queue_rank",
    "expected_annual_cost_eur",
    "predicted_frequency",
    "predicted_severity_eur",
    "frequency_model",
    "severity_model",
    "queue_purpose",
    "record_origin",
]
QUEUE_PURPOSE = "prioritization for human review; not a claim, underwriting or pricing decision"


def score_frame(
    frame: pd.DataFrame, freq_model, sev_model, versions: dict[str, str]
) -> pd.DataFrame:
    """Scores for every eligible period of a split frame (``train.split_frame`` output)."""
    eligible = frame[frame["population"].isin(list(COHORTS))].reset_index(drop=True)
    X = feature_matrix(eligible)
    rate = np.maximum(freq_model.predict(X), 1e-12)
    sev = np.maximum(sev_model.predict(X), 1e-12)
    out = pd.DataFrame(
        {
            "contract_id": eligible["contract_id"].astype("int64"),
            "period_start_date": pd.to_datetime(eligible["period_start_date"]).dt.date,
            "renewal_month_key": eligible["renewal_month_key"].astype("int64"),
            "scoring_cohort": eligible["population"].map(COHORTS),
            "is_immature": eligible["population"].eq("immature_2018"),
            "in_training_data": eligible["population"].eq("train"),
            "predicted_frequency": rate.round(6),
            "predicted_severity_eur": sev.round(2),
            "expected_annual_cost_eur": (rate * sev).round(2),
            "exposure_years": eligible["exposure_years"].astype("float64"),
            "expected_cost_observed_exposure_eur": (rate * sev * eligible["exposure_years"]).round(
                2
            ),
            "frequency_model": versions["frequency"],
            "severity_model": versions["severity"],
            "record_origin": eligible["record_origin"],
        }
    )
    # deciles by period count within each cohort, highest expected cost = decile 10
    out["expected_cost_decile"] = 0
    for _, idx in out.groupby("scoring_cohort").groups.items():
        g = out.loc[idx].sort_values(
            ["expected_annual_cost_eur", "contract_id", "period_start_date"],
            ascending=[True, False, False],
        )
        ranks = np.arange(len(g))
        out.loc[g.index, "expected_cost_decile"] = (ranks * 10 // max(len(g), 1)) + 1
    return out[SCORE_COLUMNS]


def review_queue(scores: pd.DataFrame) -> pd.DataFrame:
    q = scores[scores["expected_cost_decile"] == 10].copy()
    q = q.sort_values(
        ["scoring_cohort", "expected_annual_cost_eur", "contract_id", "period_start_date"],
        ascending=[True, False, True, True],
    )
    q["queue_rank"] = q.groupby("scoring_cohort").cumcount() + 1
    q["queue_purpose"] = QUEUE_PURPOSE
    return q[QUEUE_COLUMNS].reset_index(drop=True)


def queue_summary(queue: pd.DataFrame, scores: pd.DataFrame, frame: pd.DataFrame) -> pd.DataFrame:
    """Queue by cohort and segment, with primary and complementary suppression.

    Actual cost is shown only for mature cohorts; for 2018 it would be incomplete."""
    frame = frame.assign(period_start_date=pd.to_datetime(frame["period_start_date"]).dt.date)
    keyed = frame.set_index(["contract_id", "period_start_date"])
    rows = []
    for cohort in sorted(queue["scoring_cohort"].unique()):
        cq = queue[queue["scoring_cohort"] == cohort]
        detail = keyed.loc[
            list(zip(cq["contract_id"], cq["period_start_date"], strict=True))
        ].reset_index()
        detail["expected_annual_cost_eur"] = cq["expected_annual_cost_eur"].to_numpy()
        immature = cohort == COHORTS["immature_2018"]
        cohort_total = int((scores["scoring_cohort"] == cohort).sum())
        for seg in QUEUE_SEGMENTS:
            part = []
            for value, g in detail.groupby(detail[seg].astype(str), sort=True):
                part.append(
                    {
                        "scoring_cohort": cohort,
                        "is_immature": immature,
                        "segment_type": seg,
                        "segment_value": value,
                        "contracts": int(g["contract_id"].nunique()),
                        "periods": int(len(g)),
                        "exposure_years": round(float(g["exposure_years"].sum()), 2),
                        "expected_annual_cost_eur": round(
                            float(g["expected_annual_cost_eur"].sum()), 2
                        ),
                        "actual_claims_cost_eur": None
                        if immature
                        else round(float(g["claims_cost"].sum()), 2),
                        "cohort_scored_periods": cohort_total,
                    }
                )
            for r in suppress_small(part):
                r["scoring_cohort"], r["is_immature"] = cohort, immature
                r["cohort_scored_periods"] = cohort_total
                rows.append(r)
    cols = [
        "scoring_cohort",
        "is_immature",
        "segment_type",
        "segment_value",
        "contracts",
        "periods",
        "exposure_years",
        "expected_annual_cost_eur",
        "actual_claims_cost_eur",
        "cohort_scored_periods",
        "suppressed",
    ]
    return pd.DataFrame(rows, columns=cols)


def queue_report(scores: pd.DataFrame, queue: pd.DataFrame, summary: pd.DataFrame) -> dict:
    published = summary[~summary["suppressed"]]
    return {
        "scored_periods": {
            c: int(n) for c, n in scores["scoring_cohort"].value_counts().sort_index().items()
        },
        "queue_periods": {
            c: int(n) for c, n in queue["scoring_cohort"].value_counts().sort_index().items()
        },
        "queue_contracts": {
            c: int(g["contract_id"].nunique())
            for c, g in queue.groupby("scoring_cohort", sort=True)
        },
        "summary_rows": int(len(summary)),
        "summary_suppressed_rows": int(summary["suppressed"].sum()),
        "summary_min_published_contracts": int(published["contracts"].min())
        if len(published)
        else None,
        "min_contracts_rule": MIN_CONTRACTS,
        "queue_columns": list(queue.columns),
    }


SCHEMAS = {
    "t_ml_policy_score": (
        "contract_id BIGINT, period_start_date DATE, renewal_month_key INT, scoring_cohort STRING, "
        "is_immature BOOLEAN, in_training_data BOOLEAN, predicted_frequency DOUBLE, "
        "predicted_severity_eur DOUBLE, expected_annual_cost_eur DOUBLE, exposure_years DOUBLE, "
        "expected_cost_observed_exposure_eur DOUBLE, expected_cost_decile INT, "
        "frequency_model STRING, severity_model STRING, record_origin STRING"
    ),
    "t_ml_review_queue": (
        "contract_id BIGINT, period_start_date DATE, renewal_month_key INT, scoring_cohort STRING, "
        "is_immature BOOLEAN, queue_rank INT, expected_annual_cost_eur DOUBLE, "
        "predicted_frequency DOUBLE, predicted_severity_eur DOUBLE, frequency_model STRING, "
        "severity_model STRING, queue_purpose STRING, record_origin STRING"
    ),
    "t_ml_review_queue_summary": (
        "scoring_cohort STRING, is_immature BOOLEAN, segment_type STRING, segment_value STRING, "
        "contracts INT, periods INT, exposure_years DOUBLE, expected_annual_cost_eur DOUBLE, "
        "actual_claims_cost_eur DOUBLE, cohort_scored_periods INT, suppressed BOOLEAN"
    ),
}


def _records(df: pd.DataFrame, schema: str) -> list[tuple]:
    """Plain Python rows typed by the declared schema (pandas turns nullable ints into floats)."""
    kinds = [part.strip().split()[1].upper() for part in schema.split(",")]

    def py(v, kind):
        if v is None or (isinstance(v, float) and np.isnan(v)):
            return None
        if isinstance(v, np.generic):
            v = v.item()
        if kind in ("INT", "BIGINT"):
            return int(v)
        if kind == "DOUBLE":
            return float(v)
        if kind == "BOOLEAN":
            return bool(v)
        return v

    return [
        tuple(py(v, k) for v, k in zip(row, kinds, strict=True))
        for row in df.itertuples(index=False, name=None)
    ]


def write_tables(spark, settings, scores, queue, summary) -> dict:
    """Overwrite the three Gold ML tables (full recompute; deterministic content)."""
    from claims_lakehouse.bronze.spark_io import Target

    written = {}
    for key, df in (
        ("t_ml_policy_score", scores),
        ("t_ml_review_queue", queue),
        ("t_ml_review_queue_summary", summary),
    ):
        target = Target.named(settings, settings.gold_schema, ML_TABLES[key])
        sdf = spark.createDataFrame(_records(df, SCHEMAS[key]), schema=SCHEMAS[key])
        writer = sdf.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        if target.location is None:
            writer.saveAsTable(target.fqn)
        else:
            writer.save(target.location)
        written[ML_TABLES[key]] = int(len(df))
    return written
