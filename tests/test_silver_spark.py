"""Silver on Spark + Delta, SYNTHETIC fixtures only (tests/fixtures/synthetic/).

Covers schema, parsing, NA handling, exposure, maturity, lagged features, CDC MERGE
(updates, stale versions, duplicates, reruns, late and out-of-order batches), SCD
Type 2, claim-type deduplication, reconciliation and leakage prevention.
"""

import random
import shutil
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest

from bronze_helpers import settings_for
from claims_lakehouse.silver import features, run, sql_runner
from silver_helpers import (
    append_bronze_version,
    bronze,
    exposure,
    land,
    pipeline,
    rows_by_key,
    run_silver,
    table,
)

pytestmark = pytest.mark.spark

D = date.fromisoformat


@pytest.fixture(scope="module")
def built(spark, tmp_path_factory):
    tmp = tmp_path_factory.mktemp("silver_built")
    report = pipeline(spark, tmp)
    return tmp, report, rows_by_key(spark, tmp)


# ------------------------------------------------------------------ schema / privacy


def test_policy_period_schema_has_no_restricted_or_bronze_only_columns(spark, built):
    tmp, _, _ = built
    cols = set(table(spark, tmp, "t_policy_period").columns)
    assert {"contract_id", "period_start_date", "annual_premium", "exposure_years"} <= cols
    assert not cols & set(features.RESTRICTED_COLUMNS)
    lowered = {c.lower() for c in cols}
    for col in features.BRONZE_ONLY_SOURCE_COLUMNS:
        assert col.lower() not in lowered
    assert "premium" not in lowered  # renamed to annual_premium
    dtypes = dict(table(spark, tmp, "t_policy_period").dtypes)
    assert dtypes["annual_premium"] == "decimal(12,2)" and dtypes["period_start_date"] == "date"
    assert dtypes["claims_cost"] == "decimal(14,2)" and dtypes["length_m"] == "decimal(5,3)"


def test_exact_dates_only_in_restricted_table(spark, built):
    tmp, _, _ = built
    dates = {r["contract_id"]: r for r in table(spark, tmp, "t_policyholder_dates").collect()}
    assert set(dates) == {9301, 9302, 9303, 9304, 9305, 9306, 9307}
    assert dates[9301]["birth_date"] == D("1990-06-15")
    assert dates[9301]["licence_date"] == D("2010-06-15")


# ------------------------------------------------------------------ parsing


def test_dates_codes_and_amounts_are_typed(built):
    _, _, rows = built
    r = rows[(9301, D("2015-12-01"))]
    assert r["period_end_date"] == D("2016-12-01") and r["contract_start_date"] == D("2015-12-01")
    assert r["annual_premium"] == Decimal("300.00") and r["claims_cost"] == Decimal("850.40")
    assert r["distribution_channel"] == "agent" and r["risk_type"] == "passenger_car"
    assert r["area"] == "urban" and r["has_second_driver"] is False and r["fuel_type"] == "petrol"
    assert r["parse_error_columns"] == []


def test_na_and_empty_become_null_and_structural_gap_flagged(built):
    _, _, rows = built
    moto = rows[(9307, D("2016-07-01"))]
    assert moto["fuel_type"] is None and moto["length_m"] is None  # literal NA
    assert (
        moto["power_hp"] is None
        and moto["power_missing"] is True
        and moto["power_band"] == "missing"
    )
    assert rows[(9301, D("2015-12-01"))]["contract_lapse_date"] is None  # empty string


def test_unparseable_values_are_kept_as_null_and_named(built):
    _, _, rows = built
    moto = rows[(9307, D("2016-07-01"))]
    assert moto["distribution_channel"] is None and moto["weight_kg"] is None
    assert moto["parse_error_columns"] == ["distribution_channel", "weight_kg"]


def test_unparseable_key_goes_to_parse_error_table(spark, built):
    tmp, _, _ = built
    errors = table(spark, tmp, "t_parse_errors").collect()
    assert [(e["raw_id"], e["error_reason"]) for e in errors] == [("X9308", "UNPARSEABLE_ID")]


# ------------------------------------------------------------------ exposure / maturity


def test_exposure_and_lapse_flags(built):
    _, _, rows = built
    full = rows[(9301, D("2015-12-01"))]
    assert full["exposure_years"] == exposure(D("2015-12-01"), D("2016-12-01"))  # 366 days
    in_period = rows[(9302, D("2016-03-01"))]
    assert in_period["lapse_in_period"] and in_period["observed_end_date"] == D("2016-09-01")
    assert in_period["exposure_years"] == exposure(D("2016-03-01"), D("2016-09-01"))
    at_renewal = rows[(9303, D("2017-05-01"))]
    assert at_renewal["lapsed_at_renewal"] and at_renewal["exposure_years"] == 0
    before_lapse = rows[(9303, D("2016-05-01"))]  # lapse == period end: full exposure
    assert not before_lapse["lapse_in_period"] and before_lapse["exposure_years"] == exposure(
        D("2016-05-01"), D("2017-05-01")
    )


def test_cut_off_and_maturity(built):
    _, _, rows = built
    crossing = rows[(9304, D("2018-06-01"))]
    assert crossing["is_mature"] is False and crossing["observed_end_date"] == D("2018-12-31")
    assert crossing["exposure_years"] == exposure(D("2018-06-01"), D("2018-12-31"))
    assert all(r["is_mature"] == (r["renewal_year"] < 2018) for r in rows.values())


def test_lapse_before_period_has_zero_exposure_and_keeps_its_values(built):
    """DD-022: the contract lapsed before the period began, so it was never at risk in it.
    The row stays in Silver with its premium and claim cost; only exposure is 0."""
    _, _, rows = built
    r = rows[(9305, D("2017-02-01"))]  # present in Silver
    assert r["lapse_before_period"] is True and not r["lapsed_at_renewal"]
    assert not r["lapse_in_period"]
    assert r["observed_end_date"] == D("2017-02-01")
    assert r["exposure_years"] == 0
    assert r["annual_premium"] == Decimal("412.37")  # as delivered in the fixture
    assert r["claims_cost"] == Decimal("75.50") and r["claims_count"] == 1
    assert r["is_mature"] is True  # maturity is unaffected


def test_zero_exposure_only_for_the_two_not_at_risk_cases(built):
    _, _, rows = built
    zero = {k for k, r in rows.items() if r["exposure_years"] == 0}
    assert zero == {(9303, D("2017-05-01")), (9305, D("2017-02-01"))}
    for r in rows.values():
        assert (r["exposure_years"] == 0) == (r["lapsed_at_renewal"] or r["lapse_before_period"])


def test_bands(built):
    _, _, rows = built
    r = rows[(9301, D("2015-12-01"))]
    assert (r["age_at_period_start"], r["age_band"]) == (25, "25-34")
    assert (r["driving_experience_years"], r["experience_band"]) == (5, "3-5")
    assert (r["vehicle_age_years"], r["vehicle_age_band"]) == (5, "3-5")
    assert r["power_band"] == "75-99" and r["vehicle_value_band"] == "10-20k"


# ------------------------------------------------------------------ lagged features


def test_prior_features_use_earlier_periods_only(built):
    _, _, rows = built
    p = [rows[(9301, D(d))] for d in ("2015-12-01", "2016-12-01", "2017-12-01")]
    assert [r["period_seq"] for r in p] == [1, 2, 3]
    assert [r["prior_periods_observed"] for r in p] == [0, 1, 2]
    assert [r["prior_claims_count"] for r in p] == [0, 2, 2]
    assert [r["prior_claims_cost"] for r in p] == [
        Decimal("0.00"),
        Decimal("850.40"),
        Decimal("850.40"),
    ]
    assert [r["prior_policies_in_force"] for r in p] == [None, 1, 1]


PP_COMBINED_SCHEMA = ", ".join(
    [
        "contract_id bigint", "period_start_date date", "period_end_date date",
        "contract_start_date date", "distribution_channel string", "policies_in_force int",
        "lapse_count int", "contract_lapse_date date", "annual_premium decimal(12,2)",
        "claims_cost decimal(14,2)", "claims_count int", "risk_type string", "area string",
        "has_second_driver boolean", "registration_year int", "power_hp int",
        "power_missing boolean", "cylinder_cc int", "vehicle_value_2019 decimal(12,2)",
        "doors int", "fuel_type string", "length_m decimal(5,3)", "weight_kg int",
        "parse_error_columns array<string>", "record_origin string", "batch_id string",
        "source_file string", "source_sha256 string", "landing_file string",
        "landing_line_number int", "landed_at timestamp", "bronze_ingested_at timestamp",
    ]
)  # fmt: skip
PRIOR = (
    "prior_periods_observed",
    "prior_claims_count",
    "prior_claims_cost",
    "prior_policies_in_force",
)


def _period(cid: int, start: date, rng: random.Random) -> tuple:
    end = start.replace(year=start.year + 1)
    ts = datetime(2026, 1, 1, tzinfo=UTC)
    return (
        cid, start, end, D("2015-01-01"), "agent", rng.randint(1, 4), 0, None,
        Decimal("300.00"), Decimal(rng.randint(0, 900)), rng.randint(0, 3), "van", "urban",
        False, 2010, 90, False, 1400, None, 5, "diesel", None, 1000, [], "synthetic_fixture",
        "b", "f", "s", "l", 1, ts, ts,
    )  # fmt: skip


def _derive(spark, rows) -> dict:
    spark.createDataFrame(rows, PP_COMBINED_SCHEMA).createOrReplaceTempView("pp_combined")
    params = {"t_policyholder_dates": "leak_test_dates", "data_cutoff": "2018-12-31"}
    sql_runner.run_file(
        spark, sql_runner.sql_dir() / "silver" / "04_derive_policy_period.sql", params
    )
    return {
        (r["contract_id"], r["period_start_date"]): r.asDict()
        for r in spark.table("pp_derived").collect()
    }


def test_future_periods_cannot_change_earlier_lagged_features(spark):
    """Runs the production derive SQL on random contracts, then changes and adds FUTURE
    periods. No prior_* feature of any earlier period may move."""
    rng = random.Random(20261216)
    spark.createDataFrame(
        [], "contract_id bigint, birth_date date, licence_date date"
    ).createOrReplaceTempView("leak_test_dates")
    base, cut = [], {}
    for cid in range(1, 41):
        n = rng.randint(2, 6)
        starts = [D("2015-11-01") + timedelta(days=rng.randint(0, 60))]
        for _ in range(n - 1):
            starts.append(starts[-1].replace(year=starts[-1].year + 1))
        base += [_period(cid, s, rng) for s in starts]
        cut[cid] = starts[rng.randint(1, n - 1)]  # periods from here on are "the future"
    before = _derive(spark, base)

    changed = []
    for r in base:
        cid, start = r[0], r[1]
        if start >= cut[cid]:  # change claims, cost and policies of every future period
            r = (
                *r[:5],
                rng.randint(5, 9),
                *r[6:9],
                Decimal(rng.randint(1000, 5000)),
                rng.randint(4, 9),
                *r[11:],
            )
        changed.append(r)
    for cid in cut:  # and append one more future period to every contract
        last = max(r[1] for r in base if r[0] == cid)
        changed.append(_period(cid, last.replace(year=last.year + 1), rng))
    after = _derive(spark, changed)

    checked = 0
    for (cid, start), row in before.items():
        if start <= cut[cid]:  # the cut period's prior_* depends only on earlier periods
            assert {k: row[k] for k in PRIOR} == {k: after[(cid, start)][k] for k in PRIOR}, (
                cid,
                start,
            )
            checked += 1
        else:
            pass  # periods after the cut may legitimately change
    assert checked >= 80


# ------------------------------------------------------------------ reconciliation


def test_reconciliation_explains_every_row(built):
    _, report, _ = built
    s = report["summary"]
    assert s["bronze_rows_processed"] == 13 and s["bronze_rows_valid_key"] == 12
    assert s["superseded_versions"] == 1  # the exact duplicate of 9302
    assert s["parse_error_rows"] == 1  # X9308
    assert s["silver_rows"] == 11 and s["rows_with_parse_errors_retained"] == 1
    assert (
        s["bronze_rows_processed"]
        == s["silver_rows"] + s["superseded_versions"] + s["parse_error_rows"]
    )
    assert s["bronze_fuel_na"] == s["silver_fuel_null"] == 1
    assert s["lapse_before_period_rows"] == 1 and s["exposure_years_lapse_before_period"] == 0
    assert s["premium_lapse_before_period"] == Decimal("412.37")
    assert s["claims_cost_lapse_before_period"] == Decimal("75.50")
    assert s["zero_exposure_rows"] == s["lapsed_at_renewal_rows"] + s["lapse_before_period_rows"]
    assert s["premium_total"] == Decimal("3432.37") and s["claims_cost_total"] == Decimal("1045.90")
    assert s["balanced"]


def test_metric_sensitivity_populations_are_filters_not_deletions(built):
    _, report, _ = built
    sens = {(r["scope"], r["population"]): r for r in report["metric_sensitivity"]}
    full = sens[("all", "all_periods")]
    head = sens[("all", "headline_excl_both")]
    lbp = sens[("all", "only_lapse_before_period")]
    lar = sens[("all", "only_lapsed_at_renewal")]
    assert (full["periods"], head["periods"], lbp["periods"], lar["periods"]) == (11, 9, 1, 1)
    assert sens[("all", "excl_lapse_before_period")]["periods"] == 10
    assert sens[("all", "excl_lapsed_at_renewal")]["periods"] == 10
    # every excluded euro is still visible in the "only_*" rows
    assert (
        full["annual_premium"]
        == head["annual_premium"] + lbp["annual_premium"] + lar["annual_premium"]
    )
    assert full["claims_cost"] == head["claims_cost"] + lbp["claims_cost"] + lar["claims_cost"]
    assert head["annual_premium"] == Decimal("2720.00") and head["claims_cost"] == Decimal("970.40")
    assert head["claims_ratio"] == Decimal("0.3568")
    assert lbp["exposure_years"] == 0 and lar["exposure_years"] == 0
    assert head["exposure_years"] == full["exposure_years"]  # excluded rows carry no exposure
    assert sens[("mature", "all_periods")]["periods"] == 10  # 9304 crosses the cut-off


# ------------------------------------------------------------------ SCD Type 2


def test_scd2_versions_current_flag_and_no_overlap(spark, built):
    tmp, _, _ = built
    dim = sorted(
        table(spark, tmp, "t_dim_contract").collect(),
        key=lambda r: (r["contract_id"], r["effective_from"]),
    )
    by_contract: dict[int, list] = {}
    for r in dim:
        by_contract.setdefault(r["contract_id"], []).append(r)
    for versions in by_contract.values():
        assert sum(v["is_current"] for v in versions) == 1
        assert versions[-1]["is_current"] and versions[-1]["effective_to"] == D("9999-12-31")
        for a, b in zip(versions, versions[1:], strict=False):
            assert a["effective_to"] <= b["effective_from"]  # never overlapping
    v = by_contract[9301]  # premium same in p1, p2; changes in p3
    assert [
        (x["effective_from"], x["effective_to"], x["periods_in_version"], x["change_reason"])
        for x in v
    ] == [
        (D("2015-12-01"), D("2017-12-01"), 2, "first_period"),
        (D("2017-12-01"), D("9999-12-31"), 1, "attribute_change"),
    ]
    assert [x["annual_premium"] for x in v] == [Decimal("300.00"), Decimal("320.00")]
    keys = [x["contract_version_key"] for x in dim]
    assert len(keys) == len(set(keys))


def test_scd2_reports_continuity_gap_without_filling_it(spark, built):
    tmp, report, rows = built
    gap = rows[(9306, D("2017-03-10"))]
    assert gap["gap_days_from_prior"] == 59
    v = sorted(
        (r for r in table(spark, tmp, "t_dim_contract").collect() if r["contract_id"] == 9306),
        key=lambda r: r["effective_from"],
    )
    assert v[0]["effective_to"] == D("2017-01-10")  # ends at its last period, gap left open
    assert v[1]["effective_from"] == D("2017-03-10") and v[1]["change_reason"] == "continuity_gap"
    assert v[1]["gap_days_before"] == 59
    assert (
        report["summary"]["continuity_gaps"] == 1 and report["summary"]["dim_continuity_gaps"] == 1
    )


# ------------------------------------------------------------------ claim-type sample


def test_claim_type_sample_deduplicated_and_separate(spark, built):
    tmp, report, _ = built
    s = report["summary"]
    assert (s["sample_bronze_rows"], s["sample_silver_rows"], s["sample_duplicates_removed"]) == (
        3,
        2,
        1,
    )
    assert s["sample_source_rows_represented"] == 3
    sample = table(spark, tmp, "t_claim_type_sample").collect()
    assert all(r["is_sample"] for r in sample) and sorted(
        r["source_row_count"] for r in sample
    ) == [1, 2]
    pp_cols = {c.lower() for c in table(spark, tmp, "t_policy_period").columns}
    assert not {"claim_type", "claims_cost_by_type"} & pp_cols  # never joined into the fact


# ------------------------------------------------------------------ CDC / idempotency


def test_rerun_and_lost_batch_log_change_nothing(spark, tmp_path):
    first = pipeline(spark, tmp_path)
    before = rows_by_key(spark, tmp_path)
    dim_before = {
        r["contract_version_key"]: r.asDict()
        for r in table(spark, tmp_path, "t_dim_contract").collect()
    }
    second = run_silver(spark, tmp_path)
    assert second["run"]["batches_processed_this_run"] == []
    shutil.rmtree(run.targets(settings_for(tmp_path))["t_batch_log"].location)  # forget progress
    third = run_silver(spark, tmp_path)
    assert third["run"]["batches_processed_this_run"]  # everything offered again...
    assert (
        rows_by_key(spark, tmp_path) == before
    )  # ...and nothing rewritten (same silver_updated_at)
    dim_after = {
        r["contract_version_key"]: r.asDict()
        for r in table(spark, tmp_path, "t_dim_contract").collect()
    }
    assert dim_after == dim_before
    assert third["summary"] == first["summary"]


def test_update_replaces_in_place_and_stale_version_is_ignored(spark, tmp_path):
    pipeline(spark, tmp_path)
    before = rows_by_key(spark, tmp_path)
    later = datetime.now(UTC) + timedelta(days=1)
    append_bronze_version(spark, tmp_path, "9301", "01/12/2016",
                          {"Premium": "350.00", "N_claims_year": "1", "Cost_claims_year": "99.00"},
                          "pp-201612-correction1", later)  # fmt: skip
    report = run_silver(spark, tmp_path)
    after = rows_by_key(spark, tmp_path)
    assert len(after) == len(before)  # updated, not duplicated
    p2 = after[(9301, D("2016-12-01"))]
    assert p2["annual_premium"] == Decimal("350.00") and p2["batch_id"] == "pp-201612-correction1"
    assert after[(9301, D("2017-12-01"))]["prior_claims_count"] == 3  # later period re-derived
    assert after[(9301, D("2015-12-01"))] == before[(9301, D("2015-12-01"))]  # earlier untouched
    versions = [
        r for r in table(spark, tmp_path, "t_dim_contract").collect() if r["contract_id"] == 9301
    ]
    assert len(versions) == 3 and sum(v["is_current"] for v in versions) == 1
    assert report["summary"]["superseded_versions"] == 2 and report["summary"]["balanced"]

    # An OLDER version delivered afterwards must not overwrite the newer one.
    append_bronze_version(spark, tmp_path, "9301", "01/12/2016", {"Premium": "999.00"},
                          "pp-201612-stale", datetime(2000, 1, 1, tzinfo=UTC))  # fmt: skip
    stale = run_silver(spark, tmp_path)
    assert rows_by_key(spark, tmp_path)[(9301, D("2016-12-01"))]["annual_premium"] == Decimal(
        "350.00"
    )
    assert stale["summary"]["balanced"]


def test_late_and_out_of_order_batches(spark, tmp_path):
    land(tmp_path, only="2016-12")
    bronze(spark, tmp_path)
    run_silver(spark, tmp_path)
    land(tmp_path, only="2017-12")  # a FUTURE period of 9301 arrives
    bronze(spark, tmp_path)
    p2_before = rows_by_key(spark, tmp_path)[(9301, D("2016-12-01"))]
    run_silver(spark, tmp_path)
    rows = rows_by_key(spark, tmp_path)
    assert rows[(9301, D("2016-12-01"))] == p2_before  # untouched by the future period
    assert rows[(9301, D("2017-12-01"))]["prior_claims_count"] == 0

    land(tmp_path, only="2015-12")  # the EARLIEST period arrives last
    bronze(spark, tmp_path)
    run_silver(spark, tmp_path)
    rows = rows_by_key(spark, tmp_path)
    p = [rows[(9301, D(d))] for d in ("2015-12-01", "2016-12-01", "2017-12-01")]
    assert [r["period_seq"] for r in p] == [1, 2, 3]
    assert [r["prior_claims_count"] for r in p] == [0, 2, 2]
    versions = sorted(
        (r for r in table(spark, tmp_path, "t_dim_contract").collect() if r["contract_id"] == 9301),
        key=lambda r: r["effective_from"],
    )
    assert [v["effective_from"] for v in versions] == [D("2015-12-01"), D("2017-12-01")]

    land(tmp_path)  # everything else
    bronze(spark, tmp_path)
    final = run_silver(spark, tmp_path)
    assert final["summary"]["balanced"] and final["summary"]["silver_rows"] == 11
