"""Gold on Spark + Delta, SYNTHETIC fixtures only (tests/fixtures/synthetic/).

The Gold fixture's groups are sized to hit each suppression rule (see its README row):
9 vans (below 10), 11 motorbikes (complementary), exactly 10 April periods (published).
"""

from decimal import Decimal

import pytest

from claims_lakehouse.gold import run as gold_run
from claims_lakehouse.gold.disclosure import DisclosureError
from gold_helpers import build_silver, rows, run_gold, table

pytestmark = pytest.mark.spark

BANNED = (
    "birth",
    "licence",
    "age_at_period_start",
    "driving_experience_years",
    "vehicle_age_years",
)


@pytest.fixture(scope="module")
def built(spark, tmp_path_factory):
    tmp = tmp_path_factory.mktemp("gold_built")
    build_silver(spark, tmp)
    return tmp, run_gold(spark, tmp)


def by(items, *keys):
    return {tuple(r[k] for k in keys) if len(keys) > 1 else r[keys[0]]: r for r in items}


# ------------------------------------------------------------------ star schema


def test_fact_reconciles_to_silver_and_scd2_join_does_not_multiply(built):
    _, report = built
    s = report["summary"]
    assert s["fact_rows"] == s["silver_rows"] == s["fact_keys"] == 80
    assert report["fact_guard"]["missing_contract_version"] == 0
    for key in ("contract_version", "vehicle_band", "driver_band", "renewal_month"):
        assert s[f"fact_orphan_{key}"] == 0
    assert s["fact_annual_premium"] == s["silver_annual_premium"]
    assert s["fact_exposure_years"] == s["silver_exposure_years"]
    assert s["balanced"]


def test_dimensions(built, spark):
    tmp, report = built
    s = report["summary"]
    assert (s["dim_area_rows"], s["dim_channel_rows"], s["dim_risk_type_rows"]) == (3, 3, 5)
    months = by(rows(spark, tmp, "t_dim_renewal_month"), "renewal_month_key")
    expected = [y * 100 + m for y in (2016, 2017, 2018) for m in range(1, 13)]
    assert sorted(months) == [k for k in expected if 201603 <= k <= 201802]  # every month in range
    assert months[201603]["maturity"] == "mature" and months[201802]["maturity"] == "immature"
    assert s["dim_contract_rows"] == s["silver_dim_contract_rows"] == 80


def test_no_exact_dates_or_ages_anywhere_in_gold(built, spark):
    tmp, _ = built
    for key in gold_run.GOLD_TABLES:
        cols = [c.lower() for c in table(spark, tmp, key).columns]
        assert not [c for c in cols if any(b in c for b in BANNED)], key
    fact_cols = {c.lower() for c in table(spark, tmp, "t_fact_policy_period").columns}
    assert not fact_cols & {"claim_type", "claims_cost_by_type"}  # sample stays separate


# ------------------------------------------------------------------ suppression


def test_group_below_threshold_is_suppressed_and_complement_hidden(built, spark):
    tmp, _ = built
    seg = by(rows(spark, tmp, "t_mart_segment"), "segment_type", "segment_value", "maturity")
    van = seg[("risk_type", "van", "mature")]
    moto = seg[("risk_type", "motorbike", "mature")]
    car = seg[("risk_type", "passenger_car", "mature")]
    assert (
        van["headline_suppressed"] and van["headline_suppression_reason"] == "below_min_contracts"
    )
    assert moto["headline_suppressed"] and moto["headline_suppression_reason"] == "complementary"
    for r in (van, moto):
        assert r["headline_contracts"] is None and r["headline_annual_premium"] is None
        assert r["headline_claims_ratio"] is None and r["all_annual_premium"] is None
    assert not car["headline_suppressed"] and car["headline_contracts"] == 35
    assert car["headline_annual_premium"] == Decimal("10900.00")
    assert car["headline_claims_cost"] == Decimal("2850.00")
    assert car["headline_claims_ratio"] == pytest.approx(2850 / 10900, abs=1e-6)
    # two-cell partition: the 9 rural contracts force the urban cell to be hidden too
    assert seg[("area", "rural", "mature")]["headline_suppressed"]
    assert seg[("area", "urban", "mature")]["headline_suppression_reason"] == "complementary"
    assert not seg[("channel", "broker", "mature")]["headline_suppressed"]


def test_group_meeting_threshold_is_published(built, spark):
    tmp, _ = built
    month = by(rows(spark, tmp, "t_mart_portfolio_monthly"), "renewal_month_key")
    assert month[201604]["headline_contracts"] == 10 and not month[201604]["headline_suppressed"]
    assert month[201802]["headline_contracts"] == 10 and month[201802]["maturity"] == "immature"
    seg = by(rows(spark, tmp, "t_mart_segment"), "segment_type", "segment_value", "maturity")
    assert seg[("risk_type", "passenger_car", "immature")]["headline_contracts"] == 10


def test_suppressed_groups_cannot_be_recovered(built, spark):
    tmp, report = built
    audit = report["disclosure_audit"]
    assert audit["ok"] and audit["suppressed_cells"] >= 8
    assert audit["recoverable_suppressed_cells"] == []
    # Differencing attack on the risk-type mart: mature headline total (from the monthly
    # mart) minus the published segments leaves vans AND motorbikes together, never vans.
    months = rows(spark, tmp, "t_mart_portfolio_monthly")
    total = sum(m["headline_periods"] for m in months if m["maturity"] == "mature")
    seg = by(rows(spark, tmp, "t_mart_segment"), "segment_type", "segment_value", "maturity")
    published = sum(
        r["headline_periods"] or 0
        for (t, _, mat), r in seg.items()
        if t == "risk_type" and mat == "mature"
    )
    assert total - published == 9 + 11
    # Sensitivity: the 3 lapse-before-period periods are hidden, and so is every
    # population whose difference with a published one would reveal them.
    sens = by(rows(spark, tmp, "t_mart_sensitivity"), "period_scope", "population")
    assert not sens[("all", "headline_excl_both")]["suppressed"]
    for pop in (
        "excl_lapsed_at_renewal",
        "excl_lapse_before_period",
        "all_periods",
        "only_lapse_before_period",
    ):
        assert sens[("all", pop)]["suppressed"] and sens[("all", pop)]["periods"] is None


def test_api_view_adds_nothing_beyond_the_marts(built, spark):
    tmp, _ = built
    api = by(
        rows(spark, tmp, "t_api_segment_metrics"), "dimension_type", "dimension_value", "maturity"
    )
    seg = by(rows(spark, tmp, "t_mart_segment"), "segment_type", "segment_value", "maturity")
    months = rows(spark, tmp, "t_mart_portfolio_monthly")
    assert len(api) == len(seg) + len(months)
    for key, s in seg.items():
        a = api[key]
        for col in (
            "headline_contracts",
            "headline_annual_premium",
            "headline_claims_cost",
            "all_claims_ratio",
        ):
            assert a[col] == s[col], (key, col)
        assert a["suppressed"] == (s["headline_suppressed"] or s["zero_exposure_suppressed"])
    assert api[("risk_type", "van", "mature")]["headline_annual_premium"] is None
    assert {a["currency"] for a in api.values()} == {"EUR"}


def test_claim_type_sample_mart_is_separate_labelled_and_suppressed(built, spark):
    tmp, report = built
    sample = by(rows(spark, tmp, "t_mart_claim_type_sample"), "claim_type")
    assert sample["type_b"]["suppression_reason"] == "below_min_contracts"
    assert sample["type_c"]["suppression_reason"] == "complementary"
    a = sample["type_a"]
    assert not a["suppressed"] and a["contracts"] == 12 and a["sample_rows"] == 12
    assert a["claims_cost_by_type"] == Decimal("6000.00")
    assert all(
        r["is_sample"] and r["sample_label"].startswith("SAMPLE ONLY") for r in sample.values()
    )
    assert report["summary"]["silver_sample_source_rows"] == 28  # incl. the duplicate


def test_disclosure_gate_stops_before_any_mart_is_written(built, spark, monkeypatch):
    tmp, _ = built
    before = rows(spark, tmp, "t_mart_segment")
    monkeypatch.setattr(
        gold_run, "audit_spark", lambda spark, m: {"ok": False, "suppressed_cells": 1}
    )
    with pytest.raises(DisclosureError):
        run_gold(spark, tmp)
    assert rows(spark, tmp, "t_mart_segment") == before


# ------------------------------------------------------------------ metrics and populations


def test_zero_exposure_rows_keep_premium_and_leave_the_headline(built, spark):
    tmp, report = built
    june = by(rows(spark, tmp, "t_mart_portfolio_monthly"), "renewal_month_key")[201606]
    assert june["headline_contracts"] == 0 and june["headline_periods"] == 0
    assert june["zero_exposure_periods"] == 15
    assert june["zero_exposure_annual_premium"] == Decimal("4230.00")  # 12 x 280 + 3 x 290
    assert report["summary"]["fact_zero_group_with_exposure"] == 0
    assert report["summary"]["immature_rows_before_2018"] == 0


def test_lapse_and_retention(built, spark):
    tmp, _ = built
    lapse = by(rows(spark, tmp, "t_mart_lapse_retention"), "renewal_month_key")
    march, april, june = lapse[201603], lapse[201604], lapse[201606]
    assert march["periods_offered"] == 45 and march["retention_rate"] == 1.0
    assert march["lapse_split_suppressed"] and march["periods_lapsed_in_period"] is None  # 4 < 10
    assert april["periods_in_force_full_period"] == 10 and april["in_period_lapse_rate"] == 0.0
    assert june["periods_offered"] == 15 and june["periods_not_in_force"] == 15
    assert june["retention_rate"] == 0.0


def test_sensitivity_populations_tie_to_silver(built):
    _, report = built
    ties = {(r["scope"], r["population"]): r for r in report["sensitivity_vs_silver"]}
    assert all(r["ties"] for r in ties.values())
    assert ties[("all", "headline_excl_both")]["gold"]["periods"] == 65
    assert ties[("mature", "headline_excl_both")]["gold"]["periods"] == 55
    assert ties[("all", "only_lapse_before_period")]["silver"]["annual_premium"] == Decimal(
        "870.00"
    )


def test_every_mart_crossfoots_to_its_fact_population(built):
    _, report = built
    assert report["crossfoot"] and all(r["totals_tie"] for r in report["crossfoot"])
    tables = {r["mart_table"] for r in report["crossfoot"]}
    assert tables == {
        "mart_portfolio_monthly",
        "mart_segment",
        "mart_lapse_retention",
        "mart_sensitivity",
        "mart_claim_type_sample",
        "api_segment_metrics",
    }


# ------------------------------------------------------------------ idempotency


def test_rerun_rewrites_nothing(built, spark):
    tmp, first = built
    snapshot = {k: sorted(map(str, rows(spark, tmp, k))) for k in gold_run.GOLD_TABLES}
    second = run_gold(spark, tmp)
    for name, writes in second["writes_this_run"].items():
        assert (writes["inserted"], writes["updated"], writes["deleted"]) == (0, 0, 0), name
    assert {k: sorted(map(str, rows(spark, tmp, k))) for k in gold_run.GOLD_TABLES} == snapshot
    assert second["summary"] == first["summary"]
