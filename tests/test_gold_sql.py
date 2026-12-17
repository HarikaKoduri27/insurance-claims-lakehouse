"""Gold SQL files and privacy contract: checks that need no Spark."""

import re

import pytest

from claims_lakehouse.gold.run import GOLD_TABLES, POPULATIONS, SILVER_INPUTS
from claims_lakehouse.silver import sql_runner

SQL = sql_runner.sql_dir() / "gold"
KNOWN = set(GOLD_TABLES) | set(SILVER_INPUTS) | {"data_cutoff", "min_contracts"}
DDL = (SQL / "00_create_tables.sql").read_text(encoding="utf-8")


def ddl_of(table_key: str) -> str:
    return DDL.split("CREATE TABLE IF NOT EXISTS ${" + table_key + "}")[1].split(") USING DELTA")[0]


def test_every_placeholder_is_supplied():
    for path in sorted(SQL.glob("*.sql")):
        used = set(re.findall(r"\$\{(\w+)\}", path.read_text(encoding="utf-8")))
        assert used <= KNOWN, (path.name, used - KNOWN)


def test_every_gold_table_has_ddl():
    for key in GOLD_TABLES:
        assert "CREATE TABLE IF NOT EXISTS ${" + key + "}" in DDL


@pytest.mark.parametrize("key", sorted(GOLD_TABLES))
def test_no_exact_dates_or_whole_year_ages_in_gold(key):
    columns = ddl_of(key).lower()
    for banned in (
        "birth",
        "licence",
        "age_at_period_start",
        "driving_experience_years",
        "vehicle_age_years",
    ):
        assert banned not in columns, (key, banned)


def test_claim_type_sample_never_reaches_the_fact():
    fact = ddl_of("t_fact_policy_period").lower()
    assert "claim_type" not in fact and "cost_by_type" not in fact
    fact_sql = (SQL / "02_fact_policy_period.sql").read_text(encoding="utf-8")
    assert "t_claim_type_sample" not in fact_sql


def test_every_published_mart_carries_suppression_flags():
    for key in ("t_mart_portfolio_monthly", "t_mart_segment"):
        cols = ddl_of(key)
        assert "headline_suppressed BOOLEAN" in cols and "zero_exposure_suppressed BOOLEAN" in cols
    for key in ("t_mart_sensitivity", "t_mart_claim_type_sample", "t_api_segment_metrics"):
        assert "suppressed BOOLEAN" in ddl_of(key)
    assert "lapse_split_suppressed BOOLEAN" in ddl_of("t_mart_lapse_retention")


def test_api_view_reads_only_suppressed_marts():
    api = (SQL / "06_api_segment_metrics.sql").read_text(encoding="utf-8")
    sources = set(re.findall(r"FROM \$\{(\w+)\}", api))
    assert sources == {"t_mart_portfolio_monthly", "t_mart_segment"}


def test_populations_match_the_documented_definitions():
    assert POPULATIONS["headline_excl_both"] == ("at_risk",)
    assert set(POPULATIONS["all_periods"]) == {
        "at_risk",
        "lapsed_at_renewal",
        "lapse_before_period",
    }
    marts = (SQL / "05_marts.sql").read_text(encoding="utf-8")
    for name in POPULATIONS:
        assert f"'{name}'" in marts
