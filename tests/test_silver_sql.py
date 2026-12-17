"""Silver SQL files and feature contract: checks that need no Spark."""

import re

import pytest

from claims_lakehouse.silver import features, sql_runner
from claims_lakehouse.silver.run import POLICY_PERIOD_FILES, SILVER_TABLES

SQL = sql_runner.sql_dir() / "silver"
KNOWN = set(SILVER_TABLES) | {
    "t_bronze_policy_period",
    "t_bronze_quarantine",
    "t_bronze_claim_type_sample",
    "data_cutoff",
}


def sql_text(name: str) -> str:
    return (SQL / name).read_text(encoding="utf-8")


def test_statement_splitter_ignores_semicolons_in_comments():
    text = "-- a comment; with a semicolon\nSELECT 1;\n-- another;\nSELECT 2;\n"
    assert sql_runner.statements(text) == ["SELECT 1", "SELECT 2"]


def test_render_refuses_unknown_placeholders():
    with pytest.raises(sql_runner.SqlError, match="t_missing"):
        sql_runner.render("SELECT * FROM ${t_missing}", {})


def test_render_leaves_regex_anchors_alone():
    assert (
        sql_runner.render("x RLIKE '^[0-9]+$' FROM ${t}", {"t": "tbl"})
        == "x RLIKE '^[0-9]+$' FROM tbl"
    )


def test_every_placeholder_in_every_file_is_supplied():
    for path in sorted(SQL.glob("*.sql")):
        used = set(re.findall(r"\$\{(\w+)\}", path.read_text(encoding="utf-8")))
        assert used <= KNOWN, (path.name, used - KNOWN)


def test_execution_order_is_numbered():
    names = [p.name for p in sorted(SQL.glob("0*.sql"))]
    assert names[0] == "00_create_tables.sql"
    assert list(POLICY_PERIOD_FILES) == names[1:7]


def test_lag_windows_end_one_row_before_the_current_period():
    text = sql_text("04_derive_policy_period.sql")
    frames = re.findall(r"ROWS BETWEEN (.+?)\n", text)
    assert frames == ["UNBOUNDED PRECEDING AND 1 PRECEDING"]
    assert "lag(c.policies_in_force)" in text
    # every sum() feature uses the earlier_periods window
    assert all("OVER earlier_periods" in s for s in re.findall(r"sum\([^)]*\) OVER \w+", text))


@pytest.mark.parametrize("column", features.BRONZE_ONLY_SOURCE_COLUMNS)
def test_bronze_only_columns_not_read_by_silver_transformations(column):
    for name in (*POLICY_PERIOD_FILES, "07_claim_type_sample.sql"):
        code = " ".join(sql_runner.statements(sql_text(name)))  # comments stripped
        assert column.lower() not in code.lower(), (name, column)


def test_exact_dates_only_in_restricted_table_and_staging():
    create = sql_text("00_create_tables.sql")
    pp_ddl = create.split("CREATE TABLE IF NOT EXISTS ${t_policy_period}")[1].split(
        ") USING DELTA"
    )[0]
    assert "birth_date" not in pp_ddl and "licence_date" not in pp_ddl
    dates_ddl = create.split("CREATE TABLE IF NOT EXISTS ${t_policyholder_dates}")[1]
    assert "birth_date DATE" in dates_ddl.split(") USING DELTA")[0]


def test_feature_allow_list_has_no_leakage_snapshot_or_look_ahead():
    allowed = set(features.ML_FEATURE_COLUMNS)
    assert not allowed & set(features.EXCLUDED_FROM_FEATURES)
    assert not allowed & set(features.TARGET_COLUMNS)
    assert not allowed & set(features.RESTRICTED_COLUMNS)
    for col in allowed:
        for banned in ("history", "seniority", "max_", "payment", "2019", "value", "lapse"):
            assert banned not in col.lower(), (col, banned)
