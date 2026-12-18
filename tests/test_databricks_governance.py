"""Offline checks of the Unity Catalog governance SQL (step 12).

These check the SQL and its rules, not the workspace: enforcement evidence comes from the
runs recorded in docs/governance.md. Principals here are placeholders for rendering only.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from claims_lakehouse.bronze.plan import TABLES as BRONZE_TABLES
from claims_lakehouse.databricks import governance as gov
from claims_lakehouse.databricks import tasks
from claims_lakehouse.silver.run import SILVER_TABLES

ROOT = Path(__file__).resolve().parents[1]
DB_SQL = ROOT / "sql" / "databricks"
PARAMS = {"catalog": "workspace", "pii_reader_group": "pii_test", "analytics_principal": "bi_test"}


def _sql(name: str) -> str:
    return (DB_SQL / name).read_text(encoding="utf-8")


def _rendered(name: str) -> list[str]:
    return [s for f, s in gov.governance_statements([name], PARAMS)]


def _created_tables() -> set[str]:
    """schema.table for every table the pipeline creates (Silver and Gold DDL, Bronze)."""
    out = {f"{schema}.{name}" for schema, name in SILVER_TABLES.values()}
    for name in re.findall(r"CREATE TABLE IF NOT EXISTS \$\{t_(\w+)\}", _gold_ddl()):
        out.add(f"gold.{name}")
    out |= {f"bronze.{t.name}" for t in BRONZE_TABLES}
    return out


def _gold_ddl() -> str:
    return "".join(
        p.read_text(encoding="utf-8") for p in sorted((ROOT / "sql" / "gold").glob("*.sql"))
    )


# --------------------------------------------------------------------------- coverage


def test_every_pipeline_table_is_classified():
    assert set(gov.GOVERNED_TABLES) == _created_tables()
    assert set(gov.GOVERNED_TABLES.values()) <= {"restricted", "internal", "published"}


def test_exact_date_tables_are_restricted_and_marts_are_the_only_published_tables():
    assert gov.GOVERNED_TABLES["restricted.policyholder_dates"] == "restricted"
    assert gov.GOVERNED_TABLES["bronze.policy_period_raw"] == "restricted"
    assert gov.GOVERNED_TABLES["gold.fact_policy_period"] == "internal"
    assert gov.GOVERNED_TABLES["gold.dim_contract"] == "internal"
    published = set(gov.PUBLISHED_TABLES)
    assert published == {
        f"gold.{t}"
        for t in (
            "mart_portfolio_monthly",
            "mart_segment",
            "mart_lapse_retention",
            "mart_sensitivity",
            "mart_claim_type_sample",
            "api_segment_metrics",
        )
    }


def test_metadata_comments_and_classifies_every_table_as_declared():
    stmts = _rendered("10_governance_metadata.sql")
    commented = {
        m.group(1)
        for s in stmts
        if (m := re.match(r"COMMENT ON TABLE workspace\.(\w+\.\w+) IS", s))
    }
    assert commented == set(gov.GOVERNED_TABLES)
    tagged = {}
    for s in stmts:
        m = re.match(r"ALTER TABLE workspace\.(\w+\.\w+) SET TAGS", s)
        c = re.search(r"'claims_classification' = '(\w+)'", s)
        if m and c:
            tagged[m.group(1)] = c.group(1)
    assert tagged == gov.GOVERNED_TABLES


def test_exact_date_columns_are_tagged_everywhere_they_exist():
    stmts = [" ".join(s.split()) for s in _rendered("10_governance_metadata.sql")]

    def tagged(table: str, col: str, tag: str) -> bool:
        prefix = f"ALTER TABLE workspace.{table} ALTER COLUMN {col} SET TAGS ("
        return any(s.startswith(prefix) and tag in s for s in stmts)

    exact = "'claims_personal_data' = 'exact_date'"
    for table, birth, licence in (
        ("restricted.policyholder_dates", "birth_date", "licence_date"),
        ("bronze.policy_period_raw", "`Date_birth`", "`Date_driving_licence`"),
        ("bronze.policy_period_quarantine", "`Date_birth`", "`Date_driving_licence`"),
    ):
        assert tagged(table, birth, exact) and tagged(table, licence, exact), table
        assert tagged(table, birth, "'class.date_of_birth'"), table


def test_value_less_tags_survive_the_noqa_marker():
    """SQLFluff needs '-- noqa' on value-less tag lines; the runner must drop it cleanly."""
    stmts = _rendered("10_governance_metadata.sql")
    assert not any("noqa" in s for s in stmts)
    assert any(s.endswith("SET TAGS ('class.age')") for s in stmts)


def test_tag_values_are_allowed_by_the_governed_tag_policies():
    policies = {}
    for path in (DB_SQL / "tag_policies").glob("*.json"):
        p = json.loads(path.read_text(encoding="utf-8"))
        policies[p["tag_key"]] = {v["name"] for v in p["values"]}
    assert set(policies) == {"claims_classification", "claims_personal_data"}
    text = _sql("10_governance_metadata.sql")
    for key, allowed in policies.items():
        used = set(re.findall(rf"'{key}' = '(\w+)'", text))
        assert used and used <= allowed, key


def test_metadata_holds_no_data_values():
    """Comments and tags describe columns; they never contain a date or a number like one."""
    text = _sql("10_governance_metadata.sql")
    assert not re.search(r"\b(19|20)\d\d-\d\d-\d\d\b", text)
    assert "@" not in text


# --------------------------------------------------------------------------- grants


def test_grants_only_read_access_on_published_marts():
    stmts = _rendered("20_grants.sql")
    selects = {
        m.group(1)
        for s in stmts
        if (m := re.match(r"GRANT SELECT ON TABLE workspace\.(\w+\.\w+) TO `bi_test`$", s))
    }
    assert selects == set(gov.PUBLISHED_TABLES)
    grants = [s for s in stmts if s.startswith("GRANT")]
    assert all(s.endswith("TO `bi_test`") for s in grants)
    assert not any("ALL PRIVILEGES" in s for s in grants)
    assert not any(re.search(r"OWNER|MANAGE|MODIFY|CREATE|WRITE", s) for s in grants)
    schemas = {
        m.group(1)
        for s in grants
        if (m := re.match(r"GRANT USE SCHEMA ON SCHEMA workspace\.(\w+)", s))
    }
    assert schemas == {"gold"}


def test_non_published_objects_are_revoked_from_the_analytics_principal():
    revoked = " ".join(s for s in _rendered("20_grants.sql") if s.startswith("REVOKE"))
    for obj in (
        "TABLE workspace.gold.fact_policy_period",
        "TABLE workspace.gold.dim_contract",
        "SCHEMA workspace.restricted",
        "TABLE workspace.restricted.policyholder_dates",
        "SCHEMA workspace.bronze",
        "SCHEMA workspace.silver",
        "VOLUME workspace.landing.raw_files",
    ):
        assert f"ON {obj} FROM `bi_test`" in revoked, obj


def test_no_principal_is_written_in_the_governance_sql():
    for path in DB_SQL.glob("*.sql"):
        text = path.read_text(encoding="utf-8")
        for m in re.finditer(r"\b(?:TO|FROM) `([^`]+)`", text):
            assert m.group(1).startswith("${"), (path.name, m.group(1))
        assert not re.search(r"is_(?:account_group_)?member\('(?!\$\{)", text), path.name
        assert "_workspace_" not in text and "@" not in text.replace("@'", ""), path.name


# --------------------------------------------------------------------------- masks


def test_both_exact_date_columns_are_masked_by_the_project_function():
    stmts = _rendered("30_column_masks.sql")
    fn = f"workspace.{tasks.MASK_FUNCTION}"
    create = next(s for s in stmts if s.startswith("CREATE OR REPLACE FUNCTION"))
    assert re.match(rf"CREATE OR REPLACE FUNCTION {re.escape(fn)} ?\(d DATE\)", create)
    assert "is_member('pii_test') THEN d END" in create  # NULL for everyone else
    masked = {
        m.group(1)
        for s in stmts
        if (m := re.search(r"policyholder_dates\s+ALTER COLUMN (\w+) SET MASK " + re.escape(fn), s))
    }
    assert masked == {"birth_date", "licence_date"}


def test_mask_probe_uses_synthetic_data_and_cleans_up():
    stmts = _rendered("92_verify_mask_enforcement.sql")
    assert not any("restricted." in s or "bronze." in s for s in stmts)
    assert stmts[-2].startswith("DROP TABLE workspace.governance.zz_mask_probe")
    assert stmts[-1].startswith("DROP FUNCTION workspace.governance.zz_mask_deny_all")


def test_verification_never_selects_date_values_or_owner_names():
    for name in gov.VERIFY_FILES:
        text = _sql(name)
        assert not re.search(
            r"SELECT[^;]*\bbirth_date\b(?!\))", text.replace("count(birth_date)", "")
        )
        assert "table_owner," not in text and "volume_owner," not in text


# --------------------------------------------------------------------------- params


@pytest.mark.parametrize(
    "bad",
    [
        {"analytics_principal": "account users"},
        {"analytics_principal": "_workspace_users_workspace_123"},
        {"analytics_principal": "bi`; DROP"},
        {"analytics_principal": "<set me>"},
        {"pii_reader_group": "a b"},
        {"pii_reader_group": ""},
    ],
)
def test_unsafe_or_missing_principals_are_refused(bad):
    with pytest.raises(gov.GovernanceError):
        gov.validate_params({**PARAMS, **bad})


def test_no_grantable_principal_skips_the_grants_file_only():
    """Free Edition with one user: nothing to grant to, masks and metadata still apply."""
    params = {**PARAMS, "analytics_principal": "none"}
    files = {f for f, _ in gov.governance_statements(gov.APPLY_FILES, params)}
    assert files == {"10_governance_metadata.sql", "30_column_masks.sql"}


def test_every_governance_statement_renders_without_placeholders():
    for name, stmt in gov.governance_statements(gov.APPLY_FILES + gov.VERIFY_FILES, PARAMS):
        assert "${" not in stmt, name
