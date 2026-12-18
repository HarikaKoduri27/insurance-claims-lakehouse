"""Offline checks of the step 13 dashboard (sql/dashboard, databricks/dashboards).

These check the definition and its SQL, not the workspace: the deployed dashboard is
validated live with ``python -m claims_lakehouse.databricks.dashboard validate`` (results
in docs/dashboard.md). Gold-only sources, metric definitions, the mature/immature split,
suppression handling, privacy and the definition structure are covered here.
"""

from __future__ import annotations

import copy
import json
import re
from pathlib import Path

import pytest
import yaml

from claims_lakehouse.databricks import dashboard as dash
from claims_lakehouse.databricks.governance import GOVERNED_TABLES, PUBLISHED_TABLES

ROOT = Path(__file__).resolve().parents[1]
RESOURCE = ROOT / "resources" / "claims_dashboard.dashboard.yml"
BUNDLE = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
DEFINITION = dash.build()
SQL = {name: dash.dataset_sql(name) for name in dash.DATASETS}


def _code(sql: str) -> str:
    return re.sub(r"--[^\n]*", "", sql)


def _widgets(definition: dict = DEFINITION) -> list[dict]:
    return [item["widget"] for page in definition["pages"] for item in page["layout"]]


def _by_name(name: str) -> dict:
    return next(w for w in _widgets() if w["name"] == name)


# --- definition and deployment ----------------------------------------------------------


def test_committed_definition_is_the_build_of_the_sql():
    assert dash.DEFINITION.read_text(encoding="utf-8") == dash.serialize(DEFINITION)


def test_every_sql_file_is_a_dataset_and_every_dataset_has_a_file():
    files = {p.stem for p in dash.SQL_DIR.glob("*.sql")}
    assert files == set(dash.DATASETS)
    assert [d["name"] for d in DEFINITION["datasets"]] == list(dash.DATASETS)


def test_bundle_resource_deploys_the_committed_file_without_embedded_credentials():
    res = yaml.safe_load(RESOURCE.read_text(encoding="utf-8"))["resources"]["dashboards"][
        "claims_portfolio"
    ]
    assert (RESOURCE.parent / res["file_path"]).resolve() == dash.DEFINITION.resolve()
    assert res["embed_credentials"] is False
    assert res["warehouse_id"] == "${var.warehouse_id}"
    # Looked up by name: no warehouse ID in the repository.
    assert BUNDLE["variables"]["warehouse_id"]["lookup"] == {
        "warehouse": "Serverless Starter Warehouse"
    }


def test_no_workspace_details_in_the_dashboard_files():
    for path in (dash.DEFINITION, RESOURCE, *dash.SQL_DIR.glob("*.sql")):
        text = path.read_text(encoding="utf-8").lower()
        for word in ("@", "cloud.databricks.com", "dbc-", "token", "dapi", "/users/"):
            assert word not in text, f"{path.name} contains {word!r}"


def test_layout_fits_the_grid_without_overlaps():
    names = [w["name"] for w in _widgets()]
    assert len(names) == len(set(names))
    for page in DEFINITION["pages"]:
        cells = set()
        for item in page["layout"]:
            pos = item["position"]
            assert pos["x"] >= 0 and pos["width"] >= 1 and pos["x"] + pos["width"] <= 6
            for x in range(pos["x"], pos["x"] + pos["width"]):
                for y in range(pos["y"], pos["y"] + pos["height"]):
                    assert (x, y) not in cells, f"overlap on page {page['name']} at {(x, y)}"
                    cells.add((x, y))


def test_text_lines_end_with_a_newline():
    # Lakeview joins lines as they are (seen on the first deploy).
    for w in _widgets():
        for line in w.get("multilineTextboxSpec", {}).get("lines", []):
            assert line.endswith("\n")


def test_static_checks_pass_on_the_definition():
    assert dash.check_definition(DEFINITION) == []


# --- Gold-only sources and privacy -------------------------------------------------------


def test_datasets_read_only_published_gold_marts():
    assert set(dash.ALLOWED_SOURCES) <= set(PUBLISHED_TABLES)
    for name, sql in SQL.items():
        read = dash.sources(sql)
        assert read and set(read) <= set(dash.ALLOWED_SOURCES), name


@pytest.mark.parametrize("table", [t for t, c in GOVERNED_TABLES.items() if c != "published"])
def test_no_dataset_names_an_internal_or_restricted_table(table):
    for name, sql in SQL.items():
        assert table not in _code(sql), f"{name} reads {table}"


def test_no_layer_other_than_gold_and_no_volume_paths():
    for name, sql in SQL.items():
        code = _code(sql).lower()
        for word in ("bronze.", "silver.", "restricted.", "landing.", "/volumes/", "read_files"):
            assert word not in code, f"{name} mentions {word}"


def test_no_identifier_date_or_hash_columns_are_selected():
    for name, sql in SQL.items():
        cols = {c.lower() for c in dash.output_columns(sql)}
        assert not cols & set(dash.FORBIDDEN_COLUMNS), name
        assert "row_hash" not in _code(sql) and "contract_id" not in _code(sql)


def test_no_drill_through_links_or_html():
    text = dash.serialize(DEFINITION).lower()
    for word in ("linkurltemplate", "drill", "<a ", "http"):
        assert word not in text
    for w in _widgets():
        if w.get("spec", {}).get("widgetType") == "table":
            assert w["spec"]["allowHTMLByDefault"] is False


def test_filters_only_on_published_grouping_fields():
    allowed = {"segment_type", "maturity", "renewal_month_start"}
    for w in _widgets():
        if w.get("spec", {}).get("widgetType", "").startswith("filter"):
            for field in w["spec"]["encodings"]["fields"]:
                assert field["fieldName"] in allowed, w["name"]


# --- metric definitions -------------------------------------------------------------------


def _squash(sql: str) -> str:
    return " ".join(_code(sql).split())


def test_headline_kpis_are_the_mature_headline_population():
    sql = _squash(SQL["kpi_mature_headline"])
    assert "period_scope = 'mature'" in sql
    assert "population = 'headline_excl_both'" in sql
    assert "NOT suppressed" in sql


def test_ratios_follow_the_documented_definitions():
    sql = _squash(SQL["maturity_comparison"])
    assert (
        "sum(headline_claims_cost) / nullif(sum(headline_annual_premium), 0) END AS claims_ratio"
        in sql
    )
    frequency = "sum(headline_claims_count) / nullif(sum(headline_exposure_years), 0)"
    assert frequency + " END AS claim_frequency" in sql
    assert (
        "sum(headline_claims_cost) / nullif(sum(headline_claims_count), 0) END AS claim_severity"
        in sql
    )


def test_retention_uses_the_lapse_mart_definition():
    seg = _squash(SQL["segment_performance"])
    assert "THEN headline_periods / nullif(all_periods, 0) END AS retention_rate" in seg
    lapse = dash.output_columns(SQL["lapse_retention_monthly"])
    assert {"retention_rate", "in_period_lapse_rate", "periods_offered", "periods_in_force"} <= set(
        lapse
    )


def test_charts_plot_the_metric_their_title_names():
    expected = {
        "monthly_ratio": "headline_claims_ratio",
        "monthly_frequency": "headline_claim_frequency",
        "monthly_severity": "headline_claim_severity",
        "segment_ratio": "headline_claims_ratio",
        "segment_frequency": "headline_claim_frequency",
        "segment_severity": "headline_claim_severity",
        "segment_retention": "retention_rate",
        "lapse_retention": "retention_rate",
        "lapse_in_period": "in_period_lapse_rate",
    }
    for name, field in expected.items():
        assert _by_name(name)["spec"]["encodings"]["y"]["fieldName"] == field


def test_percent_formats_on_ratios():
    for name in (
        "kpi_ratio",
        "monthly_ratio",
        "segment_ratio",
        "segment_retention",
        "lapse_retention",
    ):
        spec = _by_name(name)["spec"]["encodings"]
        fmt = spec.get("value", spec.get("y"))["format"]
        assert fmt["type"] == "number-percent"


# --- maturity -------------------------------------------------------------------------------


def test_headline_counters_are_mature_only_and_say_so():
    counters = [w for w in _widgets() if w.get("spec", {}).get("widgetType") == "counter"]
    assert len(counters) == 6
    for w in counters:
        assert w["queries"][0]["query"]["datasetName"] == "kpi_mature_headline"
        assert "(mature)" in w["spec"]["frame"]["title"]


def test_every_chart_colours_immature_periods_grey():
    charts = [w for w in _widgets() if w.get("spec", {}).get("widgetType") in ("bar", "line")]
    assert len(charts) == 11
    for w in charts:
        color = w["spec"]["encodings"]["color"]
        assert color["fieldName"] == "maturity"
        mapped = {m["value"]: m["color"] for m in color["scale"]["mappings"]}
        assert mapped == {"mature": dash.MATURE_COLOR, "immature": dash.IMMATURE_COLOR}


def test_bars_are_grouped_never_stacked():
    for w in _widgets():
        if w.get("spec", {}).get("widgetType") == "bar":
            assert w["spec"]["mark"] == {"layout": "group"}


def test_immature_note_is_visible_on_every_page_that_shows_2018():
    for page in DEFINITION["pages"]:
        text = "".join(
            line
            for item in page["layout"]
            for line in item["widget"].get("multilineTextboxSpec", {}).get("lines", [])
        )
        assert "immature" in text.lower(), page["name"]
    assert "incomplete claims development" in dash.MATURITY_NOTE


def test_maturity_comparison_labels_2018_as_immature():
    assert "IMMATURE: 2018 renewals, claims still developing" in SQL["maturity_comparison"]


# --- suppression ------------------------------------------------------------------------------


def test_no_suppressed_value_is_turned_into_zero():
    for name, sql in SQL.items():
        assert "coalesce" not in _code(sql).lower(), name
        assert "ifnull" not in _code(sql).lower() and "nvl" not in _code(sql).lower(), name


def test_sums_are_null_when_any_group_is_suppressed():
    sql = _squash(SQL["maturity_comparison"])
    sums = re.findall(r"sum\(", sql)
    guarded = re.findall(r"WHEN NOT bool_or\(headline_suppressed\)", sql)
    assert len(sums) == 10 and len(guarded) == 7  # 4 totals + 3 ratios


def test_tiles_never_reaggregate_published_rows():
    for w in _widgets():
        if not w.get("spec", {}).get("widgetType", "").startswith("filter"):
            for q in w.get("queries", []):
                assert q["query"]["disaggregated"] is True, w["name"]


def test_suppression_status_is_shown_next_to_values():
    for name in (
        "monthly_performance",
        "segment_performance",
        "lapse_retention_monthly",
        "metric_sensitivity",
    ):
        cols = dash.output_columns(SQL[name])
        assert any(c.endswith("_status") for c in cols), name


# --- the checks themselves catch violations --------------------------------------------------


def _with_sql(name: str, sql: str) -> dict:
    d = copy.deepcopy(DEFINITION)
    for ds in d["datasets"]:
        if ds["name"] == name:
            ds["queryLines"] = [sql]
    return d


@pytest.mark.parametrize(
    "sql, message",
    [
        ("SELECT age_band, maturity FROM workspace.silver.policy_period", "only published Gold"),
        ("SELECT contract_id, maturity FROM workspace.gold.mart_segment", "forbidden"),
        ("SELECT maturity FROM workspace.gold.fact_policy_period", "only published Gold"),
        ("SELECT maturity FROM workspace.gold.mart_segment", "missing fields"),
    ],
)
def test_check_definition_catches_violations(sql, message):
    problems = dash.check_definition(_with_sql("segment_performance", sql))
    assert any(message in p for p in problems), problems


def test_check_definition_catches_reaggregation_and_missing_grey():
    d = copy.deepcopy(DEFINITION)
    widget = next(w for w in _widgets(d) if w["name"] == "monthly_ratio")
    widget["queries"][0]["query"]["disaggregated"] = False
    widget["spec"]["encodings"]["color"]["scale"]["mappings"] = []
    problems = dash.check_definition(d)
    assert any("re-aggregates" in p for p in problems)
    assert any("grey" in p for p in problems)


def _fake_results() -> dict[str, list[dict]]:
    kpi = {
        "policy_periods": "100",
        "annual_premium": "1000.00",
        "claims_cost": "500.00",
        "claims_count": "50",
        "exposure_years": "90",
        "claims_ratio": "0.5",
        "claim_frequency": "0.555556",
        "claim_severity": "10.0",
    }
    mature = {"maturity": "mature", **kpi}
    immature = {"maturity": "immature", "policy_periods": "40", "annual_premium": "400.00"}
    return {
        "kpi_mature_headline": [kpi],
        "maturity_comparison": [mature, immature],
        "metric_sensitivity": [
            {
                "period_scope": "all",
                "population": "headline_excl_both",
                "periods": "140",
                "annual_premium": "1400.00",
            }
        ],
        "monthly_performance": [
            {"renewal_month_start": "2017-12-01", "maturity": "mature"},
            {"renewal_month_start": "2018-01-01", "maturity": "immature"},
        ],
        "lapse_retention_monthly": [
            {
                "renewal_month_start": "2018-06-01",
                "maturity": "immature",
                "lapse_split_status": "suppressed",
                "in_period_lapse_rate": None,
            },
        ],
        "segment_performance": [
            {
                "segment_type": "area",
                "segment_value": "rural",
                "publication_status": "published",
                "retention_rate": "0.8",
            }
        ],
    }


def test_reconcile_passes_on_consistent_results():
    assert dash.reconcile(_fake_results()) == []


@pytest.mark.parametrize(
    "mutate, message",
    [
        (lambda r: r["kpi_mature_headline"][0].update(annual_premium="1400.00"), "annual_premium"),
        (lambda r: r["monthly_performance"][1].update(maturity="mature"), "labelled mature"),
        (
            lambda r: r["lapse_retention_monthly"][0].update(in_period_lapse_rate="0.0"),
            "suppressed lapse split shown",
        ),
        (
            lambda r: r["segment_performance"][0].update(publication_status="suppressed"),
            "suppressed segment",
        ),
    ],
)
def test_reconcile_catches_each_problem(mutate, message):
    results = _fake_results()
    mutate(results)
    assert any(message in p for p in dash.reconcile(results))


def test_definition_is_valid_json_with_four_pages():
    loaded = json.loads(dash.DEFINITION.read_text(encoding="utf-8"))
    assert [p["displayName"] for p in loaded["pages"]] == [
        "Portfolio overview",
        "Monthly performance",
        "Segment analysis",
        "Lapse and retention",
    ]
