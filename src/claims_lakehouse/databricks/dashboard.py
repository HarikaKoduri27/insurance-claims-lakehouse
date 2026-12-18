"""Build the Databricks AI/BI (Lakeview) dashboard definition from the Gold-only SQL.

The dashboard reads published Gold marts only. Each dataset is one file in
``sql/dashboard/`` (linted by SQLFluff and tested); this module turns them into the
``.lvdash.json`` the Asset Bundle deploys (resources/claims_dashboard.dashboard.yml).

    python -m claims_lakehouse.databricks.dashboard build           # write the definition
    python -m claims_lakehouse.databricks.dashboard check           # fail if it is stale
    python -m claims_lakehouse.databricks.dashboard validate --profile <name>   # live checks

Layout, tiles and the maturity and suppression treatment are described in
docs/dashboard.md.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from decimal import Decimal
from pathlib import Path

from claims_lakehouse.silver.sql_runner import render

ROOT = Path(__file__).resolve().parents[3]
SQL_DIR = ROOT / "sql" / "dashboard"
DEFINITION = ROOT / "databricks" / "dashboards" / "claims_portfolio.lvdash.json"
DEFAULT_CATALOG = "workspace"

# Published Gold tables (claims_classification = published, sql/databricks/10_*). The
# dashboard may read nothing else: no fact, dimension, Silver, Bronze or restricted table.
ALLOWED_SOURCES = (
    "gold.mart_portfolio_monthly",
    "gold.mart_segment",
    "gold.mart_lapse_retention",
    "gold.mart_sensitivity",
)

DATASETS = {
    "kpi_mature_headline": "Headline KPIs, mature periods (mart_sensitivity)",
    "maturity_comparison": "Mature vs immature (mart_portfolio_monthly)",
    "monthly_performance": "Monthly performance (mart_portfolio_monthly)",
    "segment_performance": "Segment performance (mart_segment)",
    "lapse_retention_monthly": "Lapse and retention by month (mart_lapse_retention)",
    "metric_sensitivity": "Population sensitivities (mart_sensitivity)",
}

MATURE_COLOR = "#1F6FB2"
IMMATURE_COLOR = "#9E9E9E"  # neutral grey for immature 2018 renewals

EUR = {
    "type": "number-currency",
    "currencyCode": "EUR",
    "abbreviation": "compact",
    "decimalPlaces": {"type": "max", "places": 2},
}
EUR_EXACT = {
    "type": "number-currency",
    "currencyCode": "EUR",
    "abbreviation": "none",
    "decimalPlaces": {"type": "exact", "places": 2},
}
PCT = {"type": "number-percent", "decimalPlaces": {"type": "exact", "places": 1}}
RATE = {
    "type": "number-plain",
    "abbreviation": "none",
    "decimalPlaces": {"type": "exact", "places": 3},
}
COUNT = {
    "type": "number-plain",
    "abbreviation": "none",
    "decimalPlaces": {"type": "exact", "places": 0},
}

MATURITY_NOTE = (
    "**Immature periods (2018 renewals, grey) have incomplete claims development**: their "
    "claims cost is payments plus reserves at the 2019 extract and is still growing. They "
    "are never included in the mature headline KPIs."
)
SUPPRESSION_NOTE = (
    "Groups with fewer than 10 contracts, and the complementary groups that could reveal "
    "them, are **suppressed in Gold**: they show as empty (NULL) with status `suppressed`, "
    "never as 0, and the dashboard does not recompute them."
)


# Columns that must never reach a dashboard dataset: identifiers, exact dates, hashes.
FORBIDDEN_COLUMNS = (
    "contract_id",
    "id",
    "birth_date",
    "licence_date",
    "date_birth",
    "date_driving_licence",
    "period_start_date",
    "period_end_date",
    "lapse_date",
    "row_hash",
    "landing_file",
    "landing_line_number",
)
_SOURCE = re.compile(r"\b(?:FROM|JOIN)\s+([A-Za-z0-9_.${}]+)", re.IGNORECASE)
_IDENT = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)\s*$")


def _strip_comments(sql: str) -> str:
    return re.sub(r"--[^\n]*", "", sql)


def sources(sql: str) -> list[str]:
    """Tables a query reads (FROM / JOIN targets), with the catalog removed."""
    found = _SOURCE.findall(_strip_comments(sql))
    return [name.split(".", 1)[1] if name.count(".") == 2 else name for name in found]


def output_columns(sql: str) -> list[str]:
    """Output column names of a single SELECT (alias, or the bare column name)."""
    text = _strip_comments(sql)
    body = re.search(r"\bSELECT\b(.*)\bFROM\b", text, re.IGNORECASE | re.DOTALL).group(1)
    items, depth, current = [], 0, ""
    for ch in body:
        depth += ch == "("
        depth -= ch == ")"
        if ch == "," and depth == 0:
            items.append(current)
            current = ""
        else:
            current += ch
    items.append(current)
    return [_IDENT.search(item.strip()).group(1) for item in items]


def widget_fields(definition: dict) -> dict[str, set[str]]:
    """Every field each dataset must provide, from all widget queries."""
    needed: dict[str, set[str]] = {}
    for page in definition["pages"]:
        for item in page["layout"]:
            for q in item["widget"].get("queries", []):
                query = q["query"]
                needed.setdefault(query["datasetName"], set()).update(
                    f["name"] for f in query["fields"]
                )
    return needed


def check_definition(definition: dict, columns: dict[str, list[str]] | None = None) -> list[str]:
    """Problems with a dashboard definition (empty list = passes).

    columns: output columns per dataset; parsed from the SQL when not given (offline), or
    taken from the warehouse's result schema during live validation.
    """
    problems = []
    datasets = {ds["name"]: "".join(ds["queryLines"]) for ds in definition["datasets"]}
    for name, sql in datasets.items():
        read = sources(sql)
        if not read or any(t not in ALLOWED_SOURCES for t in read):
            problems.append(f"{name}: reads {read}; only published Gold marts are allowed")
        cols = (columns or {}).get(name) or output_columns(sql)
        bad = sorted(set(c.lower() for c in cols) & set(FORBIDDEN_COLUMNS))
        if bad:
            problems.append(f"{name}: exposes forbidden columns {bad}")
    for name, fields in widget_fields(definition).items():
        if name not in datasets:
            problems.append(f"widget uses unknown dataset {name}")
            continue
        cols = set((columns or {}).get(name) or output_columns(datasets[name]))
        if fields - cols:
            problems.append(f"{name}: widgets use missing fields {sorted(fields - cols)}")
    for page in definition["pages"]:
        for item in page["layout"]:
            widget = item["widget"]
            kind = widget.get("spec", {}).get("widgetType", "")
            for q in widget.get("queries", []):
                if not kind.startswith("filter") and q["query"].get("disaggregated") is not True:
                    problems.append(
                        f"{widget['name']}: re-aggregates rows (disaggregated must be true)"
                    )
            if kind in ("bar", "line"):
                color = widget["spec"]["encodings"].get("color", {})
                mapped = {
                    m["value"]: m["color"] for m in color.get("scale", {}).get("mappings", [])
                }
                if color.get("fieldName") != "maturity" or mapped.get("immature") != IMMATURE_COLOR:
                    problems.append(f"{widget['name']}: immature periods not shown in grey")
    return problems


# --- datasets --------------------------------------------------------------------------


def dataset_sql(name: str, catalog: str = DEFAULT_CATALOG) -> str:
    """The dataset query with the catalog filled in."""
    text = (SQL_DIR / f"{name}.sql").read_text(encoding="utf-8")
    return render(text, {"catalog": catalog}).strip() + "\n"


def _dataset(name: str, catalog: str) -> dict:
    lines = dataset_sql(name, catalog).splitlines(keepends=True)
    return {"name": name, "displayName": DATASETS[name], "queryLines": lines}


# --- widgets ---------------------------------------------------------------------------


def _fields(*names: str) -> list[dict]:
    return [{"name": n, "expression": f"`{n}`"} for n in names]


def _query(dataset: str, *names: str, name: str = "main_query") -> list[dict]:
    # disaggregated: every tile shows the published rows as they are; no tile re-aggregates
    # values, so none can sum across a suppressed (NULL) group.
    return [
        {
            "name": name,
            "query": {"datasetName": dataset, "fields": _fields(*names), "disaggregated": True},
        }
    ]


def _frame(title: str, description: str = "") -> dict:
    frame = {"showTitle": True, "title": title}
    if description:
        frame |= {"showDescription": True, "description": description}
    return frame


def _maturity_color() -> dict:
    return {
        "fieldName": "maturity",
        "displayName": "Maturity",
        "scale": {
            "type": "categorical",
            "mappings": [
                {"value": "mature", "color": MATURE_COLOR},
                {"value": "immature", "color": IMMATURE_COLOR},
            ],
        },
    }


def text(name: str, *lines: str) -> dict:
    # Lakeview joins the lines as they are, so each one carries its own newline.
    return {"name": name, "multilineTextboxSpec": {"lines": [line + "\n" for line in lines]}}


def counter(name: str, dataset: str, field: str, title: str, fmt: dict, description: str) -> dict:
    return {
        "name": name,
        "queries": _query(dataset, field),
        "spec": {
            "version": 2,
            "widgetType": "counter",
            "encodings": {"value": {"fieldName": field, "displayName": title, "format": fmt}},
            "frame": _frame(title, description),
        },
    }


def chart(
    name: str,
    kind: str,
    dataset: str,
    x: str,
    x_title: str,
    y: str,
    y_title: str,
    fmt: dict,
    title: str,
    description: str,
    *,
    temporal: bool,
) -> dict:
    spec = {
        "version": 3,
        "widgetType": kind,
        "encodings": {
            "x": {
                "fieldName": x,
                "displayName": x_title,
                "scale": {"type": "temporal" if temporal else "categorical"},
            },
            "y": {
                "fieldName": y,
                "displayName": y_title,
                "scale": {"type": "quantitative"},
                "format": fmt,
            },
            "color": _maturity_color(),
        },
        "frame": _frame(title, description),
    }
    if kind == "bar":
        spec["mark"] = {"layout": "group"}  # side by side, never stacked
    return {"name": name, "queries": _query(dataset, x, y, "maturity"), "spec": spec}


_DISPLAY = {"string": "string", "integer": "number", "float": "number", "date": "datetime"}


def table(
    name: str, dataset: str, columns: list[tuple[str, str, str, str]], title: str, description: str
) -> dict:
    """columns: (field, display name, type, number format or '')."""
    encoded = []
    for order, (field, display, kind, number_format) in enumerate(columns):
        column = {
            "fieldName": field,
            "displayName": display,
            "title": display,
            "type": kind,
            "displayAs": _DISPLAY[kind],
            "visible": True,
            "order": order,
            "alignContent": "left" if kind == "string" else "right",
        }
        if number_format:
            column["numberFormat"] = number_format
        if kind == "date":
            column["dateTimeFormat"] = "YYYY-MM"
        encoded.append(column)
    return {
        "name": name,
        "queries": _query(dataset, *(c[0] for c in columns)),
        "spec": {
            "version": 1,
            "widgetType": "table",
            "encodings": {"columns": encoded},
            "invisibleColumns": [],
            "allowHTMLByDefault": False,
            "itemsPerPage": 50,
            "condensed": True,
            "withRowNumber": False,
            "frame": _frame(title, description),
        },
    }


def date_filter(name: str, title: str, targets: list[str]) -> dict:
    queries, fields = [], []
    for ds in targets:
        q = f"{ds}_renewal_month"
        queries.append(
            {
                "name": q,
                "query": {
                    "datasetName": ds,
                    "fields": _fields("renewal_month_start"),
                    "disaggregated": False,
                },
            }
        )
        fields.append(
            {"fieldName": "renewal_month_start", "displayName": "Renewal month", "queryName": q}
        )
    return {
        "name": name,
        "queries": queries,
        "spec": {
            "version": 2,
            "widgetType": "filter-date-range-picker",
            "encodings": {"fields": fields},
            "frame": _frame(title),
        },
    }


def select_filter(name: str, dataset: str, field: str, title: str, default: str) -> dict:
    q = f"{dataset}_{field}"
    return {
        "name": name,
        "queries": [
            {
                "name": q,
                "query": {"datasetName": dataset, "fields": _fields(field), "disaggregated": False},
            }
        ],
        "spec": {
            "version": 2,
            "widgetType": "filter-single-select",
            "encodings": {"fields": [{"fieldName": field, "displayName": title, "queryName": q}]},
            "frame": _frame(title),
            "selection": {
                "defaultSelection": {
                    "values": {"dataType": "STRING", "values": [{"value": default}]}
                }
            },
        },
    }


def _at(widget: dict, x: int, y: int, width: int, height: int) -> dict:
    return {"widget": widget, "position": {"x": x, "y": y, "width": width, "height": height}}


# --- pages -----------------------------------------------------------------------------


def _overview() -> list[dict]:
    kpi = "kpi_mature_headline"
    mature = "Mature ∩ Headline: periods ended by 2018-12-31, zero-exposure periods excluded."
    return [
        _at(
            text(
                "overview_header",
                "# Motor insurance claims portfolio",
                "Spanish motor portfolio, renewals Nov 2015 to Nov 2018, aggregated from the "
                "**published Gold "
                "marts only**. Premium is annual premium after taxes including expenses (not "
                "earned premium); "
                "claims cost is payments plus reserves at the 2019 extract. Amounts in EUR.",
                "",
                "**Claims ratio** = claims cost / annual premium (not a loss ratio). "
                "**Frequency** = claims / "
                "exposure-years. **Severity** = claims cost / claims (average cost per claim, "
                "within a policy "
                "period). The KPIs below cover **mature periods only**.",
            ),
            0,
            0,
            6,
            3,
        ),
        _at(
            counter("kpi_periods", kpi, "policy_periods", "Policy periods (mature)", COUNT, mature),
            0,
            3,
            1,
            3,
        ),
        _at(
            counter("kpi_premium", kpi, "annual_premium", "Annual premium (mature)", EUR, mature),
            1,
            3,
            1,
            3,
        ),
        _at(
            counter("kpi_cost", kpi, "claims_cost", "Claims cost (mature)", EUR, mature), 2, 3, 1, 3
        ),
        _at(
            counter("kpi_ratio", kpi, "claims_ratio", "Claims ratio (mature)", PCT, mature),
            3,
            3,
            1,
            3,
        ),
        _at(
            counter(
                "kpi_frequency",
                kpi,
                "claim_frequency",
                "Claim frequency (mature)",
                RATE,
                mature + " Per year.",
            ),
            4,
            3,
            1,
            3,
        ),
        _at(
            counter(
                "kpi_severity", kpi, "claim_severity", "Claim severity (mature)", EUR_EXACT, mature
            ),
            5,
            3,
            1,
            3,
        ),
        _at(text("overview_maturity_note", "### Mature vs immature", MATURITY_NOTE), 0, 6, 6, 2),
        _at(
            table(
                "maturity_table",
                "maturity_comparison",
                [
                    ("period_label", "Periods", "string", ""),
                    ("renewal_months", "Renewal months", "integer", "0"),
                    ("policy_periods", "Policy periods", "integer", "0,0"),
                    ("annual_premium", "Annual premium (EUR)", "float", "0,0.00"),
                    ("claims_cost", "Claims cost (EUR)", "float", "0,0.00"),
                    ("claims_count", "Claims", "integer", "0,0"),
                    ("claims_ratio", "Claims ratio", "float", "0.0%"),
                    ("claim_frequency", "Frequency", "float", "0.000"),
                    ("claim_severity", "Severity (EUR)", "float", "0,0.00"),
                ],
                "Headline population by maturity",
                "Immature 2018 figures are shown for completeness and are not comparable with "
                "mature ones.",
            ),
            0,
            8,
            6,
            3,
        ),
        _at(
            text(
                "overview_sensitivity_note",
                "### Population sensitivities",
                "The headline excludes the two zero-exposure groups (lapsed at renewal, lapsed "
                "before the period "
                "began). Their premium and cost are never deleted: each alternative population is "
                "shown here. " + SUPPRESSION_NOTE,
            ),
            0,
            11,
            6,
            2,
        ),
        _at(
            table(
                "sensitivity_table",
                "metric_sensitivity",
                [
                    ("period_scope", "Scope", "string", ""),
                    ("population", "Population", "string", ""),
                    ("excludes", "Excludes", "string", ""),
                    ("publication_status", "Status", "string", ""),
                    ("periods", "Policy periods", "integer", "0,0"),
                    ("annual_premium", "Annual premium (EUR)", "float", "0,0.00"),
                    ("claims_cost", "Claims cost (EUR)", "float", "0,0.00"),
                    ("claims_ratio", "Claims ratio", "float", "0.0%"),
                    ("claim_frequency", "Frequency", "float", "0.000"),
                    ("claim_severity", "Severity (EUR)", "float", "0,0.00"),
                ],
                "Claims ratio, frequency and severity by population",
                "Scope 'all' mixes in immature 2018 periods and understates claims.",
            ),
            0,
            13,
            6,
            6,
        ),
    ]


def _monthly() -> list[dict]:
    ds = "monthly_performance"
    x, xt = "renewal_month_start", "Renewal month"
    hd = "Headline population, by renewal month. Grey = immature (2018)."
    return [
        _at(
            text(
                "monthly_header",
                "# Monthly performance",
                "One point per renewal month, Headline population (zero-exposure periods "
                "excluded). " + MATURITY_NOTE,
            ),
            0,
            0,
            6,
            2,
        ),
        _at(date_filter("monthly_date_filter", "Renewal month", [ds]), 0, 2, 2, 1),
        _at(
            chart(
                "monthly_premium",
                "bar",
                ds,
                x,
                xt,
                "headline_annual_premium",
                "Annual premium (EUR)",
                EUR,
                "Annual premium by renewal month",
                hd,
                temporal=True,
            ),
            0,
            3,
            3,
            5,
        ),
        _at(
            chart(
                "monthly_cost",
                "bar",
                ds,
                x,
                xt,
                "headline_claims_cost",
                "Claims cost (EUR)",
                EUR,
                "Claims cost by renewal month",
                hd + " Recent months are still developing.",
                temporal=True,
            ),
            3,
            3,
            3,
            5,
        ),
        _at(
            chart(
                "monthly_ratio",
                "line",
                ds,
                x,
                xt,
                "headline_claims_ratio",
                "Claims ratio",
                PCT,
                "Claims ratio",
                "Claims cost / annual premium. " + hd,
                temporal=True,
            ),
            0,
            8,
            2,
            5,
        ),
        _at(
            chart(
                "monthly_frequency",
                "line",
                ds,
                x,
                xt,
                "headline_claim_frequency",
                "Claims per exposure-year",
                RATE,
                "Claim frequency",
                "Claims / exposure-years. " + hd,
                temporal=True,
            ),
            2,
            8,
            2,
            5,
        ),
        _at(
            chart(
                "monthly_severity",
                "line",
                ds,
                x,
                xt,
                "headline_claim_severity",
                "EUR per claim",
                EUR_EXACT,
                "Claim severity",
                "Claims cost / claims. " + hd,
                temporal=True,
            ),
            4,
            8,
            2,
            5,
        ),
    ]


def _segments() -> list[dict]:
    ds = "segment_performance"
    x, xt = "segment_value", "Segment"
    sd = "Headline population. Pick the segment and maturity above. Grey = immature (2018)."
    return [
        _at(
            text(
                "segment_header",
                "# Segment analysis",
                "Segments available in Gold: **risk type, area, channel, age band** (no other "
                "dimension is "
                "published). **Retention** = periods in force / periods offered, the definition "
                "of the monthly "
                "lapse/retention mart, from the same segment row. In-period lapse is not "
                "published by segment. " + SUPPRESSION_NOTE + " " + MATURITY_NOTE,
            ),
            0,
            0,
            6,
            2,
        ),
        _at(
            select_filter("segment_type_filter", ds, "segment_type", "Segment", "risk_type"),
            0,
            2,
            3,
            1,
        ),
        _at(
            select_filter("segment_maturity_filter", ds, "maturity", "Maturity", "mature"),
            3,
            2,
            3,
            1,
        ),
        _at(
            chart(
                "segment_ratio",
                "bar",
                ds,
                x,
                xt,
                "headline_claims_ratio",
                "Claims ratio",
                PCT,
                "Claims ratio by segment",
                "Claims cost / annual premium. " + sd,
                temporal=False,
            ),
            0,
            3,
            3,
            5,
        ),
        _at(
            chart(
                "segment_frequency",
                "bar",
                ds,
                x,
                xt,
                "headline_claim_frequency",
                "Claims per exposure-year",
                RATE,
                "Claim frequency by segment",
                "Claims / exposure-years. " + sd,
                temporal=False,
            ),
            3,
            3,
            3,
            5,
        ),
        _at(
            chart(
                "segment_severity",
                "bar",
                ds,
                x,
                xt,
                "headline_claim_severity",
                "EUR per claim",
                EUR_EXACT,
                "Claim severity by segment",
                "Claims cost / claims. " + sd,
                temporal=False,
            ),
            0,
            8,
            3,
            5,
        ),
        _at(
            chart(
                "segment_retention",
                "bar",
                ds,
                x,
                xt,
                "retention_rate",
                "Retention",
                PCT,
                "Retention by segment",
                "Periods in force / periods offered (not lapsed at or before the period start). "
                + sd,
                temporal=False,
            ),
            3,
            8,
            3,
            5,
        ),
        _at(
            table(
                "segment_table",
                ds,
                [
                    ("segment_type", "Segment", "string", ""),
                    ("segment_value", "Value", "string", ""),
                    ("maturity", "Maturity", "string", ""),
                    ("publication_status", "Status", "string", ""),
                    ("headline_contracts", "Contracts", "integer", "0,0"),
                    ("headline_periods", "Policy periods", "integer", "0,0"),
                    ("headline_annual_premium", "Annual premium (EUR)", "float", "0,0.00"),
                    ("headline_claims_cost", "Claims cost (EUR)", "float", "0,0.00"),
                    ("headline_claims_ratio", "Claims ratio", "float", "0.0%"),
                    ("headline_claim_frequency", "Frequency", "float", "0.000"),
                    ("headline_claim_severity", "Severity (EUR)", "float", "0,0.00"),
                    ("periods_offered", "Periods offered", "integer", "0,0"),
                    ("retention_rate", "Retention", "float", "0.0%"),
                ],
                "Segment detail",
                "Published segment rows; suppressed values stay empty.",
            ),
            0,
            13,
            6,
            6,
        ),
    ]


def _lapse() -> list[dict]:
    ds = "lapse_retention_monthly"
    x, xt = "renewal_month_start", "Renewal month"
    return [
        _at(
            text(
                "lapse_header",
                "# Lapse and retention",
                "**Retention rate** = periods in force / periods offered, where *offered* is "
                "every policy period "
                "due at that renewal month and *in force* excludes periods lapsed at renewal or "
                "before the period "
                "began. **In-period lapse rate** = periods lapsed during the period / periods in "
                "force. "
                "Months where the lapse split covers fewer than 10 contracts (or would reveal "
                "one) are suppressed "
                "and left empty. Grey = immature (2018): lapses after 2018-12-31 are not yet "
                "observed, so the "
                "in-period lapse rate of 2018 renewals is incomplete.",
            ),
            0,
            0,
            6,
            3,
        ),
        _at(date_filter("lapse_date_filter", "Renewal month", [ds]), 0, 3, 2, 1),
        _at(
            chart(
                "lapse_retention",
                "line",
                ds,
                x,
                xt,
                "retention_rate",
                "Retention rate",
                PCT,
                "Retention rate by renewal month",
                "Periods in force / periods offered.",
                temporal=True,
            ),
            0,
            4,
            3,
            5,
        ),
        _at(
            chart(
                "lapse_in_period",
                "line",
                ds,
                x,
                xt,
                "in_period_lapse_rate",
                "In-period lapse rate",
                PCT,
                "In-period lapse rate by renewal month",
                "Periods lapsed during the period / periods in force. Gaps = suppressed months.",
                temporal=True,
            ),
            3,
            4,
            3,
            5,
        ),
        _at(
            table(
                "lapse_table",
                ds,
                [
                    ("renewal_month_start", "Renewal month", "date", ""),
                    ("maturity", "Maturity", "string", ""),
                    ("periods_offered", "Periods offered", "integer", "0,0"),
                    ("periods_in_force", "In force", "integer", "0,0"),
                    ("periods_not_in_force", "Not in force", "integer", "0,0"),
                    ("retention_rate", "Retention", "float", "0.0%"),
                    ("in_period_lapse_rate", "In-period lapse", "float", "0.0%"),
                    ("lapse_split_status", "Lapse split", "string", ""),
                ],
                "Lapse and retention detail",
                "Suppressed lapse splits are empty, not zero.",
            ),
            0,
            9,
            6,
            7,
        ),
    ]


def build(catalog: str = DEFAULT_CATALOG) -> dict:
    """The complete dashboard definition (serialized_dashboard)."""
    pages = [
        ("overview", "Portfolio overview", _overview()),
        ("monthly", "Monthly performance", _monthly()),
        ("segments", "Segment analysis", _segments()),
        ("lapse_retention", "Lapse and retention", _lapse()),
    ]
    return {
        "datasets": [_dataset(name, catalog) for name in DATASETS],
        "pages": [
            {"name": name, "displayName": title, "layout": layout, "pageType": "PAGE_TYPE_CANVAS"}
            for name, title, layout in pages
        ],
    }


def serialize(definition: dict) -> str:
    return json.dumps(definition, indent=2, ensure_ascii=False) + "\n"


# --- live validation -----------------------------------------------------------------


def _deployed(cli: str, profile: str, dashboard_id: str | None) -> dict:
    from claims_lakehouse.databricks.governance import _cli

    if not dashboard_id:
        listed = _cli(cli, profile, "lakeview", "list")
        listed = listed if isinstance(listed, list) else listed.get("dashboards", [])
        matches = [
            x for x in listed if x.get("display_name", "").endswith("Motor claims portfolio (Gold)")
        ]
        if len(matches) != 1:
            raise SystemExit(
                f"expected one deployed dashboard, found {len(matches)}; pass --dashboard-id"
            )
        dashboard_id = matches[0]["dashboard_id"]
    return _cli(cli, profile, "lakeview", "get", dashboard_id)


def _run(cli: str, profile: str, warehouse_id: str, sql: str) -> tuple[str, list[str], list[dict]]:
    from claims_lakehouse.databricks.governance import execute

    r = execute(cli, profile, warehouse_id, sql)
    state = r.get("status", {}).get("state", "UNKNOWN")
    cols = [c["name"] for c in r.get("manifest", {}).get("schema", {}).get("columns", [])]
    rows = [
        dict(zip(cols, row, strict=True)) for row in (r.get("result", {}).get("data_array") or [])
    ]
    return state, cols, rows


def _dec(value: str | None) -> Decimal | None:
    return None if value is None else Decimal(value)


def reconcile(results: dict[str, list[dict]]) -> list[str]:
    """Cross-checks of the dataset results against each other (live validation)."""
    problems = []
    kpi = results["kpi_mature_headline"]
    if len(kpi) != 1:
        return [f"kpi_mature_headline returned {len(kpi)} rows, expected 1"]
    kpi = kpi[0]
    by_maturity = {r["maturity"]: r for r in results["maturity_comparison"]}
    mature = by_maturity.get("mature", {})
    for k_field, m_field in (
        ("policy_periods", "policy_periods"),
        ("annual_premium", "annual_premium"),
        ("claims_cost", "claims_cost"),
        ("claims_count", "claims_count"),
    ):
        if _dec(kpi[k_field]) != _dec(mature.get(m_field)):
            problems.append(
                f"mature KPI {k_field} {kpi[k_field]} != monthly mature sum {mature.get(m_field)}"
            )
    for field in ("claims_ratio", "claim_frequency"):
        if abs(_dec(kpi[field]) - _dec(mature[field])) > Decimal("0.000001"):
            problems.append(
                f"mature KPI {field} {kpi[field]} != {mature[field]} from the monthly mart"
            )
    if abs(_dec(kpi["claim_severity"]) - _dec(mature["claim_severity"])) > Decimal("0.01"):
        problems.append("mature KPI claim_severity does not match the monthly mart")
    sens = {(r["period_scope"], r["population"]): r for r in results["metric_sensitivity"]}
    all_headline = sens[("all", "headline_excl_both")]
    immature = by_maturity.get("immature", {})
    for field, s_field in (("policy_periods", "periods"), ("annual_premium", "annual_premium")):
        total = _dec(mature[field]) + _dec(immature[field])
        if total != _dec(all_headline[s_field]):
            problems.append(
                f"mature + immature {field} {total} != all-period headline {all_headline[s_field]}"
            )
    # immature 2018 data must be what separates the two: KPI = mature only
    if _dec(kpi["policy_periods"]) >= _dec(all_headline["periods"]):
        problems.append("mature KPI includes immature periods")
    for name in ("monthly_performance", "lapse_retention_monthly"):
        for r in results[name]:
            in_2018 = r["renewal_month_start"].startswith("2018")
            if (r["maturity"] == "immature") != in_2018:
                problems.append(f"{name}: {r['renewal_month_start']} labelled {r['maturity']}")
    for r in results["lapse_retention_monthly"]:
        hidden = r["lapse_split_status"] == "suppressed"
        if hidden and r["in_period_lapse_rate"] is not None:
            problems.append(f"suppressed lapse split shown for {r['renewal_month_start']}")
        if not hidden and r["in_period_lapse_rate"] is None:
            problems.append(f"published lapse split missing for {r['renewal_month_start']}")
    for r in results["segment_performance"]:
        if r["publication_status"] == "suppressed" and r["retention_rate"] is not None:
            problems.append(
                f"suppressed segment {r['segment_type']}={r['segment_value']} shows retention"
            )
    return problems


def validate(cli: str, profile: str, dashboard_id: str | None, catalog: str) -> int:
    from claims_lakehouse.databricks.governance import _cli

    deployed = _deployed(cli, profile, dashboard_id)
    definition = json.loads(deployed["serialized_dashboard"])
    problems = []
    same = definition == build(catalog)
    print(f"deployed definition equals the repository build: {same}")
    if not same:
        problems.append("deployed definition differs from the repository; redeploy the bundle")
    published = _cli(cli, profile, "lakeview", "get-published", deployed["dashboard_id"])
    embedded = published.get("embed_credentials")
    print(f"published version embeds the publisher's credentials: {embedded}")
    if embedded is not False:
        problems.append(
            "published dashboard must not embed credentials (viewers use their own access)"
        )
    warehouse_id = _cli(cli, profile, "warehouses", "list")[0]["id"]
    results, columns = {}, {}
    for ds in definition["datasets"]:
        state, cols, rows = _run(cli, profile, warehouse_id, "".join(ds["queryLines"]))
        read = sources("".join(ds["queryLines"]))
        print(f"dataset {ds['name']}: {state}, {len(rows)} rows, sources {read}")
        if state != "SUCCEEDED":
            problems.append(f"{ds['name']} did not succeed: {state}")
        results[ds["name"]], columns[ds["name"]] = rows, cols
    problems += check_definition(definition, columns)
    if not problems:
        problems += reconcile(results)
    kpi = results.get("kpi_mature_headline") or [{}]
    print("mature headline KPIs: " + ", ".join(f"{k}={v}" for k, v in kpi[0].items()))
    hidden = sum(
        r["lapse_split_status"] == "suppressed" for r in results.get("lapse_retention_monthly", [])
    )
    seg_hidden = sum(
        r["publication_status"] == "suppressed" for r in results.get("segment_performance", [])
    )
    print(f"suppressed rows shown as empty: lapse split {hidden}, segment {seg_hidden}")
    for p in problems:
        print("PROBLEM: " + p)
    print("dashboard validation: " + ("FAILED" if problems else "passed"))
    return 1 if problems else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("action", choices=["build", "check", "validate"])
    parser.add_argument("--catalog", default=DEFAULT_CATALOG)
    parser.add_argument("--profile", help="Databricks CLI profile (validate only)")
    parser.add_argument(
        "--dashboard-id", help="deployed dashboard ID (validate; found by name if omitted)"
    )
    parser.add_argument("--cli", default=os.environ.get("DATABRICKS_CLI", "databricks"))
    args = parser.parse_args(argv)
    if args.action == "validate":
        if not args.profile:
            parser.error("validate needs --profile")
        return validate(args.cli, args.profile, args.dashboard_id, args.catalog)
    content = serialize(build(args.catalog))
    if args.action == "check":
        current = DEFINITION.read_text(encoding="utf-8") if DEFINITION.exists() else ""
        if current != content:
            print(
                f"{DEFINITION.relative_to(ROOT)} is out of date; run the build action",
                file=sys.stderr,
            )
            return 1
        print("dashboard definition is up to date")
        return 0
    DEFINITION.parent.mkdir(parents=True, exist_ok=True)
    DEFINITION.write_text(content, encoding="utf-8", newline="\n")
    print(f"wrote {DEFINITION.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
