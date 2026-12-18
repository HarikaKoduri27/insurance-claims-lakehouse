"""Local checks of the Databricks Asset Bundle and the job entry point (step 11).

These do NOT prove the bundle deploys or the job runs; that evidence comes from the
workspace runs recorded in docs/databricks_deployment.md. They check what can be checked
offline, so CI keeps it from regressing: YAML structure, task order,
parameter wiring, names shared by the bundle, the setup SQL and the code, and the
engine-free parts of the entry point.
"""

from __future__ import annotations

import copy
import json
import re
import tomllib
from pathlib import Path

import pytest
import yaml

from claims_lakehouse.bronze.plan import TABLES as BRONZE_TABLES
from claims_lakehouse.bronze.spark_io import Target
from claims_lakehouse.config import Settings
from claims_lakehouse.databricks import tasks
from claims_lakehouse.gold.run import GOLD_TABLES
from claims_lakehouse.silver.run import SILVER_TABLES

ROOT = Path(__file__).resolve().parents[1]
BUNDLE = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
JOB_FILE = ROOT / "resources" / "claims_pipeline.job.yml"
JOB = yaml.safe_load(JOB_FILE.read_text(encoding="utf-8"))["resources"]["jobs"]["claims_pipeline"]
PYPROJECT = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
EXPECTED_ORDER = ["preflight", "bronze", "silver", "gold", "verify"]
VAR = re.compile(r"\$\{var\.([a-z_]+)\}")
JOB_PARAM = re.compile(r"\{\{job\.parameters\.([a-z_]+)\}\}")


def _code(text: str) -> str:
    """Text without comment lines (YAML '#', SQL '--')."""
    return "\n".join(line for line in text.splitlines() if not line.strip().startswith(("#", "--")))


def _defaults() -> dict[str, str]:
    return {k: str(v.get("default", "")) for k, v in BUNDLE["variables"].items()}


def _resolve(text: str) -> str:
    """Substitute bundle variables with their defaults (workspace paths stay symbolic)."""
    defaults = _defaults()
    return VAR.sub(lambda m: defaults[m.group(1)], text)


def _job_parameter_defaults() -> dict[str, str]:
    return {p["name"]: _resolve(str(p["default"])) for p in JOB["parameters"]}


def _task_argv(task: dict) -> list[str]:
    params = _job_parameter_defaults()
    params["sql_dir"] = str(ROOT / "sql")  # ${workspace.file_path}/sql once deployed
    return [
        JOB_PARAM.sub(lambda m: params[m.group(1)], a)
        for a in task["python_wheel_task"]["parameters"]
    ]


# --- bundle structure ---------------------------------------------------------------


def test_bundle_top_level_and_target():
    assert set(BUNDLE) <= {"bundle", "include", "artifacts", "sync", "variables", "targets"}
    assert BUNDLE["bundle"]["name"] == "insurance_claims_lakehouse"
    assert BUNDLE["include"] == ["resources/*.yml"]
    assert JOB_FILE.match("resources/*.yml")
    free = BUNDLE["targets"]["free"]
    assert free["default"] is True and free["mode"] == "development"


def test_no_workspace_host_or_credentials_in_the_repo_config():
    for path in (ROOT / "databricks.yml", JOB_FILE):
        text = _code(path.read_text(encoding="utf-8")).lower()
        assert "host:" not in text
        for word in ("token", "password", "client_secret", "dapi"):
            assert word not in text, f"{path.name} mentions {word!r}"
    assert "host" not in BUNDLE["targets"]["free"].get("workspace", {})


def test_every_variable_reference_is_defined():
    text = (ROOT / "databricks.yml").read_text(encoding="utf-8") + JOB_FILE.read_text(
        encoding="utf-8"
    )
    used = set(VAR.findall(text))
    assert used and used <= set(BUNDLE["variables"])


def test_sync_keeps_data_and_tests_out_of_the_workspace():
    excluded = BUNDLE["sync"]["exclude"]
    for pattern in ("data/**", "tests/**", "mlruns/**"):
        assert pattern in excluded
    assert "sql/**" in BUNDLE["sync"]["include"]


def test_wheel_artifact_builds_this_project():
    art = BUNDLE["artifacts"]["claims_lakehouse_wheel"]
    assert art["type"] == "whl" and art["path"] == "."
    assert "--wheel-dir dist" in art["build"]
    deps = JOB["environments"][0]["spec"]["dependencies"]
    # Relative to resources/, the job file's folder.
    assert deps == ["../dist/*.whl"]
    assert (JOB_FILE.parent / ".." / "pyproject.toml").resolve().is_file()


# --- job structure -------------------------------------------------------------------


def test_task_order_is_a_strict_chain():
    keys = [t["task_key"] for t in JOB["tasks"]]
    assert keys == EXPECTED_ORDER
    for prev, task in zip(JOB["tasks"], JOB["tasks"][1:], strict=False):
        assert task["depends_on"] == [{"task_key": prev["task_key"]}]
    assert "depends_on" not in JOB["tasks"][0]


def test_ml_is_not_a_job_task_until_adapted():
    assert all(t["python_wheel_task"]["parameters"][0] in tasks.STAGES for t in JOB["tasks"])
    assert "ml" not in tasks.STAGES
    assert "ML (step 9) is NOT a task here" in JOB_FILE.read_text(encoding="utf-8")


def test_job_is_manual_single_run_and_serverless():
    assert JOB["max_concurrent_runs"] == 1
    for key in ("schedule", "trigger", "continuous", "job_clusters"):
        assert key not in JOB
    env_keys = {e["environment_key"] for e in JOB["environments"]}
    for task in JOB["tasks"]:
        assert task["environment_key"] in env_keys
        for key in ("new_cluster", "existing_cluster_id", "job_cluster_key"):
            assert key not in task  # serverless only (Free Edition)
    assert JOB["environments"][0]["spec"]["environment_version"] == "${var.environment_version}"


def test_tasks_call_the_packaged_entry_point():
    scripts = PYPROJECT["project"]["scripts"]
    assert scripts["claims-lakehouse-task"] == "claims_lakehouse.databricks.tasks:main"
    for task in JOB["tasks"]:
        wt = task["python_wheel_task"]
        assert wt["entry_point"] in scripts
        assert wt["package_name"].replace("_", "-") == PYPROJECT["project"]["name"]
        assert wt["parameters"][0] == task["task_key"]


def test_every_task_parameter_comes_from_a_defined_job_parameter():
    names = {p["name"] for p in JOB["parameters"]}
    for task in JOB["tasks"]:
        refs = set(JOB_PARAM.findall(" ".join(task["python_wheel_task"]["parameters"])))
        assert refs == names, task["task_key"]


def test_only_bronze_silver_gold_retry():
    retries = {t["task_key"]: t["max_retries"] for t in JOB["tasks"]}
    assert retries == {"preflight": 0, "bronze": 1, "silver": 1, "gold": 1, "verify": 0}


# --- parameters resolve to the names the code uses -------------------------------------


@pytest.mark.parametrize("task", JOB["tasks"], ids=lambda t: t["task_key"])
def test_task_arguments_parse_and_give_volume_settings(task):
    args = tasks.parse_args(_task_argv(task))
    assert args.stage == task["task_key"]
    s = tasks.settings_from_args(args)
    assert (s.run_target, s.storage, s.uc_catalog) == ("databricks", "volume", "workspace")
    assert s.landing_dir.as_posix() == "/Volumes/workspace/landing/raw_files"
    assert s.lakehouse_dir.as_posix() == "/Volumes/workspace/landing/pipeline_state/lakehouse"
    assert s.checkpoint_dir.as_posix() == "/Volumes/workspace/landing/pipeline_state/checkpoints"
    assert (s.bronze_schema, s.silver_schema, s.restricted_schema, s.gold_schema) == (
        "bronze",
        "silver",
        "restricted",
        "gold",
    )
    assert (Path(args.sql_dir) / "silver").is_dir() and (Path(args.sql_dir) / "gold").is_dir()


def test_table_names_on_databricks_are_unity_catalog_names():
    s = tasks.settings_from_args(tasks.parse_args(_task_argv(JOB["tasks"][1])))
    for table in BRONZE_TABLES:
        t = Target.for_table(s, table)
        assert t.location is None and t.fqn == f"workspace.bronze.{table.name}"
    assert Target.named(s, s.gold_schema, "fact_policy_period").sql_ref == (
        "workspace.gold.fact_policy_period"
    )


def test_non_volume_paths_are_rejected():
    argv = _task_argv(JOB["tasks"][0])
    bad = [a if not a.startswith("--landing-dir=") else "--landing-dir=data/landing" for a in argv]
    with pytest.raises(tasks.StageFailed, match="Volume"):
        tasks.settings_from_args(tasks.parse_args(bad))


def test_databricks_settings_ignore_dotenv(tmp_path, monkeypatch):
    (tmp_path / ".env").write_text("UC_CATALOG=from_dotenv\nLANDING_DIR=/tmp/x\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("UC_CATALOG", "from_environment")
    s = tasks.settings_from_args(tasks.parse_args(_task_argv(JOB["tasks"][0])))
    assert s.uc_catalog == "workspace"
    assert s.landing_dir.as_posix() == "/Volumes/workspace/landing/raw_files"


# --- setup and verification SQL use the same names ------------------------------------


def test_setup_sql_creates_exactly_the_schemas_and_volumes_the_bundle_expects():
    sql = (ROOT / "sql" / "databricks" / "00_setup_objects.sql").read_text(encoding="utf-8")
    v = _defaults()
    schemas = set(re.findall(r"CREATE SCHEMA IF NOT EXISTS workspace\.([a-z0-9_]+)", sql))
    volumes = set(
        re.findall(r"CREATE VOLUME IF NOT EXISTS workspace\.([a-z0-9_]+\.[a-z0-9_]+)", sql)
    )
    assert v["catalog"] == "workspace"
    assert schemas == {
        v["landing_schema"],
        v["bronze_schema"],
        v["silver_schema"],
        v["restricted_schema"],
        v["gold_schema"],
    }
    assert volumes == {
        f"{v['landing_schema']}.{v['landing_volume']}",
        f"{v['landing_schema']}.{v['state_volume']}",
    }
    assert not re.search(r"^\s*(DROP|GRANT|REVOKE|ALTER)\b", _code(sql), re.I | re.M)


def test_verify_sql_only_names_tables_the_pipeline_writes():
    sql = (ROOT / "sql" / "databricks" / "90_verify_counts.sql").read_text(encoding="utf-8")
    known = {f"bronze.{t.name}" for t in BRONZE_TABLES}
    known |= {f"{layer}.{name}" for layer, name in SILVER_TABLES.values()}
    known |= {f"gold.{name}" for name in GOLD_TABLES.values()}
    used = set(re.findall(r"FROM workspace\.([a-z0-9_]+\.[a-z0-9_]+)", sql))
    assert used and used <= known


# --- entry point behaviour without Spark ---------------------------------------------


def _reports() -> dict[str, dict]:
    return {
        "bronze": {
            "summary": {
                "balanced": True,
                "equation": "source = bronze + quarantine + rejected",
                "bronze_rows": 20,
                "landing_quarantined_rows": 2,
                "bronze_quarantine_rows": 2,
            }
        },
        "silver": {
            "summary": {
                "balanced": True,
                "equation": "processed = silver + superseded + parse errors",
                "bronze_rows_total": 20,
                "silver_rows": 20,
                "premium_total": "100.00",
                "claims_cost_total": "50.00",
                "zero_exposure_rows": 3,
            }
        },
        "gold": {
            "summary": {
                "balanced": True,
                "silver_rows": 20,
                "fact_rows": 20,
                "silver_annual_premium": "100.00",
                "fact_annual_premium": "100.00",
                "silver_claims_cost": "50.00",
                "fact_claims_cost": "50.00",
                "fact_zero_exposure_rows": 3,
            },
            "disclosure_audit": {"ok": True},
        },
    }


def test_cross_layer_checks_pass_on_consistent_reports():
    checks = tasks.cross_layer_checks(_reports())
    assert len(checks) == 10 and all(c["ok"] for c in checks)


@pytest.mark.parametrize(
    ("layer", "key", "value"),
    [
        ("bronze", "balanced", False),
        ("silver", "silver_rows", 19),
        ("gold", "fact_claims_cost", "49.99"),
        ("gold", "fact_zero_exposure_rows", 4),
        ("bronze", "bronze_quarantine_rows", 1),
    ],
)
def test_cross_layer_checks_catch_each_mismatch(layer, key, value):
    reports = copy.deepcopy(_reports())
    reports[layer]["summary"][key] = value
    assert not all(c["ok"] for c in tasks.cross_layer_checks(reports))


def test_failed_disclosure_audit_fails_verify():
    reports = copy.deepcopy(_reports())
    reports["gold"]["disclosure_audit"] = {"ok": False}
    assert not all(c["ok"] for c in tasks.cross_layer_checks(reports))


def _settings(tmp_path: Path) -> Settings:
    return Settings.from_env(
        env={
            "RUN_TARGET": "databricks",
            "UC_CATALOG": "workspace",
            "LANDING_DIR": str(tmp_path / "landing"),
            "LAKEHOUSE_DIR": str(tmp_path / "state" / "lakehouse"),
        },
        dotenv_path=None,
    )


def test_verify_stage_reads_reports_and_raises_on_mismatch(tmp_path):
    s = _settings(tmp_path)
    control = s.lakehouse_dir / "_control"
    control.mkdir(parents=True)
    reports = _reports()
    for stage, name in tasks.REPORTS.items():
        (control / name).write_text(json.dumps(reports[stage]), encoding="utf-8")
    assert tasks.run_stage("verify", s, spark=None)["verify"] == "ok"
    reports["gold"]["summary"]["fact_rows"] = 21
    (control / tasks.REPORTS["gold"]).write_text(json.dumps(reports["gold"]), encoding="utf-8")
    with pytest.raises(tasks.StageFailed, match="silver rows = gold fact rows"):
        tasks.run_stage("verify", s, spark=None)


def test_verify_stage_fails_when_a_report_is_missing(tmp_path):
    with pytest.raises(tasks.StageFailed, match="missing"):
        tasks.run_stage("verify", _settings(tmp_path), spark=None)


class _Catalog:
    def __init__(self, existing: set[str], functions: set[str]):
        self.existing = existing
        self.functions = functions

    def databaseExists(self, name: str) -> bool:  # noqa: N802 (Spark API name)
        return name in self.existing

    def functionExists(self, name: str) -> bool:  # noqa: N802 (Spark API name)
        return name in self.functions


class _Row(dict):
    pass


class _Result:
    def __init__(self, value):
        self.value = value

    def first(self):
        return _Row(v=self.value)


class _Spark:
    """Fake Spark: schemas that exist, and (optionally) the exact-date mask function,
    which returns the date to an authorized identity and NULL to anyone else."""

    def __init__(self, existing: set[str], mask: str | None = None):
        fn = {"workspace.governance.mask_exact_date"} if mask else set()
        self.catalog = _Catalog(existing, fn)
        self.mask = mask
        self.queries: list[str] = []

    def sql(self, query: str):
        self.queries.append(query)
        return _Result("2000-01-01" if self.mask == "authorized" else None)


ALL_SCHEMAS = {f"workspace.{x}" for x in ("bronze", "silver", "restricted", "gold")}


def _land(tmp_path: Path, balanced: bool = True) -> None:
    control = tmp_path / "landing" / "_control"
    control.mkdir(parents=True)
    (control / "batch_ledger.json").write_text("{}", encoding="utf-8")
    (control / "reconciliation_summary.json").write_text(
        json.dumps({"balanced": balanced}), encoding="utf-8"
    )
    batch = tmp_path / "landing" / "policy_period" / "renewal_year=2015" / "renewal_month=11"
    batch.mkdir(parents=True)
    (batch / "_batch.json").write_text("{}", encoding="utf-8")


def test_preflight_passes_with_landed_files_and_schemas(tmp_path):
    _land(tmp_path)
    assert tasks.run_stage("preflight", _settings(tmp_path), _Spark(ALL_SCHEMAS)) == {
        "preflight": "ok",
        "landing_dir": str(tmp_path / "landing"),
        "exact_date_mask": "not installed",
    }


def test_preflight_passes_when_the_job_identity_is_authorized_by_the_mask(tmp_path):
    _land(tmp_path)
    spark = _Spark(ALL_SCHEMAS, mask="authorized")
    out = tasks.run_stage("preflight", _settings(tmp_path), spark)
    assert out["exact_date_mask"] == "authorized"
    assert spark.queries == ["SELECT workspace.governance.mask_exact_date(DATE'2000-01-01') AS v"]


def test_preflight_fails_when_the_mask_hides_dates_from_the_job_identity(tmp_path):
    """Silver would otherwise derive NULL ages silently from masked dates."""
    _land(tmp_path)
    with pytest.raises(tasks.StageFailed, match="not authorized by workspace.governance"):
        tasks.run_stage("preflight", _settings(tmp_path), _Spark(ALL_SCHEMAS, mask="denied"))


def test_preflight_lists_every_problem(tmp_path):
    _land(tmp_path, balanced=False)
    with pytest.raises(tasks.StageFailed) as exc:
        tasks.run_stage("preflight", _settings(tmp_path), _Spark(ALL_SCHEMAS - {"workspace.gold"}))
    assert "not balanced" in str(exc.value) and "workspace.gold does not exist" in str(exc.value)


def test_preflight_fails_before_upload(tmp_path):
    with pytest.raises(tasks.StageFailed, match="upload the landed files first"):
        tasks.run_stage("preflight", _settings(tmp_path), _Spark(ALL_SCHEMAS))


def test_unbalanced_stage_raises(monkeypatch, tmp_path):
    import claims_lakehouse.silver.run as silver_run

    monkeypatch.setattr(silver_run, "run", lambda settings, spark: {"summary": {"balanced": False}})
    with pytest.raises(tasks.StageFailed, match="silver reconciliation is not balanced"):
        tasks.run_stage("silver", _settings(tmp_path), spark=object())
    report = {"summary": {"balanced": True}, "run": {"batches_processed_this_run": ["b1"]}}
    monkeypatch.setattr(silver_run, "run", lambda settings, spark: report)
    out = tasks.run_stage("silver", _settings(tmp_path), spark=object())
    assert out["silver"] == "balanced" and out["this_run"] == {"batches_processed": 1}


def test_this_run_is_zero_on_an_idempotent_rerun():
    assert tasks.this_run("bronze", {"runs": [{"status": "skipped_already_in_bronze"}]}) == {
        "files_ingested": 0
    }
    assert tasks.this_run("silver", {"run": {"batches_processed_this_run": []}}) == {
        "batches_processed": 0
    }


# --- real data: the reports of the validated local run pass the same checks -------------

LOCAL_CONTROL = ROOT / "data" / "lakehouse" / "_control"


@pytest.mark.realdata
@pytest.mark.skipif(
    not all((LOCAL_CONTROL / n).is_file() for n in tasks.REPORTS.values()),
    reason="real data not downloaded (no local stage reports)",
)
def test_local_real_data_reports_pass_the_verify_checks():
    checks = tasks.cross_layer_checks(tasks.load_reports(LOCAL_CONTROL))
    assert all(c["ok"] for c in checks), [c for c in checks if not c["ok"]]
