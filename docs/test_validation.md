# Test validation

Two test environments, with different purposes. Neither is a Databricks run.

| | GitHub Actions CI | Docker, real data mounted |
|---|---|---|
| Where | `ubuntu-latest` runner, on every push to `main` | The pinned [Docker image](../Dockerfile) on a laptop |
| Data | Synthetic fixtures only (`tests/fixtures/synthetic/`) | Synthetic fixtures **and** the downloaded source data, SHA-256 verified |
| Real-data tests | **Skipped** (26 tests, reason "real data not downloaded") | **Run** (all 26) |
| Spark / Delta tests | Run, mandatory (`REQUIRE_SPARK=1`) | Run, mandatory (`REQUIRE_SPARK=1`) |
| When | Automatically | Manually, at the end of a step |

The raw data is never committed and is not available to CI
([privacy review](data_privacy_review.md), [DD-018](design_decisions.md#dd-018--where-spark-runs-ci-and-docker-not-the-windows-host)),
so CI cannot validate real-data behaviour. That is what the Docker run is for.

## Latest full Docker run (end of step 9)

| Item | Value |
|---|---|
| Date | 2026-12-17 (suite start 21:07 UTC) |
| Code | Commit `9d31541`. The image was built from the working tree, which differed from the later commit `0dffce3` only in `README.md` and `docs/interview_notes.md`, so the code tested is identical to `0dffce3` |
| Image | `claims-lakehouse`: Python 3.12, Java 17, PySpark 4.3.0, delta-spark 4.5.0, scikit-learn 1.10.0, MLflow 3.18.2; Docker Desktop with 8 GB memory |
| Data | `data/` bind-mounted from the host (downloaded and verified by `scripts/download_data.py`), not copied into the image (`.dockerignore` excludes `data/`) |
| Runtime | **59 min 58 s** (3,598.38 s) |
| Result | **267 passed, 0 failed, 0 skipped**, 0 errors |
| Warnings | 14, all from third-party libraries (below); none from project code |

Exact commands, from Git Bash on Windows in the repository root:

```bash
docker build -q -t claims-lakehouse .
W=$(pwd -W)
MSYS_NO_PATHCONV=1 docker run --rm -v "$W/data:/app/data" claims-lakehouse \
  pytest -q -rs -p no:cacheprovider --junitxml=data/evidence/pytest-docker.xml
```

The equivalent in PowerShell:

```powershell
docker build -q -t claims-lakehouse .
docker run --rm -v "${PWD}/data:/app/data" claims-lakehouse pytest -q -rs -p no:cacheprovider --junitxml=data/evidence/pytest-docker.xml
```

`-p no:cacheprovider` stops pytest writing a cache into the image's working directory.
The JUnit file is written into the mounted `data/evidence/`, which is git-ignored.

### Real-data tests that ran

All 26 tests marked `realdata` ran; none were skipped. The JUnit file lists them:

| File | Tests | What they check on the real data |
|---|---|---|
| `tests/test_landing_realdata.py` | 4 | Renewal-month landing, ledger, idempotent rerun |
| `tests/test_bronze_realdata.py` | 3 | Bronze counts, quarantine, batch balance, rerun ingests nothing |
| `tests/test_silver_realdata.py` | 6 | Silver CDC counts, DD-022 exposure, reconciliation, rerun no-op |
| `tests/test_gold_realdata.py` | 5 | Gold rebuild, suppression and disclosure audit, rerun commits nothing |
| `tests/test_reconcile_realdata.py` | 3 | Rebuilds the end-to-end evidence and checks it matches the committed file |
| `tests/test_ml_realdata.py` | 5 | ML populations tie to step 8, ablation and strata, metrics vs baselines, queue suppression, registry |

The other 241 tests are the same ones CI runs.

### Warnings

All 14 come from installed libraries, not from code in this repository:

- **PySpark with pandas 3:** `FutureWarning: PySpark does not yet fully support pandas >= 3.0.0`
  (from `pyspark/testing/utils.py` and `pyspark/sql/pandas/conversion.py`), and pandas
  `Pandas4Warning: The copy keyword is deprecated`, raised inside `pyspark/sql/pandas/types.py`.
- **SQLAlchemy via MLflow:** `SADeprecationWarning: The noload loader strategy is deprecated`,
  raised inside MLflow's SQLite tracking store.

Step 11 added `tests/test_databricks_bundle.py`: 35 offline tests that run in CI, and one
real-data test that checks the reports of the validated local run pass the job's `verify`
checks. That test passed locally against the existing reports; the Docker suite was not
rerun for step 11 because no pipeline code changed.

## Latest CI run

https://github.com/HarikaKoduri27/insurance-claims-lakehouse/actions/runs/50373524259 on
`b479abb` (step 12, governance): success, **300 passed, 27 skipped** (all 27 are the real-data
tests); the test step took 14 min 33 s; Ruff and SQLFluff passed. This run predates step 13
and does not validate the dashboard code; the CI run for the step 13 commit is recorded in
the commit's GitHub Actions history.

Earlier runs: step 11 after the Databricks run,
https://github.com/HarikaKoduri27/insurance-claims-lakehouse/actions/runs/50364287181 on
`d209415`, 277 passed and 27 skipped (14 min 18 s); step 11 before the Databricks run,
https://github.com/HarikaKoduri27/insurance-claims-lakehouse/actions/runs/50341553267 on
`6612466`, 276 passed and 27 skipped (12 min 53 s); step 10,
https://github.com/HarikaKoduri27/insurance-claims-lakehouse/actions/runs/50338500699 on
`9ed727b`, 241 passed and 26 skipped; and the run for the code tested in Docker,
https://github.com/HarikaKoduri27/insurance-claims-lakehouse/actions/runs/50169294109 on
`0dffce3`, had the same result. Ruff and SQLFluff run in the same job, before the tests.

The separate manual workflow `realdata.yml` would download the source on a runner, but
Mendeley returns HTTP 403 to GitHub-hosted runners, so real-data validation is done in Docker only.

## Databricks Free Edition run (2026-12-18)

A third environment, separate from both runs above: the Lakeflow Job on a Databricks Free
Edition workspace (serverless compute, environment version 5), on the same landed files
uploaded to a Unity Catalog Volume. Full evidence is in
[the deployment guide](databricks_deployment.md#first-workspace-run-2026-12-18).

| | Result |
|---|---|
| Load run (`423460480567312`) | Succeeded in 9.0 min; `verify` 10/10 |
| Counts and totals | Equal to the Docker real-data run: 105,457 Bronze / Silver / Gold fact rows, 98 quarantined, €33,318,874.23 premium, €16,186,963.79 claims cost, 41,610 claims, 14,835 zero-exposure rows |
| Idempotent rerun (`862867516314398`) | Succeeded in 3.9 min; 0 Silver batches, 0 Gold rows changed, no Bronze commit |
| After step 12 governance (`551628973619268`) | Succeeded in 4.9 min with the column mask in place; `preflight` confirmed the job identity is authorized; 0 Silver batches, 0 Gold rows changed, `verify` 10/10 |
| Earlier attempts | Runs 1 to 4 failed in `bronze` on a Databricks-only bug, fixed in [DD-032](design_decisions.md#dd-032--bronze-table-checks-compare-by-value-each-deployed-wheel-gets-a-unique-version) |

Not covered on Databricks: ML, the step 8 two-rebuild reconciliation, dashboards.

## Step 12 governance checks

Step 12 added `tests/test_databricks_governance.py` (offline, run in CI) and preflight tests
in `tests/test_databricks_bundle.py`. They check the governance SQL and runner, not the
workspace: every pipeline table is classified, published-only grants, no broad privileges,
no hard-coded principals, masks on both exact-date columns, no data values in metadata,
unsafe principals refused. In-workspace results (executed vs inspected vs enforced, and
the fact that enforcement was only tested as the owner) are in
[governance](governance.md#observed-results-2026-12-18).

## Step 13 dashboard checks

`tests/test_databricks_dashboard.py` (offline, run in CI) checks the dashboard SQL and the
exported definition: Gold-only sources, metric formulas, mature-only KPIs, grey immature
series, no zero-filling or re-aggregation of suppressed values, no identifier or date
columns, and that the committed definition is the build of the SQL. The deployed dashboard
was validated live with `python -m claims_lakehouse.databricks.dashboard validate`: all 6
datasets executed and reconciled. Rendering was not checked visually
([dashboard](dashboard.md#validation)).
