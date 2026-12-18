# Interview notes

Short explanations of each step, with the evidence behind them.

## Step 4: date-partitioned landing and renewal-month replay

**What it is, stated accurately.** A deterministic replay of historical real records.
The source is one static file, so this is **not** a production CDC feed. Replaying it
month by month reproduces the incremental arrival pattern a real feed would have, so
the downstream incremental logic can be built and tested against it.

**Why renewal-month batches.** Every row is one annual policy period, and its natural
event time is the renewal date (`Date_last_renewal`). Grouping by renewal month gives
37 chronological batches (Nov 2015 – Nov 2018) of roughly 2,000–4,000 rows each. That
is small enough to be a realistic increment and aligned with how a policy system
produces renewals. It is also the dimension the analysis needs, because maturity,
exposure and the time-based ML split all depend on the renewal date.

**How partitioning supports incremental processing.** Each batch lands in
`renewal_year=YYYY/renewal_month=MM/`. A new month is a new folder, so a downstream
reader (Auto Loader on Databricks, a checkpointed file stream locally) only picks up
folders it has not seen. Queries that filter on period can skip whole folders.
`--through 2016-06` followed by a full run shows the increment: the first eight months
report `already_landed` and only the new months are written.

**How idempotency works.**
- `batch_id = pp-<YYYYMM>-<first 12 chars of the source SHA-256>`: the same source and
  month always give the same id.
- If a partition already holds that `batch_id`, the run re-hashes the landed files
  against the recorded checksums and skips the batch. A tampered file stops the run.
- If the partition holds a different `batch_id` (the source changed), the run refuses
  unless `--replace` is given. It never silently mixes two versions.
- Files are written to a temporary name and renamed into place. `_batch.json` is written
  last, so a crash mid-batch leaves no "complete" marker and the next run redoes it.
- Evidence: rerunning batch 2016-01 left its line count (2,336), checksum, ledger size
  and `ingested_at` unchanged.

**How quarantine and reconciliation protect quality.**
- Rows are never dropped. Each one ends up in exactly one place: landed, quarantined
  (readable but fails a business rule, kept with reason codes and its original line
  number), or rejected (unreadable). Structural gaps that are a property of motorbikes
  (no power or fuel value) are documented, not quarantined.
- Every batch records source, landed and quarantined counts, reason counts, and
  duplicates. The run summary checks source = landed + quarantined + rejected:
  105,555 = 105,457 + 98 + 0.
- Landed lines are byte-identical to the source, and a test proves the landed and
  quarantined lines together are exactly the source lines.

**Why real records in production and synthetic only in tests.** The project's metrics
are only meaningful if every business record is real. But some behaviours the pipeline
must handle never occur in this source: rejected rows, out-of-order batches, later CDC
deletes. Those are tested with small hand-labelled synthetic fixtures. The code enforces
the separation: it refuses to land fixture files as `source`, and refuses synthetic
origin for anything outside `tests/fixtures/`.

## Step 5: Bronze (incremental Delta ingestion)

**In one sentence.** Each landed batch becomes rows of a Delta table exactly once, with
every source value kept as the original string and every row traceable to its file,
line and batch. A rerun, a duplicate delivery or a lost checkpoint changes nothing.

**Incremental ingestion and checkpoints.** The job is a stream with
`trigger(availableNow=True)`: it processes every file that is new since the last run,
then stops. Locally the source is Spark's file stream. On Databricks it is Auto Loader.
The checkpoint stores which files were processed, so the next run only sees new ones. It
is not "real-time": landing replays historical files, and the stream is used for its
bookkeeping.

**Why the checkpoint is not the only guard.** Checkpoints can be lost or reset, and a
crash can happen after the Delta commit but before the checkpoint is saved. So before
writing, the job asks the table itself whether the `batch_id` is already committed. It
checks the rows, plus the commit log's `userMetadata` for batches with 0 rows. Each write
also carries Delta's transaction id (`txnAppId`), so Delta drops a repeated commit.
Tests delete the checkpoints, simulate a crash mid-run and redeliver a batch under a new
file name. The row count never changes.

**Delta Lake.** The tables are ACID: an append is all or nothing, readers never see half a
batch, and history shows each commit with its `batch_id`. Locally they are Delta OSS
folders named `claims.bronze.<table>` by convention. On Databricks the same names are
Unity Catalog tables.

**Audit columns.** `ingested_at`, `source_file`, `batch_id` and `record_origin` on every
row, plus the landed file and line number. Any Bronze value can be traced to a line of the
original CSV. `record_origin` lets the code refuse to mix synthetic test rows with real
ones.

**Exact strings and `NA`.** Bronze does no typing. `NA` stays `"NA"` and an empty field
stays `""`. Converting either to null is a Silver rule, written once and tested. A
malformed line is kept in `_rescued_data` instead of being dropped.

**Schema evolution.** A new column is added (old rows read null) and logged with the batch
that introduced it. A missing or renamed column stops the run, because guessing a rename
would corrupt history.

**Reconciliation.** After each run the tables are recounted and compared with landing,
per batch and overall: source = Bronze + quarantine + rejected. The 98 quarantined rows
are not lost. They sit in their own Bronze table with reason codes.

**Local vs. Databricks.** Same per-file code. Only the stream source (file stream vs.
Auto Loader) and table naming (path vs. Unity Catalog) differ. The Databricks path is
written but has not yet been run on Databricks, and is not claimed as done.

**Something that went wrong.** The first CI run failed two tests. Months where every row
was quarantined produce an empty batch, and after a lost checkpoint the table had no
rows to prove it was done. The fix records the `batch_id` in the Delta commit itself.

## Step 6: Silver (typing, CDC MERGE, SCD2, exposure, leakage-safe lags)

**SQL-first.** Every transformation is a `.sql` file, linted with SQLFluff. Python only
runs them in order, fills in table names (Delta paths locally, Unity Catalog names on
Databricks) and writes the reconciliation. A reviewer can read the business rules
without reading Python.

**Parsing.** `NA` and empty strings become null in one explicit expression. Dates must
match `DD/MM/YYYY` exactly. Amounts must have at most two decimals. Unknown codes are not
guessed. A bad value becomes null and its column name is recorded on the row. A bad key
sends the row to a parse-error table. Nothing is dropped silently.

**CDC MERGE.** Key: contract + period start. The newest landed version wins, so an old
file replayed later cannot overwrite a correction. A hash of the row's values guards the
update: rerunning changes nothing, not even the update timestamp. The batch log is
written last, so a crash simply means "run again".

**Why re-derive whole contracts.** Lagged features ("claims in earlier periods") depend on
other rows. If January's period arrives after February's, February's lag must change.
Silver re-derives every period of each contract touched by the new batches, then
MERGEs. It stays incremental (only affected contracts) and correct under late data.

**SCD Type 2.** A new version starts when premium, policies in force or lapse count
change, or after a coverage gap. A version ends at its last covered day, so a gap stays
a visible hole with its length recorded instead of being bridged. The surrogate key is a
hash of contract + start date, so reruns keep the same keys. On this data the premium
changes at almost every renewal, so there is nearly one version per period. That is what
the data says.

**Exposure and maturity.** Exposure stops at the earliest of: period end, a lapse inside
the period, or the 2018-12-31 cut-off. It is zero when the contract lapsed exactly at
renewal or before the period began. All 2018 periods are immature because their claims were still developing when
the data was extracted.

**A data finding I did not paper over.** 404 contracts have a lapse date *before* their
last period started. The first exposure rule gave them a full year of exposure. I kept
the rule, flagged the rows, counted them and raised it for a decision instead of quietly
changing the definition. The owner decided on zero exposure: no cover was in force, so
there was no time at risk. The rows, their premium and their claim cost all stay. Only
the metric populations exclude them, and the sensitivity table shows each choice side
by side.

**Leakage, proven by a test.** Lag windows end one row before the current period. The
test runs the production SQL on random contracts, then rewrites and adds *future*
periods. No earlier period's lag feature may move. Snapshot columns
(`N_claims_history`, `Seniority`, `Payment`, …) never leave Bronze, and the feature
allow-list lives in code with a reason for every exclusion.

**Privacy.** Exact birth and licence dates live in one restricted table. The main Silver
table has only whole-year ages, and Gold will get bands only. The Unity Catalog masks are
planned and not configured, and I say so.

## Step 7: Gold (star schema, suppressed marts, API view contract)

**Star schema.** One fact at the policy-period grain and seven dimensions. The contract
dimension is SCD Type 2: each period joins to the version whose date range contains its
start. Before anything is written, a guard query proves the join neither drops nor
duplicates a period: the fact must have exactly as many rows as Silver.

**Metric populations, not deletions.** The headline claims ratio and frequency exclude the
two zero-exposure groups (lapsed at renewal, lapsed before the period began). Their
premium and claim cost are still published in their own columns, and the sensitivity
mart shows every approved population side by side. Mature and immature periods are never
mixed in one number.

**Small-group suppression that actually holds.** Hiding a group under 10 contracts is
easy. The hard part is that "total minus the published rows" gives it back. So:
- every published number comes from one cell model;
- when a cell is hidden, the next-smallest cells in the same partition are hidden too;
- populations are published only when all their parts are;
- before any mart is written, a linear-algebra check (is this hidden cell in the span
  of what is published?) proves no hidden cell can be recomputed. If one could be, the
  run stops.

The tests use a 9-contract group (hidden), an 11-contract group (hidden as a
complement) and an exactly-10-contract group (published), and run the subtraction attack.

**API without a server.** The API-ready view is a documented contract: fields, types,
grain, refresh and suppression behaviour. It is a union of mart rows, so it cannot
reveal anything the marts hide. Building and deploying the server is a later step, and I
don't claim it.

**Idempotency, with evidence.** Gold is recomputed from Silver every run, but every table
is written with a hash-guarded MERGE. The second run's Delta commits show zero rows
inserted, updated or deleted.

## Step 8: End-to-end reconciliation

**One report, generated, not typed.** `python -m claims_lakehouse.reconcile build` runs the
whole pipeline from the checksum-verified raw files in an empty directory, runs it again,
and writes an aggregate-only JSON. The tables in `docs/reconciliation.md` are rendered
from that JSON, and a test fails if they drift apart. A real-data test rebuilds the
evidence from scratch and checks that it reproduces the committed file, so the numbers
are reproducible rather than asserted.

**Why counts differ between stages.** There are three different kinds of difference, and
I keep them apart:
- *Row-level quality rejections:* the 98 quarantined periods, which break a date rule.
  They are not dropped: they sit in quarantine files and a Bronze quarantine table with
  reason codes, and source = landed + quarantined holds for rows *and* euros.
- *Curation:* the 132 exact duplicate rows of the claim-type sample are removed in Silver,
  with the multiplicity kept in a column. The sample is a separate dataset that never
  touches the fact.
- *Metric populations and privacy:* the headline claims ratio excludes zero-exposure
  periods, and Gold suppresses small groups. Neither removes a row: the fact still equals
  Silver, and the excluded or hidden values are still counted in every cross-foot.

**Money is preserved.** Premium and claim cost are summed at every stage, from the raw
strings in the source file to the Gold fact. Source euros = Gold fact euros + quarantined
euros. The headline, lapsed-at-renewal and lapse-before-period populations add up to all
periods. The 404 periods that lapsed before they began keep their premium even though
their exposure is zero.

**Idempotency, measured rather than claimed.** The rerun in the evidence build shows:
- landing: every batch already landed, every file byte-identical;
- Bronze: no file ingested, Delta table versions unchanged;
- Silver: no batch merged, 0 rows changed;
- Gold: 0 rows inserted, updated or deleted, from the Delta history.

**SCD2 integrity.** A separate SQL check looks for overlapping version ranges, contracts
without exactly one current version, and fact rows that match zero or several versions.
All three counts must be zero.

**Leakage and privacy.** The `prior_*` features are recomputed with an independent
self-join over strictly earlier periods and must match the window-function values on
every row. Exact birth and licence dates exist only in the restricted schema. Gold has
bands, no dates and no ages. Small groups are suppressed and audited before publishing.

**Honest boundaries.** Unity Catalog access control, Auto Loader on Databricks and the
deployed job are marked NOT IMPLEMENTED in the gate table. They need a workspace, and I
have not configured or tested them.

## Step 9: ML (frequency, severity, expected cost) with local MLflow

**Lead with the caveat.** The most important result of this step is a data finding, not a
score. In this source a period after a claim-free period almost never has a claim (1.5%),
while a period after three or more claims usually does (66%). The features built from
earlier periods are timing-valid, but a model using them is not showing ordinary pricing
skill, so I don't quote its ranking numbers as a headline. I stopped, reported it, and
the approved response was: keep the approved features, add an ablation, split every
metric by first- and later-observed periods, and rewrite the drift entry.

**What "ordinary" looks like here.** Without the prior-period features, the frequency
model improves Poisson deviance by about 5% over a single portfolio rate (1.556 vs 1.630),
and both severity models are no better than the average cost per claim. I say that
plainly instead of dressing it up.

**Leakage, tested end to end.** Two synthetic sources differ only in future outcomes and
in end-of-data snapshot columns. Both go through landing, Bronze, Silver, the model frame
and training. Every earlier period's features and targets, the selection and every
model's predictions must be identical. The allow-list is also enforced in code on every
matrix, and the model frame SQL never selects a snapshot or exact-date column.

**Honest model selection.** The rule was fixed before any test result: the challenger
wins only on lower validation deviance (Jan–Jun 2017, inside the training window). The
full-feature GBM lost on validation but did better on test; the GLM stays selected and
both are reported. Switching would have used the test set to choose.

**Exposure.** A Poisson rate target with exposure as sample weight is the same estimator
as a count model with a log-exposure offset; a unit test checks that with no usable
features the fitted rate is total claims over total exposure. Severity uses only periods
with claims, weighted by claim count; zero-claim periods count through frequency.

**Drift, measured not guessed.** The 2016→2017 frequency fall (0.809 → 0.441) is about 83%
a mix effect: the data starts in November 2015, so 2016 is 90% first-observed periods and
2017 only 33%. The shift-share parts add up exactly. Why later periods claim so much less
is unknown, and the drift log says so.

**Reconciles with Step 8.** Train + test = 58,940 periods and 57,496.33 exposure-years,
exactly the mature headline population of the reconciliation evidence; a real-data test
pins it. The ML tables sit outside the Gold rebuild, so the committed evidence still
reproduces.

**MLflow, locally.** SQLite tracking and registry, ten child runs (five models × two
feature sets), artifacts for metrics, calibration, segments, strata and drift, and
`selected` aliases tested by loading each model and comparing predictions. One gotcha:
MLflow 3 stores scikit-learn models with skops, which refuses types it is not told to
trust; I list the exact types, and note that this is safe only for files the job wrote
itself.

**Review queue, not a decision.** Top expected-cost decile per cohort, with the 2018
cohort flagged immature. Row-level tables hold no personal attributes; the segment
summary uses the same suppression rule as Gold. Given the caveat, the queue mostly ranks
by recent claim history, and I'd say so to anyone using it.

## Step 10: Recording the full Docker validation

**Two kinds of green.** CI runs on every push but cannot see the real data, so it skips the
26 real-data tests. The full Docker run mounts the downloaded, checksum-verified data and runs
everything: 267 passed, 0 skipped, in just under an hour. I keep both in
[`docs/test_validation.md`](test_validation.md) with the exact command, and I never quote the
CI count as if it covered the real data.

## Step 11: Databricks deployment, prepared but not run

**What is ready.** An Asset Bundle for Free Edition: a Lakeflow Job `preflight → bronze →
silver → gold → verify` of serverless Python wheel tasks, all calling one console script that
wraps the same stage runners I tested locally. A stage whose reconciliation is not balanced
raises, so the job stops instead of carrying bad data forward. `verify` re-checks the layers
against each other: rows, money to the cent, zero-exposure rows, quarantine, the disclosure audit.

**What I checked first.** Free Edition limits from the official docs: serverless only, at most
5 concurrent tasks, a default `workspace` catalog, `availableNow` as the only sensible Auto
Loader trigger. The design fitted without changes; only the catalog default moved to
`workspace` because creating catalogs is not documented for Free Edition.

**What I did not claim.** The CLI is not installed and `bundle validate` needs a workspace
login, so validation is offline only: YAML structure, wiring, names shared by the bundle, SQL
and code, and a wheel build. I listed eight concrete serverless risks (for example, Bronze's
`foreachBatch` captures the outer Spark session, which Spark Connect may not allow) instead of
guessing, and left ML out of the job because its MLflow logging is local-only.

**What the first real run taught me.** Bronze failed on Databricks only, in the quarantine
stream: serverless runs `foreachBatch` in a separate process that gets a pickled copy of the
table object, so an `is` identity check was always false there. My first guess (a file-access
sandbox) was wrong; I removed those workarounds once a clearer error message showed the real
path being used, fixed it with `==`, and added a test with a pickled copy that fails on the
old code. Then the run matched the local Docker numbers exactly, and a rerun wrote nothing.

## Step 12: Unity Catalog governance

**What I did.** A column mask on the exact birth and licence dates in the restricted table,
governed tags that classify every table (restricted / internal / published) and every
personal-data column, comments everywhere, and a grant template that exposes only the six
suppressed Gold marts. All of it is ordered SQL run by a small runner, rerunnable, with
offline tests that tie the classification to the tables the pipeline really creates.

**What I checked first.** Free Edition has one user. Unity Catalog refuses grants to the
workspace system groups, and there are no other groups or service principals. So I did not
invent a `pii_reader` group: the mask uses `admins`, which holds the job identity, and the
grants stay a template. The runner refuses system groups and account-wide principals so
nobody applies an unsafe or impossible grant by accident.

**Executed, inspected, enforced.** A successful `GRANT` or `REVOKE` proves nothing; my first
attempt even showed `REVOKE`s "succeeding" while every `GRANT` failed. I report three
separate things: statements that ran, configuration read back from `information_schema` and
the permissions API, and query results that show a control working. For the mask, the owner
sees all 53,450 dates, and a deny-all mask on a synthetic table returns NULL even to the
owner, so masks are enforced for admins too.

**What I did not claim.** I could not test a non-member, because there is no second user,
and I say so. Bronze and the raw files still hold exact dates, protected only by ownership,
and admins can remove masks. Lineage shows no exact-date column feeding Gold, and the job's
preflight now fails if its identity would be masked, so masks cannot silently turn Silver
ages into NULLs.

## Step 13: Databricks AI/BI dashboard

**Architecture.** Six SQL datasets in `sql/dashboard/`, one per file, linted like the rest
of the SQL. A small builder turns them into the exported `.lvdash.json`, and the Asset Bundle
deploys it next to the job. A test fails if the committed definition is not the build of the
SQL, so the queries I review are the queries that run.

**Gold only.** The datasets read the four published marts and nothing else: no fact, no
Silver, no restricted table. A test parses every `FROM` and checks the sources against the
governance classification. The dashboard is published with embedded credentials off, so a
viewer queries with their own Unity Catalog access, not mine.

**Metrics.** I reused the documented definitions instead of inventing new ones:
- claims ratio = cost / premium (not a loss ratio, because the premium includes taxes and
  expenses);
- frequency = claims / exposure-years;
- severity = cost / claims.

The KPI counts policy periods, not contracts, because Gold publishes distinct contracts per
cell only, and adding them up would double count renewals. Retention by segment uses the
lapse mart's own definition on the segment mart's columns. In-period lapse isn't published
by segment, so I don't show it there.

**Maturity.** The headline KPIs come from the mature, headline-population row of the
sensitivity mart, so no 2018 renewal can leak in. Immature months appear in grey with a note
on every page that their claims are still developing. The validator checks that mature plus
immature adds up to the all-period headline.

**Suppression.** Gold already hides small groups and their complements. The dashboard must
not undo that: tiles plot published rows without re-aggregating them, nothing turns NULL
into 0, and the one query that sums months returns NULL for a group if any month in it is
hidden. Two 2018 months have a suppressed lapse split; they show as gaps, not zeros.

**What I did not claim.** I validated through the API and the warehouse: the deployed
definition equals the repository, every dataset runs, and the KPIs reconcile. I had no
browser, so I have not seen the rendered dashboard and took no screenshots. The first deploy
taught me that Lakeview joins text lines without separators, which I found by reading the
definition back.
