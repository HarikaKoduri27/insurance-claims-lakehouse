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
