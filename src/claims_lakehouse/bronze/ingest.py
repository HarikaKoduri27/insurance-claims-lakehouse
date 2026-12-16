"""Bronze ingestion: landing files -> Delta tables, incrementally and idempotently.

The local runner and the Databricks runner differ only in the stream *source*:

* local (Delta OSS): Spark Structured Streaming file source,
  ``spark.readStream.format("binaryFile")``;
* Databricks: Auto Loader, ``spark.readStream.format("cloudFiles")`` (``autoloader.py``).

Both run with ``trigger(availableNow=True)`` (process every new file, then stop) and a
streaming checkpoint that records which files were already processed. Both hand each
micro-batch to the same ``handle_microbatch`` function below.

This is NOT a live streaming source. Landing is a deterministic replay of historical
files (step 4); the stream only provides file discovery and progress tracking.

Idempotency has three layers:
  1. the streaming checkpoint: a processed file is not offered again;
  2. the Bronze checkpoint plus the table itself: a batch_id already in the Delta table
     is skipped, even if the streaming checkpoint was lost and every file is offered
     again;
  3. the Delta transaction id: each write carries ``txnAppId=<table>:<batch_id>``, so a
     repeated commit is skipped by Delta itself.
"""

from __future__ import annotations

import csv
import json
import os
from pathlib import Path
from urllib.parse import unquote, urlparse

from claims_lakehouse.bronze import plan
from claims_lakehouse.bronze.plan import (
    CLAIM_TYPE_SAMPLE_RAW,
    POLICY_PERIOD_QUARANTINE,
    POLICY_PERIOD_RAW,
    TABLES,
    BronzeTable,
    Checkpoint,
    IngestTask,
)
from claims_lakehouse.bronze.spark_io import Target, existing_state, now_utc, parse_binary
from claims_lakehouse.config import Settings

# (table, glob of its data files below the landing root)
STREAMS = (
    (POLICY_PERIOD_RAW, "policy_period/*/*/part-*.csv"),
    (POLICY_PERIOD_QUARANTINE, "quarantine/policy_period/*/*/quarantine-*.csv"),
    (CLAIM_TYPE_SAMPLE_RAW, "claim_type_sample/*/part-*.csv"),
)


def path_from_uri(uri: str) -> Path:
    """file:/x, file:///x, dbfs:/Volumes/x -> filesystem path."""
    parsed = urlparse(uri)
    path = unquote(parsed.path) if parsed.scheme and len(parsed.scheme) > 1 else uri
    if len(path) > 2 and path[0] == "/" and path[2] == ":":  # /C:/... on Windows
        path = path[1:]
    return Path(path)


def task_for_file(table: BronzeTable, landing_root: Path, file_path: Path) -> IngestTask:
    """Build the IngestTask for one landed data file from its batch metadata."""
    if table is POLICY_PERIOD_QUARANTINE:
        year_dir, month_dir = file_path.parent.parent.name, file_path.parent.name
        meta_path = landing_root / "policy_period" / year_dir / month_dir / "_batch.json"
    else:
        meta_path = file_path.parent / "_batch.json"
    if not meta_path.is_file():
        raise plan.IntegrityError(f"{file_path}: no _batch.json (landing batch incomplete)")
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    if table is POLICY_PERIOD_QUARANTINE:
        sha, rows = meta["quarantine_sha256"], meta["quarantined_rows"]
    else:
        sha, rows = meta["landed_sha256"], meta["landed_rows"]
    return IngestTask(
        table=table,
        batch_id=meta["batch_id"],
        file=file_path,
        expected_sha256=sha,
        expected_rows=rows,
        meta=meta,
        landing_file=file_path.relative_to(landing_root).as_posix(),
    )


def handle_microbatch(spark, settings: Settings, table: BronzeTable, landing_root: Path,
                      batch_df, epoch_id: int, log: list | None = None) -> None:  # fmt: skip
    """foreachBatch body: ingest each file of the micro-batch once, in period order."""
    from pyspark.sql import functions as F

    target = Target.for_table(settings, table)
    cp = Checkpoint.load(settings.checkpoint_dir, table)
    uris = sorted(r["path"] for r in batch_df.select("path").distinct().collect())
    tasks = sorted(
        ((task_for_file(table, landing_root, path_from_uri(u)), u) for u in uris),
        key=lambda tu: tu[0].period or (0, 0),
    )
    ingested_at = now_utc()
    for task, uri in tasks:
        current_cols, counts, origins = existing_state(spark, target)
        if task.batch_id in counts:
            if task.batch_id not in cp.entries:  # committed, but checkpoint lost
                c = counts[task.batch_id]
                cp.record(task, c["rows"], c["rescued_rows"], status="recovered")
                cp.save()
            _log(log, table, task, cp.entries[task.batch_id], "skipped_already_in_bronze", epoch_id)
            continue
        plan.check_conflicts(task, cp)
        plan.verify_file(task)
        if origins and origins != {task.meta["record_origin"]}:
            raise plan.BronzeError(
                f"{table.name}: holds {sorted(origins)} records; refusing to mix in "
                f"{task.meta['record_origin']!r} records from {task.batch_id}"
            )
        header = plan.read_header(task.file)
        decision = plan.schema_gate(table, current_cols, header)

        df = parse_binary(batch_df.where(F.col("path") == uri), header, task, ingested_at)
        df = df.cache()
        rows = df.count()
        rescued = df.where(F.col("_rescued_data").isNotNull()).count()
        if rows != task.expected_rows:
            df.unpersist()
            raise plan.IntegrityError(
                f"{task.batch_id}: parsed {rows} rows, landing metadata says {task.expected_rows}"
            )
        target.append(
            df,
            f"{table.name}:{task.batch_id}",
            merge_schema=decision.evolves,
            batch_id=task.batch_id,
        )
        df.unpersist()

        if decision.evolves:
            cp.schema_log.append(
                {
                    "batch_id": task.batch_id,
                    "added_columns": list(decision.new_columns),
                    "at": ingested_at.isoformat(timespec="seconds"),
                }
            )
        entry = cp.record(task, rows, rescued, status="ingested")
        cp.save()  # after the Delta commit; a crash in between is recovered next run
        _log(log, table, task, entry, "ingested", epoch_id)


def _log(log, table, task, entry, status, epoch_id) -> None:
    if log is not None:
        log.append(
            {
                "table": table.name,
                "batch_id": task.batch_id,
                "period": entry.get("period"),
                "rows": entry["rows"],
                "rescued_rows": entry["rescued_rows"],
                "out_of_order": entry["out_of_order"],
                "arrival_seq": entry["arrival_seq"],
                "status": status,
                "stream_epoch": epoch_id,
            }
        )


def run_streams(spark, settings: Settings, source_format: str, landing_uri: str,
                landing_root: Path, checkpoint_uri: str) -> list[dict]:  # fmt: skip
    """One availableNow stream per Bronze table; returns a log of what was done."""
    log: list[dict] = []
    for table, glob in STREAMS:
        reader = spark.readStream.format(source_format)
        if source_format == "cloudFiles":
            reader = reader.option("cloudFiles.format", "binaryFile")
        else:
            reader = reader.schema("path string, modificationTime timestamp, "
                                   "length long, content binary")  # fmt: skip
        stream = reader.load(f"{landing_uri}/{glob}")
        query = (
            stream.writeStream.foreachBatch(
                lambda df, epoch, t=table: handle_microbatch(
                    spark, settings, t, landing_root, df, epoch, log
                )
            )
            .option("checkpointLocation", f"{checkpoint_uri}/stream/{table.name}")
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
    return log


def run(settings: Settings, spark=None) -> dict:
    """Local runner (Delta OSS + Spark file stream)."""
    from claims_lakehouse.bronze.spark_io import get_spark

    if settings.run_target != "local":
        raise plan.BronzeError("ingest.run is the local runner; use autoloader.py on Databricks")
    spark = spark or get_spark(settings)
    landing = settings.landing_dir.resolve()
    log = run_streams(
        spark,
        settings,
        source_format="binaryFile",
        landing_uri=landing.as_uri(),
        landing_root=landing,
        checkpoint_uri=settings.checkpoint_dir.resolve().as_uri(),
    )
    report = reconcile(spark, settings)
    report["runs"] = log
    return report


def reconcile(spark, settings: Settings) -> dict:
    """Recount Bronze from the Delta tables themselves and compare with landing."""
    tasks = plan.discover_tasks(settings.landing_dir)
    targets = {t.name: Target.for_table(settings, t) for t in TABLES}
    counts = {name: existing_state(spark, t)[1] for name, t in targets.items()}
    summary_path = settings.landing_dir / "_control" / "reconciliation_summary.json"
    landing_summary = (
        json.loads(summary_path.read_text(encoding="utf-8")) if summary_path.is_file() else None
    )
    report = plan.reconcile(tasks, counts, landing_summary)
    report["tables"] = {name: {"fqn": t.fqn, "location": t.location} for name, t in targets.items()}
    report["schema_log"] = {
        t.name: Checkpoint.load(settings.checkpoint_dir, t).schema_log for t in TABLES
    }
    write_reports(settings.lakehouse_dir / "_control", report)
    return report


def write_reports(control: Path, report: dict) -> None:
    control.mkdir(parents=True, exist_ok=True)
    tmp = control / "bronze_reconciliation.json.tmp"
    tmp.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
    os.replace(tmp, control / "bronze_reconciliation.json")
    rows = report["batches"]
    tmp = control / "bronze_reconciliation.csv.tmp"
    with tmp.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0]) if rows else ["batch_id"])
        writer.writeheader()
        writer.writerows(rows)
    os.replace(tmp, control / "bronze_reconciliation.csv")
