"""Spark + Delta Lake I/O for Bronze, shared by the local runner and Databricks.

Parsing rule (documented "safe parsing"): every landed line is split on ``;`` with no
CSV interpretation. Each source field is stored as the **exact source string**:

* literal ``NA`` stays the string ``"NA"`` (not null);
* an empty field (e.g. ``Date_lapse`` with no lapse) stays the empty string ``""``;
* no trimming, no type casting, no renaming.

Conversion of ``NA``/empty to null and typing happen in Silver. A line whose field count
differs from its file's header keeps its source columns null and is preserved whole in
``_rescued_data`` (the same idea as Auto Loader's rescued-data column).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from claims_lakehouse.bronze.plan import (
    AUDIT_COLUMNS,
    LINEAGE_COLUMNS,
    NON_SOURCE_COLUMNS,
    BronzeTable,
    IngestTask,
)
from claims_lakehouse.config import Settings


def get_spark(settings: Settings):
    """Active session on Databricks; a local Delta-enabled session otherwise."""
    from pyspark.sql import SparkSession

    if settings.run_target == "databricks":
        return SparkSession.builder.getOrCreate()

    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.master(os.environ.get("SPARK_MASTER", "local[2]"))
        .appName("claims-lakehouse")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        # The full test suite runs every layer many times in one JVM; 1g (Spark's default)
        # ran out of heap late in the real-data run. Applies only when the JVM starts.
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        # Small local tables: rebuild Delta table state with few partitions (default 50).
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str((settings.lakehouse_dir / "_warehouse").resolve()))
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


@dataclass(frozen=True)
class Target:
    """A Bronze Delta table: a path locally, a Unity Catalog name on Databricks."""

    fqn: str  # catalog.schema.table (convention locally, real UC name on Databricks)
    location: str | None  # local Delta path; None on Databricks

    @classmethod
    def for_table(cls, settings: Settings, table: BronzeTable) -> Target:
        return cls.named(settings, settings.bronze_schema, table.name)

    @classmethod
    def named(cls, settings: Settings, schema: str, name: str) -> Target:
        fqn = f"{settings.uc_catalog}.{schema}.{name}"
        if settings.run_target == "databricks":
            return cls(fqn, None)
        path = settings.lakehouse_dir / settings.uc_catalog / schema / name
        return cls(fqn, str(path.resolve()))

    @property
    def sql_ref(self) -> str:
        """Identifier usable in Spark SQL: a UC name, or delta.`<path>` locally."""
        if self.location is None:
            return self.fqn
        return "delta.`" + self.location.replace("\\", "/") + "`"

    def exists(self, spark) -> bool:
        if self.location is None:
            return spark.catalog.tableExists(self.fqn)
        from delta.tables import DeltaTable

        return Path(self.location).is_dir() and DeltaTable.isDeltaTable(spark, self.location)

    def read(self, spark):
        if self.location is None:
            return spark.table(self.fqn)
        return spark.read.format("delta").load(self.location)

    def delta_table(self, spark):
        from delta.tables import DeltaTable

        if self.location is None:
            return DeltaTable.forName(spark, self.fqn)
        return DeltaTable.forPath(spark, self.location)

    def committed_batch_ids(self, spark) -> set[str]:
        """batch_ids recorded in the Delta commit log (covers batches with 0 rows)."""
        history = self.delta_table(spark).history().select("userMetadata").collect()
        return {r["userMetadata"] for r in history if r["userMetadata"]}

    def append(self, df, txn_app_id: str, merge_schema: bool, batch_id: str) -> None:
        writer = (
            df.write.format("delta")
            .mode("append")
            # Delta idempotent write: a repeated (appId, version) commit is skipped.
            .option("txnAppId", txn_app_id)
            .option("txnVersion", 0)
            # The batch_id is stored in the commit itself, so a batch with 0 rows
            # (a month whose rows were all quarantined) is still recorded as done.
            .option("userMetadata", batch_id)
            .option("mergeSchema", "true" if merge_schema else "false")
        )
        if self.location is None:
            writer.saveAsTable(self.fqn)
        else:
            writer.save(self.location)


def source_columns_of(df) -> list[str]:
    return [c for c in df.columns if c not in NON_SOURCE_COLUMNS]


def existing_state(spark, target: Target) -> tuple[list[str] | None, dict[str, dict], set[str]]:
    """(current source columns, per-batch counts, record origins) of an existing table.

    Per-batch counts come from the rows themselves; batches committed with 0 rows are
    added from the Delta commit log with a count of 0.
    """
    if not target.exists(spark):
        return None, {}, set()
    from pyspark.sql import functions as F

    df = target.read(spark)
    counts = {
        r["batch_id"]: {"rows": r["rows"], "rescued_rows": r["rescued_rows"]}
        for r in df.groupBy("batch_id")
        .agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum(F.when(F.col("_rescued_data").isNotNull(), 1).otherwise(0)).alias("rescued_rows"),
        )
        .collect()
    }
    for batch_id in target.committed_batch_ids(spark) - set(counts):
        counts[batch_id] = {"rows": 0, "rescued_rows": 0}
    origins = {r["record_origin"] for r in df.select("record_origin").distinct().collect()}
    return source_columns_of(df), counts, origins


def parse_binary(binary_df, header: tuple[str, ...], task: IngestTask, ingested_at: datetime):
    """Turn a (path, content) DataFrame for ONE landed file into Bronze rows."""
    from pyspark.sql import functions as F

    n = len(header)
    lines = binary_df.select(
        F.posexplode(F.split(F.decode(F.col("content"), "UTF-8"), "\r?\n")).alias("pos", "line")
    ).where((F.col("pos") > 0) & (F.col("line") != ""))  # pos 0 = header; drop final EOL
    fields = lines.select("pos", "line", F.split(F.col("line"), ";", -1).alias("f"))
    ok = F.size("f") == n

    meta = task.meta
    landed_at = datetime.fromisoformat(meta["ingested_at"])
    audit = {
        "ingested_at": F.lit(ingested_at),
        "source_file": F.lit(meta["source_file"]),
        "batch_id": F.lit(task.batch_id),
        "record_origin": F.lit(meta["record_origin"]),
    }
    lineage = {
        "landing_file": F.lit(task.landing_file),
        "landing_line_number": (F.col("pos") + 1).cast("int"),
        "source_sha256": F.lit(meta["source_sha256"]),
        "landed_at": F.lit(landed_at),
        "renewal_year": F.lit(meta.get("renewal_year")).cast("int"),
        "renewal_month": F.lit(meta.get("renewal_month")).cast("int"),
        "_rescued_data": F.when(~ok, F.col("line")).cast("string"),
    }
    assert tuple(audit) == AUDIT_COLUMNS and tuple(lineage) == LINEAGE_COLUMNS
    return fields.select(
        *[F.when(ok, F.col("f").getItem(i)).cast("string").alias(c) for i, c in enumerate(header)],
        *[v.alias(k) for k, v in audit.items()],
        *[v.alias(k) for k, v in lineage.items()],
    )


def now_utc() -> datetime:
    return datetime.now(UTC)
