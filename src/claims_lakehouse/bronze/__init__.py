"""Bronze layer: incremental, idempotent ingestion of landing batches into Delta tables.

``plan`` holds the engine-free logic (discovery, checkpoint, schema gate,
reconciliation); ``spark_io`` parses and writes with Spark + Delta; ``ingest`` is the
local orchestrator; ``autoloader`` is the Databricks entry point.
"""
