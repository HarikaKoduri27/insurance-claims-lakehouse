"""Silver layer: typed, merged policy periods, SCD2 contract dimension, curated sample.

Transformations live in ``sql/silver/*.sql`` and run in file order. Python only picks
the batches to process, fills in table identifiers and reports the reconciliation.
"""
