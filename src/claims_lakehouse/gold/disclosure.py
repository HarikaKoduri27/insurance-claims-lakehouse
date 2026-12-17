"""Disclosure audit for the Gold marts: can a suppressed group be recovered?

Every published number is a sum over a set of *atoms*: the finest groups of fact rows
that any mart distinguishes (renewal month x risk type x area x channel x age band x
lapse outcome; claim types for the sample). A cell is a 0/1 vector over the atoms.

A suppressed cell can be recovered exactly by adding and subtracting published numbers
if and only if its vector lies in the linear span of the published vectors. The audit
checks that for every suppressed cell, and also for the union of the suppressed cells of
each partition, which must not be both recoverable and smaller than the threshold.

Published vectors are the unsuppressed cells plus totals assumed to be public anyway:
the whole portfolio, its mature part, and the whole claim-type sample. Combinations
the marts publish (all-period columns, sensitivity populations) are sums of cells that
are themselves published, so they add nothing to the span.

The audit covers exact linear recovery. It does not model bounds or intervals that
non-negative values allow; see docs/gold.md#suppression.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass

import numpy as np


class DisclosureError(RuntimeError):
    """A suppressed group would be recoverable from published Gold numbers."""


@dataclass(frozen=True)
class Cell:
    cell_id: str
    partition_id: str
    suppressed: bool
    contracts: int


@dataclass(frozen=True)
class Member:
    cell_id: str
    atom_id: int
    atom_domain: str  # 'policy' or 'sample'
    atom_is_mature: bool


def audit_cells(
    cells: list[Cell],
    members: list[Member],
    suppressed_union_contracts: dict[str, int],
    min_contracts: int,
) -> dict:
    atoms = sorted({m.atom_id for m in members})
    index = {a: i for i, a in enumerate(atoms)}
    by_cell: dict[str, list[int]] = defaultdict(list)
    for m in members:
        by_cell[m.cell_id].append(index[m.atom_id])

    def vector(atom_indices) -> np.ndarray:
        v = np.zeros(len(atoms))
        v[list(atom_indices)] = 1.0
        return v

    public_totals = {
        "portfolio_all": {index[m.atom_id] for m in members if m.atom_domain == "policy"},
        "portfolio_mature": {
            index[m.atom_id] for m in members if m.atom_domain == "policy" and m.atom_is_mature
        },
        "sample_all": {index[m.atom_id] for m in members if m.atom_domain == "sample"},
    }
    public = [vector(by_cell[c.cell_id]) for c in cells if not c.suppressed]
    public += [vector(idx) for idx in public_totals.values() if idx]

    basis = _row_space_basis(np.array(public)) if public else np.zeros((0, len(atoms)))

    def recoverable(v: np.ndarray) -> bool:
        residual = v - basis.T @ (basis @ v)
        return bool(np.linalg.norm(residual) <= 1e-8 * max(np.linalg.norm(v), 1.0))

    suppressed = [c for c in cells if c.suppressed]
    recoverable_cells = [c.cell_id for c in suppressed if recoverable(vector(by_cell[c.cell_id]))]

    small_unions = []
    partitions: dict[str, list[Cell]] = defaultdict(list)
    for c in suppressed:
        partitions[c.partition_id].append(c)
    for pid, group in sorted(partitions.items()):
        union = set().union(*(by_cell[c.cell_id] for c in group))
        contracts = suppressed_union_contracts.get(pid, 0)
        if contracts < min_contracts and recoverable(vector(union)):
            small_unions.append({"partition_id": pid, "contracts": contracts})

    return {
        "ok": not recoverable_cells and not small_unions,
        "min_contracts": min_contracts,
        "atoms": len(atoms),
        "cells": len(cells),
        "suppressed_cells": len(suppressed),
        "published_vectors": len(public),
        "published_rank": int(basis.shape[0]),
        "recoverable_suppressed_cells": recoverable_cells,
        "recoverable_small_suppressed_unions": small_unions,
    }


def _row_space_basis(matrix: np.ndarray) -> np.ndarray:
    """Orthonormal basis (as rows) of the row space of ``matrix``."""
    _, s, vt = np.linalg.svd(matrix, full_matrices=False)
    tol = s.max() * max(matrix.shape) * np.finfo(float).eps if s.size else 0.0
    return vt[s > tol]


def audit_spark(spark, min_contracts: int) -> dict:
    """Run the audit on the temp views created by sql/gold/04_cells.sql."""
    cells = [
        Cell(r["cell_id"], r["partition_id"], bool(r["suppressed"]), int(r["contracts"]))
        for r in spark.table("gold_cells")
        .select("cell_id", "partition_id", "suppressed", "contracts")
        .collect()
    ]
    members = [
        Member(r["cell_id"], int(r["atom_id"]), r["atom_domain"], bool(r["atom_is_mature"]))
        for r in spark.table("gold_cell_members").collect()
    ]
    unions = {
        r["partition_id"]: int(r["suppressed_contracts"])
        for r in spark.table("gold_suppressed_partitions").collect()
    }
    return audit_cells(cells, members, unions, min_contracts)
