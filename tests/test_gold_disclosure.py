"""Disclosure audit (no Spark): exact linear recovery of suppressed cells."""

from claims_lakehouse.gold.disclosure import Cell, Member, audit_cells


def members(spec: dict[str, list[int]], mature=()) -> list[Member]:
    return [Member(cid, a, "policy", a in mature) for cid, atoms in spec.items() for a in atoms]


# Three segments a, b, c of one partition; their total is public (portfolio total).
SPEC = {"seg|a": [1], "seg|b": [2], "seg|c": [3]}


def test_single_suppressed_cell_is_recoverable_from_the_public_total():
    cells = [
        Cell("seg|a", "seg", True, 4),
        Cell("seg|b", "seg", False, 30),
        Cell("seg|c", "seg", False, 25),
    ]
    out = audit_cells(cells, members(SPEC), {"seg": 4}, 10)
    assert not out["ok"] and out["recoverable_suppressed_cells"] == ["seg|a"]


def test_complementary_suppression_makes_it_unrecoverable():
    cells = [
        Cell("seg|a", "seg", True, 4),
        Cell("seg|b", "seg", True, 11),
        Cell("seg|c", "seg", False, 25),
    ]
    out = audit_cells(cells, members(SPEC), {"seg": 15}, 10)
    assert out["ok"] and out["recoverable_suppressed_cells"] == []


def test_two_small_suppressed_cells_whose_sum_is_small_are_flagged():
    cells = [
        Cell("seg|a", "seg", True, 4),
        Cell("seg|b", "seg", True, 3),
        Cell("seg|c", "seg", False, 25),
    ]
    out = audit_cells(cells, members(SPEC), {"seg": 7}, 10)
    assert not out["ok"]
    assert out["recoverable_small_suppressed_unions"] == [{"partition_id": "seg", "contracts": 7}]


def test_recovery_through_another_mart_is_detected():
    """Segment a is hidden together with b in its own partition, but another mart
    publishes a cell that equals b exactly, so a = total - b - c is recoverable."""
    spec = {**SPEC, "other|x": [2]}
    cells = [
        Cell("seg|a", "seg", True, 4),
        Cell("seg|b", "seg", True, 11),
        Cell("seg|c", "seg", False, 25),
        Cell("other|x", "other", False, 11),
    ]
    out = audit_cells(cells, members(spec), {"seg": 15}, 10)
    assert not out["ok"]
    assert set(out["recoverable_suppressed_cells"]) == {"seg|a", "seg|b"}


def test_suppressed_cell_without_a_public_total_is_safe():
    # Only atoms 1..2 exist in 'policy'; c lives in the sample domain with its own total.
    m = members({"seg|a": [1], "seg|b": [2]}) + [Member("smp|c", 9, "sample", False)]
    cells = [
        Cell("seg|a", "seg", True, 5),
        Cell("seg|b", "seg", True, 12),
        Cell("smp|c", "smp", False, 40),
    ]
    out = audit_cells(cells, m, {"seg": 17}, 10)
    assert out["ok"]
