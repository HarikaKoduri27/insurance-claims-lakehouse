"""Shared helpers for Bronze tests (SYNTHETIC data only)."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from claims_lakehouse.config import Settings
from claims_lakehouse.land import replay

FIXTURES = Path(__file__).parent / "fixtures" / "synthetic"
GOOD = FIXTURES / "policy_periods_synthetic.csv"
SAMPLE = FIXTURES / "claim_type_sample_synthetic.csv"


def settings_for(tmp_path: Path) -> Settings:
    env = {
        "DATA_DIR": str(tmp_path),
        "LANDING_DIR": str(tmp_path / "landing"),
        "LAKEHOUSE_DIR": str(tmp_path / "lakehouse"),
        "CHECKPOINT_DIR": str(tmp_path / "lakehouse" / "_checkpoints"),
    }
    return Settings.from_env(env=env, dotenv_path=None)


def land_fixture(tmp_path: Path, **kw) -> dict:
    kw.setdefault("sample_path", SAMPLE)
    return replay.run(
        settings_for(tmp_path), record_origin="synthetic_fixture", source_path=GOOD, **kw
    )


def fixture_line(record_id: int = 9201, n_fields: int = 30) -> str:
    """A synthetic policy-period line (fields are clearly fake: IDs 9201+)."""
    fields = (
        f"{record_id};01/05/2016;01/05/2016;01/05/2017;01/01/1980;01/01/2000;0;3;1;1;1;0;;0;"
        "300.00;0;0;1;0.5;3;1;0;2010;90;1400;15000;5;NA;4.1;1100"
    ).split(";")
    return ";".join(fields[:n_fields] + ["x"] * max(0, n_fields - 30))


def write_landed_batch(
    landing: Path,
    year: int,
    month: int,
    header: list[str],
    lines: list[str],
    origin: str = "synthetic_fixture",
    tag: str = "",
) -> dict:
    """Hand-build a landed batch (data file + _batch.json) to test Bronze edge cases
    that the landing step itself would never produce (new column, malformed row)."""
    part_dir = landing / "policy_period" / f"renewal_year={year}" / f"renewal_month={month:02d}"
    part_dir.mkdir(parents=True, exist_ok=True)
    name = f"part-{year}{month:02d}{tag}.csv"
    data = (";".join(header) + "\r\n" + "".join(line + "\r\n" for line in lines)).encode()
    (part_dir / name).write_bytes(data)
    sha = hashlib.sha256(data).hexdigest()
    meta = {
        "batch_id": f"pp-{year}{month:02d}-{sha[:12]}",
        "dataset": "policy_period",
        "record_origin": origin,
        "renewal_year": year,
        "renewal_month": month,
        "source_file": "hand_built_synthetic.csv",
        "source_sha256": "0" * 64,
        "ingested_at": "2026-01-01T00:00:00+00:00",
        "source_rows": len(lines),
        "landed_rows": len(lines),
        "quarantined_rows": 0,
        "landed_file": name,
        "landed_sha256": sha,
        "quarantine_file": None,
        "quarantine_sha256": None,
    }
    (part_dir / "_batch.json").write_text(json.dumps(meta), encoding="utf-8")
    return meta
