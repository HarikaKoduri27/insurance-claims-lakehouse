"""Repository-level guarantees that must hold from step 1 onward."""

import subprocess
from pathlib import Path

import claims_lakehouse

ROOT = Path(__file__).resolve().parents[1]


def test_package_exposes_source_provenance():
    assert claims_lakehouse.SOURCE_DOI == "10.17632/5cxyb5fp4f.2"
    assert claims_lakehouse.SOURCE_LICENSE == "CC BY 4.0"


def test_licenses_and_citation_present():
    assert "MIT License" in (ROOT / "LICENSE").read_text(encoding="utf-8")
    data_license = (ROOT / "DATA_LICENSE.md").read_text(encoding="utf-8")
    for required in ("10.17632/5cxyb5fp4f.2", "CC BY 4.0", "No endorsement", "Changes made"):
        assert required in data_license


def _git_tracked_files() -> list[str]:
    try:
        out = subprocess.run(
            ["git", "ls-files"], cwd=ROOT, capture_output=True, text=True, check=True
        )
    except (FileNotFoundError, subprocess.CalledProcessError):
        return []  # not a git checkout (e.g. inside the Docker image)
    return out.stdout.splitlines()


def test_no_raw_data_is_committed():
    """Source data is downloaded at run time and must never be committed."""
    tracked = _git_tracked_files()
    offenders = [
        f
        for f in tracked
        if (f.startswith("data/") and f != "data/README.md")
        or (
            f.endswith((".csv", ".xlsx", ".parquet"))
            and not f.startswith("tests/fixtures/synthetic/")
        )
    ]
    assert offenders == [], f"raw data must not be committed: {offenders}"


def test_committed_evidence_is_only_the_aggregate_summary():
    """docs/evidence/ holds the aggregate-only JSON and nothing record-level."""
    tracked = [f for f in _git_tracked_files() if f.startswith("docs/evidence/")]
    assert set(tracked) <= {"docs/evidence/reconciliation_summary.json"}
    on_disk = ROOT / "docs" / "evidence"
    if on_disk.is_dir():
        assert {p.name for p in on_disk.iterdir()} <= {"reconciliation_summary.json"}
