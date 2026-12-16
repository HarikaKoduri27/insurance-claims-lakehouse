"""Download the source dataset from Mendeley Data and verify it.

Reproducible and fail-closed:
  * file ids and SHA-256 hashes are pinned here (as published by Mendeley Data
    for DOI 10.17632/5cxyb5fp4f.2), so a silently changed upstream file is caught;
  * each file is streamed to a temp name, hashed, and only then moved into place;
  * row and column counts are recorded and the main file must match the
    published 105,555 rows x 30 columns;
  * a manifest (data/manifest.json) records provenance for every file.

Usage:  python scripts/download_data.py [--data-dir data] [--force]
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import requests

DATASET_DOI = "10.17632/5cxyb5fp4f.2"
DATASET_ID = "5cxyb5fp4f"
DATASET_VERSION = 2
LICENSE = "CC BY 4.0"
CITATION = (
    "Lledó, J., & Pavía, J. M. (2024). Dataset of an actual motor vehicle insurance "
    "portfolio (Version 2) [Data set]. Mendeley Data. https://doi.org/10.17632/5cxyb5fp4f.2"
)
FILE_URL = (
    "https://data.mendeley.com/public-files/datasets/{dataset}/files/{file_id}/file_downloaded"
)


@dataclass(frozen=True)
class SourceFile:
    name: str
    file_id: str
    sha256: str
    size: int
    expected_rows: int | None = None  # data rows, excluding header
    expected_cols: int | None = None


SOURCE_FILES = [
    SourceFile(
        name="Motor vehicle insurance data.csv",
        file_id="e83f1f20-b93e-4971-97a4-5c9a2b7baeef",
        sha256="00061a64e355a7f9bbd06f1bcd3f0846b1f849955119a812acf2bc7781ee293a",
        size=14_527_177,
        expected_rows=105_555,
        expected_cols=30,
    ),
    SourceFile(
        name="sample type claim.csv",
        file_id="f06af09a-39fa-41e2-9ac1-31a70535531e",
        sha256="d35d967d66563ea291fd6d450cbfdf52f5118c5e7b3625b7b3a9bfa5a9361c3d",
        size=258_094,
    ),
    SourceFile(
        name="Descriptive of the variables.xlsx",
        file_id="965e3003-666a-4965-a7a2-ec5130ad1ad2",
        sha256="8b451e1898ca42e7092d4011c8e7071235fdc6e859a4e24070960580df433cc2",
        size=12_283,
    ),
]


class VerificationError(RuntimeError):
    pass


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sniff_delimiter(path: Path) -> str:
    """Pick the candidate delimiter that splits the header into the most fields.

    Deterministic on purpose: csv.Sniffer guesses from row consistency and gives up
    on exactly the malformed (ragged) files this check exists to reject.
    """
    with path.open("r", encoding="utf-8-sig", newline="") as fh:
        header = fh.readline()
    counts = {d: header.count(d) for d in (";", ",", "\t", "|")}
    best = max(counts, key=counts.get)
    if counts[best] == 0:
        raise VerificationError(f"{path.name}: no delimiter found in header")
    return best


def csv_shape(path: Path) -> dict:
    delimiter = sniff_delimiter(path)
    with path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.reader(fh, delimiter=delimiter)
        header = next(reader)
        widths: set[int] = set()
        rows = 0
        for row in reader:
            if not row:
                continue
            rows += 1
            widths.add(len(row))
    if widths and widths != {len(header)}:
        raise VerificationError(f"{path.name}: ragged rows, widths {sorted(widths)}")
    return {"delimiter": delimiter, "rows": rows, "columns": len(header), "header": header}


def xlsx_shape(path: Path) -> dict:
    from openpyxl import load_workbook

    wb = load_workbook(path, read_only=True, data_only=True)
    sheets = {}
    for ws in wb.worksheets:
        non_empty = sum(1 for r in ws.iter_rows(values_only=True) if any(c is not None for c in r))
        sheets[ws.title] = non_empty
    return {"sheets": sheets}


def download(src: SourceFile, dest: Path, force: bool) -> str:
    """Return 'cached' or 'downloaded'. Raises VerificationError on mismatch."""
    if dest.exists() and not force and sha256_of(dest) == src.sha256:
        return "cached"
    url = FILE_URL.format(dataset=DATASET_ID, file_id=src.file_id)
    tmp = dest.with_suffix(dest.suffix + ".part")
    with requests.get(url, stream=True, timeout=60) as resp:
        resp.raise_for_status()
        with tmp.open("wb") as fh:
            for chunk in resp.iter_content(1 << 20):
                fh.write(chunk)
    actual = sha256_of(tmp)
    if actual != src.sha256:
        tmp.unlink(missing_ok=True)
        raise VerificationError(f"{src.name}: SHA-256 {actual} != published {src.sha256}")
    tmp.replace(dest)
    return "downloaded"


def verify_shape(src: SourceFile, path: Path) -> dict:
    if path.suffix == ".csv":
        shape = csv_shape(path)
        if src.expected_rows is not None and shape["rows"] != src.expected_rows:
            raise VerificationError(
                f"{src.name}: {shape['rows']} rows, expected {src.expected_rows}"
            )
        if src.expected_cols is not None and shape["columns"] != src.expected_cols:
            raise VerificationError(
                f"{src.name}: {shape['columns']} columns, expected {src.expected_cols}"
            )
        return shape
    return xlsx_shape(path)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--force", action="store_true", help="re-download even if cached")
    args = parser.parse_args(argv)

    raw_dir = args.data_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)

    entries = []
    for src in SOURCE_FILES:
        dest = raw_dir / src.name
        status = download(src, dest, args.force)
        shape = verify_shape(src, dest)
        entries.append(
            {
                "file": src.name,
                "path": dest.relative_to(args.data_dir).as_posix(),
                "source_url": FILE_URL.format(dataset=DATASET_ID, file_id=src.file_id),
                "sha256": src.sha256,
                "sha256_verified": True,
                "bytes": dest.stat().st_size,
                **{k: v for k, v in shape.items() if k != "header"},
                "header": shape.get("header"),
            }
        )
        rows = shape.get("rows", shape.get("sheets"))
        print(f"[{status}] {src.name}: sha256 OK, rows={rows}")

    manifest = {
        "dataset_doi": DATASET_DOI,
        "dataset_version": DATASET_VERSION,
        "license": LICENSE,
        "citation": CITATION,
        "retrieved_at_utc": datetime.now(UTC).isoformat(timespec="seconds"),
        "files": entries,
    }
    (args.data_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"manifest written: {args.data_dir / 'manifest.json'}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except VerificationError as exc:
        print(f"VERIFICATION FAILED: {exc}", file=sys.stderr)
        sys.exit(2)
