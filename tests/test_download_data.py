"""Offline tests for the download script's verification logic (no network)."""

import hashlib
import importlib.util
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location(
    "download_data", ROOT / "scripts" / "download_data.py"
)
dd = importlib.util.module_from_spec(spec)
sys.modules["download_data"] = dd  # dataclasses resolve their module via sys.modules
spec.loader.exec_module(dd)


class FakeResponse:
    def __init__(self, payload: bytes):
        self.payload = payload

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def raise_for_status(self):
        pass

    def iter_content(self, _size):
        yield self.payload


def _source(payload: bytes, **kw) -> "dd.SourceFile":
    return dd.SourceFile(
        name="x.csv",
        file_id="id",
        sha256=hashlib.sha256(payload).hexdigest(),
        size=len(payload),
        **kw,
    )


def test_pinned_main_file_matches_published_shape():
    main = dd.SOURCE_FILES[0]
    assert (main.expected_rows, main.expected_cols) == (105_555, 30)
    assert all(len(f.sha256) == 64 for f in dd.SOURCE_FILES)


def test_download_rejects_hash_mismatch(tmp_path, monkeypatch):
    src = _source(b"a;b\n1;2\n")
    monkeypatch.setattr(dd.requests, "get", lambda *a, **k: FakeResponse(b"tampered"))
    with pytest.raises(dd.VerificationError, match="SHA-256"):
        dd.download(src, tmp_path / "x.csv", force=True)
    assert not (tmp_path / "x.csv").exists()
    assert not (tmp_path / "x.csv.part").exists()


def test_download_accepts_matching_hash_and_caches(tmp_path, monkeypatch):
    payload = b"a;b\n1;2\n"
    src = _source(payload)
    monkeypatch.setattr(dd.requests, "get", lambda *a, **k: FakeResponse(payload))
    assert dd.download(src, tmp_path / "x.csv", force=False) == "downloaded"
    assert dd.download(src, tmp_path / "x.csv", force=False) == "cached"


def test_shape_check_counts_rows_and_flags_mismatch(tmp_path):
    path = tmp_path / "x.csv"
    path.write_text("a;b;c\n1;2;3\n4;5;6\n", encoding="utf-8")
    assert dd.csv_shape(path)["rows"] == 2
    assert dd.csv_shape(path)["delimiter"] == ";"
    with pytest.raises(dd.VerificationError, match="rows"):
        dd.verify_shape(_source(b"", expected_rows=3), path)


def test_shape_check_rejects_ragged_rows(tmp_path):
    path = tmp_path / "x.csv"
    path.write_text("a;b;c\n1;2;3\n4;5\n", encoding="utf-8")
    with pytest.raises(dd.VerificationError, match="ragged"):
        dd.csv_shape(path)
