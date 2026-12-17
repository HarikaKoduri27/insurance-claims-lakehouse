"""CLI for the end-to-end reconciliation (step 8).

python -m claims_lakehouse.reconcile build  [--workdir DIR]   run the pipeline twice from the
                                                              verified raw files, write evidence
python -m claims_lakehouse.reconcile attest --junit LABEL=PATH [--ci-run ID]
                                                              add lint and test-run results
python -m claims_lakehouse.reconcile render                    rewrite the report's tables
python -m claims_lakehouse.reconcile check                     guard + report matches evidence
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

from claims_lakehouse.reconcile import evidence as E


def _settings(workdir: Path):
    from claims_lakehouse.config import Settings

    return Settings.from_env(
        env={
            "DATA_DIR": str(E.ROOT / "data"),
            "LANDING_DIR": str(workdir / "landing"),
            "LAKEHOUSE_DIR": str(workdir / "lakehouse"),
            "CHECKPOINT_DIR": str(workdir / "lakehouse" / "_checkpoints"),
        },
        dotenv_path=None,
    )


def cmd_build(args) -> int:
    from claims_lakehouse.reconcile.run import build

    workdir = Path(args.workdir or tempfile.mkdtemp(prefix="claims-e2e-"))
    if workdir.exists() and any(workdir.iterdir()):
        print(
            f"ERROR: {workdir} is not empty; the build needs a fresh work directory",
            file=sys.stderr,
        )
        return 2
    ev = build(_settings(workdir))
    E.write_evidence(ev)
    E.render_report(ev)
    failed = [g["gate"] for g in ev["gates"] if g["status"] == "FAIL"]
    print(f"evidence: {E.EVIDENCE_FILE.relative_to(E.ROOT)}  gates failed: {failed or 'none'}")
    return 1 if failed else 0


def _run(cmd: list[str]) -> int:
    # Fixed argument lists built in this module (the current interpreter running lint tools).
    # UTF-8 so tools that print emoji (sqlfluff) do not fail on a Windows cp1252 console.
    env = {**os.environ, "PYTHONIOENCODING": "utf-8", "PYTHONUTF8": "1"}
    return subprocess.run(cmd, cwd=E.ROOT, capture_output=True, text=True, env=env).returncode  # noqa: S603


def junit_totals(path: Path) -> dict:
    # A junit file written by this repo's own pytest run, not external input.
    root = ET.parse(path).getroot()  # noqa: S314
    suites = [root] if root.tag == "testsuite" else list(root.iter("testsuite"))
    t = {
        k: sum(int(s.get(k, 0)) for s in suites) for k in ("tests", "failures", "errors", "skipped")
    }
    t["passed"] = t["tests"] - t["failures"] - t["errors"] - t["skipped"]
    return t


def ci_run(run_id: str) -> dict:
    if not run_id.isdigit():
        raise ValueError("--ci-run takes a numeric GitHub Actions run id")
    meta = json.loads(
        subprocess.run(  # noqa: S603
            ["gh", "run", "view", run_id, "--json", "conclusion,url,headSha"],  # noqa: S607
            cwd=E.ROOT,
            capture_output=True,
            text=True,
            check=True,
        ).stdout
    )
    log = subprocess.run(  # noqa: S603
        ["gh", "run", "view", run_id, "--log"],  # noqa: S607
        cwd=E.ROOT,
        capture_output=True,
        text=True,
    ).stdout
    found = re.findall(r"(\d+ passed(?:, \d+ skipped)?(?:, \d+ failed)?)", log)
    return {
        "conclusion": meta["conclusion"],
        "url": meta["url"],
        "commit": meta["headSha"][:7],
        "summary": found[-1] if found else None,
    }


def cmd_attest(args) -> int:
    ev = E.load_evidence()
    gates, runs = [], {}
    py = sys.executable
    lint = {
        "ruff_check": _run([py, "-m", "ruff", "check", "."]),
        "ruff_format": _run([py, "-m", "ruff", "format", "--check", "."]),
        "sqlfluff": _run([py, "-m", "sqlfluff", "lint", "sql/"]),
    }
    runs["lint_exit_codes"] = lint
    n = 1
    if args.ci_run:
        ci = ci_run(args.ci_run)
        runs["ci"] = ci
        gates.append(
            {
                "gate": f"T{n:02d}",
                "check": "CI: GitHub Actions (lint + synthetic suite, Spark required)",
                "expected": "success",
                "actual": f"{ci['conclusion']}: {ci['summary']} (commit {ci['commit']})",
                "status": "PASS" if ci["conclusion"] == "success" else "FAIL",
                "evidence": ci["url"],
            }
        )
        n += 1
    for spec in args.junit or []:
        label, path = spec.split("=", 1)
        t = junit_totals(Path(path))
        runs[f"junit_{label}"] = t
        gates.append(
            {
                "gate": f"T{n:02d}",
                "check": f"Tests: {label}",
                "expected": "0 failed, 0 errors",
                "actual": f"{t['passed']} passed, {t['skipped']} skipped, {t['failures']} failed, {t['errors']} errors",
                "status": "PASS"
                if t["failures"] == t["errors"] == 0 and t["passed"] > 0
                else "FAIL",
                "evidence": f"pytest --junitxml ({label})",
            }
        )
        n += 1
    gates.append(
        {
            "gate": f"T{n:02d}",
            "check": "Ruff lint + format",
            "expected": "exit 0 / exit 0",
            "actual": f"exit {lint['ruff_check']} / exit {lint['ruff_format']}",
            "status": "PASS" if lint["ruff_check"] == lint["ruff_format"] == 0 else "FAIL",
            "evidence": "ruff check . ; ruff format --check .",
        }
    )
    gates.append(
        {
            "gate": f"T{n + 1:02d}",
            "check": "SQLFluff lint (databricks dialect)",
            "expected": "exit 0",
            "actual": f"exit {lint['sqlfluff']}",
            "status": "PASS" if lint["sqlfluff"] == 0 else "FAIL",
            "evidence": "sqlfluff lint sql/",
        }
    )
    runs["gates"] = gates
    ev["test_runs"] = runs
    E.write_evidence(ev)
    E.render_report(ev)
    for g in gates:
        print(f"{g['id']} {g['status']:16} {g['check']}: {g['actual']}")
    return 0 if all(g["status"] == "PASS" for g in gates) else 1


def cmd_render(_args) -> int:
    changed = E.render_report(E.load_evidence())
    print("report updated" if changed else "report already up to date")
    return 0


def cmd_check(_args) -> int:
    ev = E.load_evidence()  # raises if not aggregate-only
    text = E.REPORT_FILE.read_text(encoding="utf-8")
    if E.apply_blocks(text, E.render_blocks(ev)) != text:
        print(
            "ERROR: docs/reconciliation.md is out of date; run: python -m claims_lakehouse.reconcile render"
        )
        return 1
    bad = [
        g["gate"]
        for g in ev["gates"] + (ev.get("test_runs") or {}).get("gates", [])
        if g["status"] == "FAIL"
    ]
    print(
        f"evidence aggregate-only: yes; report matches evidence: yes; failed gates: {bad or 'none'}"
    )
    return 1 if bad else 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="python -m claims_lakehouse.reconcile")
    sub = p.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--workdir")
    a = sub.add_parser("attest")
    a.add_argument("--junit", action="append", help="LABEL=PATH of a pytest --junitxml file")
    a.add_argument("--ci-run", help="GitHub Actions run id (read with gh)")
    sub.add_parser("render")
    sub.add_parser("check")
    args = p.parse_args(argv)
    return {"build": cmd_build, "attest": cmd_attest, "render": cmd_render, "check": cmd_check}[
        args.cmd
    ](args)


if __name__ == "__main__":
    sys.exit(main())
