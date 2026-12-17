"""CLI: python -m claims_lakehouse.ml  (train, evaluate, log to local MLflow, score to Gold)."""

from __future__ import annotations

import sys

from claims_lakehouse.config import ConfigError, Settings


def main(argv: list[str] | None = None) -> int:
    try:
        settings = Settings.from_env()
        from claims_lakehouse.ml.run import mlflow_dir_for, run

        out = run(settings, mlflow_dir=mlflow_dir_for(settings))
    except ConfigError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    r = out["results"]
    for name, pop in r["populations"].items():
        if isinstance(pop, dict):
            print(f"{name:22} periods={pop['periods']:>7} exposure_years={pop['exposure_years']}")
    for target, sel in r["selection"].items():
        print(f"selected {target:10} {sel['selected']}  (validation {sel['validation']})")
    print("registered:", r.get("mlflow", {}).get("registered_models"))
    print("scoring:", r["scoring"]["queue_periods"])
    print(f"results: {settings.lakehouse_dir / '_control' / 'ml_results.json'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
