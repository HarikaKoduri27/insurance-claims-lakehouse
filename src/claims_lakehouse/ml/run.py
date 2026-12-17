"""Step 9 job: Silver -> model frame -> train/evaluate (MLflow) -> Gold scores and queue.

    python -m claims_lakehouse.ml          (local Spark, local MLflow under data/mlflow)

Outputs
  gold.ml_policy_score, gold.ml_review_queue, gold.ml_review_queue_summary
  <lakehouse>/_control/ml_results.json     aggregate results (gitignored with the lakehouse)
  <lakehouse>/_control/ml_evaluation.md    the same results as Markdown tables
  <MLFLOW_DIR>/mlflow.db + artifacts/      local tracking store and model registry
"""

from __future__ import annotations

import json
import os
from pathlib import Path

from claims_lakehouse.config import Settings
from claims_lakehouse.ml import report, score
from claims_lakehouse.ml import train as tr


def mlflow_dir_for(settings: Settings) -> Path:
    return Path(os.environ.get("MLFLOW_DIR", str(settings.lakehouse_dir.parent / "mlflow")))


def run(settings: Settings, spark=None, mlflow_dir: Path | None = None, write: bool = True) -> dict:
    from claims_lakehouse.bronze.spark_io import get_spark

    spark = spark or get_spark(settings)
    frame = tr.load_frame(spark, settings)
    out = tr.train(frame, mlflow_dir=mlflow_dir)
    results, models, frame = out["results"], out["models"], out["frame"]
    sel = {t: results["selection"][t]["selected"] for t in ("frequency", "severity")}
    reg = results.get("mlflow", {}).get("registered_models", {})
    versions = {
        t: (
            f"{reg[t]['name']}/v{reg[t]['version']} ({sel[t]})"
            if t in reg
            else f"unregistered ({sel[t]})"
        )
        for t in sel
    }
    scores = score.score_frame(frame, models[sel["frequency"]], models[sel["severity"]], versions)
    queue = score.review_queue(scores)
    summary = score.queue_summary(queue, scores, frame)
    results["scoring"] = score.queue_report(scores, queue, summary)
    results["scoring"]["model_versions"] = versions
    if write:
        results["scoring"]["rows_written"] = score.write_tables(
            spark, settings, scores, queue, summary
        )
        control = settings.lakehouse_dir / "_control"
        control.mkdir(parents=True, exist_ok=True)
        public = {k: v for k, v in results.items() if k != "mlflow"}
        if "mlflow" in results:
            public["mlflow"] = {k: v for k, v in results["mlflow"].items() if not k.startswith("_")}
        (control / "ml_results.json").write_text(
            json.dumps(public, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8"
        )
        (control / "ml_evaluation.md").write_text(report.render(public), encoding="utf-8")
    return {
        "results": results,
        "scores": scores,
        "queue": queue,
        "summary": summary,
        "models": models,
        "ablation_models": out["ablation_models"],
        "frame": frame,
    }
