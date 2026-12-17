"""Settings from environment variables, with an optional .env file.

Precedence: real environment variables > .env file > defaults. Nothing secret is read
here: cloud credentials come from the platform's own login (AWS/Databricks CLI).
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path

RUN_TARGETS = ("local", "databricks")
STORAGE_BACKENDS = ("local", "volume", "s3")


class ConfigError(ValueError):
    pass


def read_dotenv(path: Path) -> dict[str, str]:
    """Parse KEY=VALUE lines. Ignores blanks and comments; strips matching quotes."""
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        values[key.strip()] = value
    return values


@dataclass(frozen=True)
class Settings:
    run_target: str
    storage: str
    data_dir: Path
    raw_dir: Path
    landing_dir: Path
    data_cutoff: date
    uc_catalog: str
    uc_volume: str
    s3_bucket: str
    aws_region: str
    lakehouse_dir: Path = Path("data/lakehouse")
    checkpoint_dir: Path = Path("data/lakehouse/_checkpoints")
    bronze_schema: str = "bronze"
    silver_schema: str = "silver"
    restricted_schema: str = "restricted"
    gold_schema: str = "gold"

    @classmethod
    def from_env(
        cls, env: Mapping[str, str] | None = None, dotenv_path: Path | None = Path(".env")
    ) -> Settings:
        merged: dict[str, str] = {}
        if dotenv_path is not None:
            merged.update(read_dotenv(dotenv_path))
        merged.update(os.environ if env is None else env)

        def get(key: str, default: str) -> str:
            value = merged.get(key, "").strip()
            return value or default

        run_target = get("RUN_TARGET", "local").lower()
        storage = get("STORAGE", "local").lower()
        if run_target not in RUN_TARGETS:
            raise ConfigError(f"RUN_TARGET must be one of {RUN_TARGETS}, got {run_target!r}")
        if storage not in STORAGE_BACKENDS:
            raise ConfigError(f"STORAGE must be one of {STORAGE_BACKENDS}, got {storage!r}")
        s3_bucket = get("S3_BUCKET", "")
        if storage == "s3" and not s3_bucket:
            raise ConfigError("STORAGE=s3 requires S3_BUCKET")

        data_dir = Path(get("DATA_DIR", "data"))
        try:
            cutoff = date.fromisoformat(get("DATA_CUTOFF_DATE", "2018-12-31"))
        except ValueError as exc:
            raise ConfigError(f"DATA_CUTOFF_DATE must be YYYY-MM-DD: {exc}") from exc

        lakehouse_dir = Path(get("LAKEHOUSE_DIR", str(data_dir / "lakehouse")))
        identifier = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
        names = {
            key: get(key, default)
            for key, default in (
                ("UC_CATALOG", "claims"),
                ("BRONZE_SCHEMA", "bronze"),
                ("SILVER_SCHEMA", "silver"),
                ("RESTRICTED_SCHEMA", "restricted"),
                ("GOLD_SCHEMA", "gold"),
            )
        }
        for key, value in names.items():
            if not identifier.match(value):
                raise ConfigError(f"{key} must be a plain SQL identifier, got {value!r}")

        return cls(
            run_target=run_target,
            storage=storage,
            data_dir=data_dir,
            raw_dir=Path(get("RAW_DIR", str(data_dir / "raw"))),
            landing_dir=Path(get("LANDING_DIR", str(data_dir / "landing"))),
            data_cutoff=cutoff,
            uc_catalog=get("UC_CATALOG", "claims"),
            uc_volume=get("UC_VOLUME", "raw_files"),
            s3_bucket=s3_bucket,
            aws_region=get("AWS_REGION", "eu-west-1"),
            lakehouse_dir=lakehouse_dir,
            checkpoint_dir=Path(get("CHECKPOINT_DIR", str(lakehouse_dir / "_checkpoints"))),
            bronze_schema=get("BRONZE_SCHEMA", "bronze"),
            silver_schema=get("SILVER_SCHEMA", "silver"),
            restricted_schema=get("RESTRICTED_SCHEMA", "restricted"),
            gold_schema=get("GOLD_SCHEMA", "gold"),
        )
