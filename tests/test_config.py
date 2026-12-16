from datetime import date
from pathlib import Path

import pytest

from claims_lakehouse.config import ConfigError, Settings, read_dotenv


def test_defaults_without_env_or_dotenv():
    s = Settings.from_env(env={}, dotenv_path=None)
    assert (s.run_target, s.storage) == ("local", "local")
    assert s.data_dir == Path("data")
    assert s.raw_dir == Path("data") / "raw"
    assert s.landing_dir == Path("data") / "landing"
    assert s.data_cutoff == date(2018, 12, 31)
    assert s.uc_catalog == "claims"


def test_paths_follow_data_dir_unless_overridden():
    s = Settings.from_env(env={"DATA_DIR": "/x"}, dotenv_path=None)
    assert s.raw_dir == Path("/x") / "raw" and s.landing_dir == Path("/x") / "landing"
    s = Settings.from_env(env={"DATA_DIR": "/x", "LANDING_DIR": "/y"}, dotenv_path=None)
    assert s.landing_dir == Path("/y")


def test_blank_values_fall_back_to_defaults_and_case_is_normalised():
    s = Settings.from_env(env={"RUN_TARGET": " ", "STORAGE": "LOCAL"}, dotenv_path=None)
    assert (s.run_target, s.storage) == ("local", "local")


@pytest.mark.parametrize(
    "env, message",
    [
        ({"STORAGE": "ftp"}, "STORAGE"),
        ({"RUN_TARGET": "cloud"}, "RUN_TARGET"),
        ({"STORAGE": "s3"}, "S3_BUCKET"),
        ({"DATA_CUTOFF_DATE": "31/12/2018"}, "DATA_CUTOFF_DATE"),
    ],
)
def test_invalid_settings_fail_with_clear_message(env, message):
    with pytest.raises(ConfigError, match=message):
        Settings.from_env(env=env, dotenv_path=None)


def test_dotenv_is_read_and_real_env_wins(tmp_path):
    dotenv = tmp_path / ".env"
    dotenv.write_text(
        "# comment\nLANDING_DIR='from-dotenv'\nUC_CATALOG=dev\n\nBROKEN LINE\n", encoding="utf-8"
    )
    assert read_dotenv(dotenv) == {"LANDING_DIR": "from-dotenv", "UC_CATALOG": "dev"}
    s = Settings.from_env(env={"UC_CATALOG": "prod"}, dotenv_path=dotenv)
    assert s.landing_dir == Path("from-dotenv")
    assert s.uc_catalog == "prod"


def test_env_example_has_no_secret_values():
    example = Path(__file__).resolve().parents[1] / ".env.example"
    values = read_dotenv(example)
    assert "LANDING_DIR" in values and "STORAGE" in values
    for key in values:
        assert not any(word in key.upper() for word in ("SECRET", "TOKEN", "PASSWORD", "KEY"))
