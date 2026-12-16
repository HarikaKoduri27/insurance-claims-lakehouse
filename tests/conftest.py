import os

import pytest


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """Local Delta-enabled Spark session.

    Skipped where Spark cannot start (e.g. Windows without Hadoop binaries). CI and the
    Docker image set REQUIRE_SPARK=1, so there a failure to start is a test failure.
    """
    required = os.environ.get("REQUIRE_SPARK") == "1"
    try:
        from claims_lakehouse.bronze.spark_io import get_spark
        from claims_lakehouse.config import Settings

        base = tmp_path_factory.mktemp("spark")
        settings = Settings.from_env(env={"LAKEHOUSE_DIR": str(base)}, dotenv_path=None)
        session = get_spark(settings)
        # Prove Delta writes work here (fails on Windows without winutils).
        session.range(1).write.format("delta").save(str(base / "probe"))
    except Exception as exc:
        if required:
            raise
        pytest.skip(f"Spark/Delta unavailable here: {type(exc).__name__}: {str(exc)[:160]}")
    yield session
    session.stop()
