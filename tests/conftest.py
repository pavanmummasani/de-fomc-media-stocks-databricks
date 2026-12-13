"""Shared fixtures.

The ``spark`` fixture picks its backend from the installed dependency group:

- ``connect`` (default on laptops): Databricks Connect to your workspace's
  serverless compute. Needs ``databricks auth login``; otherwise Spark
  tests are skipped with a message.
- ``spark`` (CI): local PySpark on the JVM (Java 17).
"""

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    """Let `poe test-integration` pass while a project has no integration tests."""
    if (
        exitstatus == pytest.ExitCode.NO_TESTS_COLLECTED
        and session.config.option.markexpr == "integration"
    ):
        session.exitstatus = pytest.ExitCode.OK


def _connect_session() -> SparkSession | None:
    """Return a Databricks Connect session, or None if Connect is not installed."""
    # Imported here: the `connect` group is optional (absent in CI).
    try:
        from databricks.connect import DatabricksSession  # noqa: PLC0415
        from databricks.sdk.core import Config  # noqa: PLC0415
    except ImportError:
        return None

    try:
        config = Config()
    except ValueError:
        pytest.skip("No Databricks login in the DEFAULT profile (see README Setup)")

    if not (config.cluster_id or config.serverless_compute_id):
        # Set here: the builder rejects .serverless() together with sdkConfig().
        config.serverless_compute_id = "auto"
    session: SparkSession = DatabricksSession.builder.sdkConfig(config).getOrCreate()
    return session


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """One Spark session for the whole test run."""
    session = _connect_session()
    if session is not None:
        # Not stopped: serverless sessions end on their own, and stop() on an
        # expired session raises and would fail an otherwise green run.
        yield session
        return

    local = (
        SparkSession.builder.master("local[1]")
        .appName("tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield local
    local.stop()
