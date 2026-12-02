"""Pytest configuration file for PySpark testing."""

from collections.abc import Generator

import pytest
import setuptools  # noqa: F401  # Registers distutils shim for databricks-connect on Python 3.12
from databricks.connect import DatabricksSession
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark() -> Generator[SparkSession, None, None]:
    """Fixture for a serverless DatabricksSession instance for testing."""
    spark_serverless_session = DatabricksSession.builder.serverless(True).getOrCreate()
    yield spark_serverless_session
    spark_serverless_session.stop()
