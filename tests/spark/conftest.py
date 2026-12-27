"""One local Spark session for all the Spark tests."""

from __future__ import annotations

import os
import shutil

import pytest


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    if not (os.environ.get("JAVA_HOME") or shutil.which("java")):
        pytest.skip("Java isn't installed")
    from pyspark.sql import SparkSession

    if os.environ.get("DQPARITY_TEST_CONNECT"):
        # Spark Connect is what Databricks serverless runs on. Needs Spark 4 and pyspark[connect].
        session = SparkSession.builder.remote("local[2]").getOrCreate()
        session.conf.set("spark.sql.session.timeZone", "UTC")
    else:
        session = (
            SparkSession.builder.master("local[2]")
            .appName("dqparity-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.driver.memory", "1g")
            .getOrCreate()
        )
    yield session
    session.stop()
