"""Shared pytest fixtures.

PostgreSQL/Spark/HDFS tests skip cleanly when the optional service is absent,
unless the corresponding REQUIRE_* variable is set (CI), in which case they
fail rather than silently skipping.
"""
from __future__ import annotations

import os
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from src.config import TEST_DATABASE_URL
from src.datasets import DatasetWorkspace


@pytest.fixture
def workspace(tmp_path: Path) -> DatasetWorkspace:
    return DatasetWorkspace(tmp_path / "workspace")


@pytest.fixture
def sample_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "id": [1, 2, 3, 4, 5],
            "country": ["VN", "VN", "US", "UK", "US"],
            "channel": ["organic", "paid", "organic", "referral", "organic"],
            "amount": [10.0, 20.0, 30.0, 40.0, 50.0],
            "quantity": [1, 2, 3, 4, 5],
            "active": [True, False, True, True, False],
            "signup_date": pd.to_datetime(
                ["2026-01-01", "2026-01-02", "2026-02-01", "2026-02-02", "2026-03-01"]
            ).astype(str),
        }
    )


@pytest.fixture
def dirty_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "id": [1, 2, 2, 4, None],
            "amount": [10.0, None, 30.0, -5.0, 50.0],
            "country": [" VN ", "vn", "VN", "US", None],
            "signup_date": ["2026-01-01", "2026-01-02", "bad", "2026-02-01", "2026-02-02"],
            "flag": ["yes", "no", "yes", "no", "maybe"],
        }
    )


@pytest.fixture(scope="session")
def postgres_engine():
    if os.environ.get("SKIP_POSTGRES") == "1":
        pytest.skip("PostgreSQL tests disabled with SKIP_POSTGRES=1")
    url = os.environ.get("TEST_DATABASE_URL", TEST_DATABASE_URL)
    database = url.rsplit("/", 1)[-1].split("?", 1)[0]
    if "test" not in database.lower():
        pytest.fail("TEST_DATABASE_URL must point at a database whose name contains 'test'")
    required = os.environ.get("REQUIRE_POSTGRES") == "1"
    try:
        engine = create_engine(url, pool_pre_ping=True)
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as exc:  # noqa: BLE001 - environment probe
        if required:
            pytest.fail(f"PostgreSQL is required but unavailable: {exc}")
        pytest.skip(f"PostgreSQL unavailable: {exc}")
    yield engine
    engine.dispose()


@pytest.fixture(scope="session")
def analytics_engine(postgres_engine):
    from src import db, sql_analytics

    db.init_db(postgres_engine)
    sql_analytics.ensure_analytics_schema(postgres_engine, reset=True)
    yield postgres_engine


@pytest.fixture(scope="session")
def spark_session():
    pytest.importorskip("pyspark", reason="PySpark is an optional dependency")
    from src.distributed.spark import SparkConfig, create_spark_session

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    session = create_spark_session(
        SparkConfig(master="local[2]", app_name="data-audit-tests", shuffle_partitions=2)
    )
    yield session
    session.stop()
