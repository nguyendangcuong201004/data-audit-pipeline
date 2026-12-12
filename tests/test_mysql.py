from __future__ import annotations

import os
import uuid

import pandas as pd
import pytest

from src import db, sql_analytics


@pytest.mark.mysql
def test_mysql_dataframe_roundtrip() -> None:
    url = os.environ.get("MYSQL_TEST_URL")
    if not url:
        pytest.skip("MYSQL_TEST_URL is not configured")
    pytest.importorskip("pymysql")
    if "test" not in url.lower():
        pytest.fail("MYSQL_TEST_URL must point at a test database")
    engine = db.get_engine(url)
    table = f"test_mysql_{uuid.uuid4().hex[:8]}"
    try:
        frame = pd.DataFrame({"id": [1, 2], "name": ["a", "b"], "value": [1.5, 2.5]})
        assert db.write_dataframe(engine, frame, table, if_exists="replace") == 2
        loaded = db.read_dataframe(
            engine,
            table,
            filters=[{"column": "id", "op": "eq", "value": 2}],
        )
        assert loaded["name"].tolist() == ["b"]
        schema = db.inspect_schema(engine, table)
        assert schema["table"] == table
    finally:
        engine.dispose()


@pytest.mark.mysql
def test_mysql_sql_analytics() -> None:
    url = os.environ.get("MYSQL_TEST_URL")
    if not url:
        pytest.skip("MYSQL_TEST_URL is not configured")
    pytest.importorskip("pymysql")
    engine = db.get_engine(url)
    try:
        loaded = sql_analytics.ensure_analytics_schema(engine, reset=True)
        assert loaded["tables"][sql_analytics.USERS_TABLE] == 5000
        retention = sql_analytics.run_query(engine, "channel_retention_cte")
        assert retention["row_count"] == 5
        window = sql_analytics.run_query(engine, "revenue_rank_window", {"limit": 5})
        assert window["row_count"] == 5
        assert "revenue_rank" in window["columns"]
    finally:
        engine.dispose()
