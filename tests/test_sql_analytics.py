from __future__ import annotations

import pytest

from src import db, sql_analytics


@pytest.mark.postgres
def test_analytics_tables_have_foreign_keys(analytics_engine) -> None:
    schema = db.inspect_schema(analytics_engine, sql_analytics.TRANSACTIONS_TABLE)
    assert schema["primary_key"] == ["transaction_id"]
    assert schema["foreign_keys"]
    assert schema["foreign_keys"][0]["referred_table"] == sql_analytics.USERS_TABLE


@pytest.mark.postgres
def test_all_registered_queries_execute(analytics_engine) -> None:
    results = sql_analytics.run_all_queries(analytics_engine)
    assert set(results) == set(sql_analytics.QUERY_SPECS)
    for name, result in results.items():
        assert result["row_count"] >= 1, name
        assert result["columns"]
    assert results["inner_join_revenue"]["row_count"] == 5
    assert results["channel_retention_cte"]["row_count"] == 5
    assert results["revenue_rank_window"]["row_count"] == 20


@pytest.mark.postgres
def test_query_parameters_are_validated(analytics_engine) -> None:
    result = sql_analytics.run_query(
        analytics_engine, "select_filtered", {"country": "UK", "segment": "mass_market", "limit": 3}
    )
    assert result["row_count"] <= 3
    with pytest.raises(db.DatabaseError, match="unknown parameters"):
        sql_analytics.run_query(analytics_engine, "select_filtered", {"injection": "x"})
    with pytest.raises(db.DatabaseError, match="unknown query"):
        sql_analytics.run_query(analytics_engine, "DROP TABLE users")


@pytest.mark.postgres
def test_cte_and_window_columns(analytics_engine) -> None:
    cte = sql_analytics.run_query(analytics_engine, "channel_retention_cte")
    assert {"verification_pct", "retention_pct"}.issubset(cte["columns"])
    window = sql_analytics.run_query(analytics_engine, "revenue_rank_window", {"limit": 5})
    assert {"revenue_rank", "running_revenue"}.issubset(window["columns"])
    for row in window["rows"]:
        assert row["revenue_rank"] >= 1


@pytest.mark.postgres
def test_query_catalog(analytics_engine) -> None:
    catalog = sql_analytics.query_catalog()
    assert len(catalog) >= 8
    assert any("WINDOW" in item["demonstrates"] for item in catalog)
    assert any("CTE" in item["demonstrates"] for item in catalog)
