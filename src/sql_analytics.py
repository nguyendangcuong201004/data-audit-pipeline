"""Relational SQL analytics on real synthetic tables.

This module creates a small relational schema with primary/foreign keys and
loads the synthetic product datasets into it. Every example is executed as SQL
by the database engine; Pandas is not used to replace JOIN/GROUP BY/CTE/window
queries. Only named, parameterised queries from this registry can be run.
"""
from __future__ import annotations

import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping, Sequence

import pandas as pd
from sqlalchemy import (
    Boolean,
    Column,
    Date,
    Float,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    func,
    select,
    text,
)
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from . import db
from .config import DATA_SYNTHETIC_DIR

ANALYTICS_SCHEMA = "public"
USERS_TABLE = "analytics_users"
EVENTS_TABLE = "analytics_funnel_events"
TRANSACTIONS_TABLE = "analytics_transactions"
EXPERIMENT_TABLE = "analytics_experiment_assignments"

metadata = MetaData()

users = Table(
    USERS_TABLE,
    metadata,
    Column("user_id", Integer, primary_key=True),
    Column("signup_date", Date, nullable=False),
    Column("country", String(32), nullable=False),
    Column("acquisition_channel", String(32), nullable=False),
    Column("device", String(32), nullable=False),
    Column("segment", String(32), nullable=False),
    Column("experiment_variant", String(16), nullable=False),
)

funnel_events = Table(
    EVENTS_TABLE,
    metadata,
    Column("event_id", Integer, primary_key=True, autoincrement=True),
    Column("user_id", Integer, ForeignKey(f"{USERS_TABLE}.user_id", ondelete="CASCADE"), nullable=False),
    Column("stage", String(32), nullable=False),
    Column("event_date", Date, nullable=False),
)

transactions = Table(
    TRANSACTIONS_TABLE,
    metadata,
    Column("transaction_id", Integer, primary_key=True, autoincrement=True),
    Column("user_id", Integer, ForeignKey(f"{USERS_TABLE}.user_id", ondelete="CASCADE"), nullable=False),
    Column("transaction_date", Date, nullable=False),
    Column("segment", String(32), nullable=False),
    Column("acquisition_channel", String(32), nullable=False),
    Column("country", String(32), nullable=False),
    Column("transaction_amount", Float, nullable=False),
    Column("revenue", Float, nullable=False),
    Column("acquisition_incentive_cost", Float, nullable=False),
)

experiment_assignments = Table(
    EXPERIMENT_TABLE,
    metadata,
    Column("user_id", Integer, ForeignKey(f"{USERS_TABLE}.user_id", ondelete="CASCADE"), primary_key=True),
    Column("experiment_variant", String(16), nullable=False),
    Column("activation", Boolean, nullable=False),
    Column("first_transaction", Boolean, nullable=False),
    Column("retained_day30", Boolean, nullable=False),
    Column("signup", Boolean, nullable=False),
    Column("verification", Boolean, nullable=False),
)

Index("ix_analytics_users_channel", users.c.acquisition_channel)
Index("ix_analytics_users_country", users.c.country)
Index("ix_analytics_events_user_stage", funnel_events.c.user_id, funnel_events.c.stage)
Index("ix_analytics_transactions_channel", transactions.c.acquisition_channel)
Index("ix_analytics_transactions_user", transactions.c.user_id)

_REQUIRED_COLUMNS = {
    USERS_TABLE: [
        "user_id",
        "signup_date",
        "country",
        "acquisition_channel",
        "device",
        "segment",
        "experiment_variant",
    ],
    EVENTS_TABLE: ["user_id", "stage", "event_date"],
    TRANSACTIONS_TABLE: [
        "user_id",
        "transaction_date",
        "segment",
        "acquisition_channel",
        "country",
        "transaction_amount",
        "revenue",
        "acquisition_incentive_cost",
    ],
    EXPERIMENT_TABLE: [
        "user_id",
        "experiment_variant",
        "activation",
        "first_transaction",
        "retained_day30",
        "signup",
        "verification",
    ],
}

_DATA_FILES = {
    USERS_TABLE: "users.csv",
    EVENTS_TABLE: "funnel_events.csv",
    TRANSACTIONS_TABLE: "transactions.csv",
    EXPERIMENT_TABLE: "experiment_assignments.csv",
}


@dataclass(frozen=True)
class QuerySpec:
    name: str
    description: str
    sql: str
    defaults: Mapping[str, Any] = field(default_factory=dict)
    demonstrates: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "description": self.description,
            "demonstrates": list(self.demonstrates),
            "parameters": dict(self.defaults),
        }


QUERY_SPECS: dict[str, QuerySpec] = {
    "select_filtered": QuerySpec(
        name="select_filtered",
        description="SELECT with WHERE filters and a bounded result set.",
        demonstrates=("SELECT", "WHERE"),
        defaults={"country": "UK", "segment": "mass_market", "limit": 20},
        sql=f"""
            SELECT user_id, signup_date, country, segment, acquisition_channel
            FROM {USERS_TABLE}
            WHERE country = :country AND segment = :segment
            ORDER BY user_id
            LIMIT :limit
        """,
    ),
    "inner_join_revenue": QuerySpec(
        name="inner_join_revenue",
        description="INNER JOIN users and transactions, aggregated by acquisition channel.",
        demonstrates=("INNER JOIN", "GROUP BY", "SUM", "AVG", "COUNT"),
        defaults={},
        sql=f"""
            SELECT
                u.acquisition_channel,
                COUNT(DISTINCT u.user_id) AS users,
                COUNT(t.transaction_id) AS transactions,
                ROUND(CAST(SUM(t.revenue) AS DECIMAL(18,2)), 2) AS total_revenue,
                ROUND(CAST(AVG(t.transaction_amount) AS DECIMAL(18,2)), 2) AS average_transaction_amount
            FROM {USERS_TABLE} AS u
            INNER JOIN {TRANSACTIONS_TABLE} AS t ON t.user_id = u.user_id
            GROUP BY u.acquisition_channel
            ORDER BY total_revenue DESC
        """,
    ),
    "left_join_conversion": QuerySpec(
        name="left_join_conversion",
        description="LEFT JOIN to count users without a transaction, by channel.",
        demonstrates=("LEFT JOIN", "COUNT", "GROUP BY"),
        defaults={},
        sql=f"""
            SELECT
                u.acquisition_channel,
                COUNT(*) AS users,
                COUNT(t.transaction_id) AS converted_users,
                COUNT(*) - COUNT(t.transaction_id) AS users_without_transaction
            FROM {USERS_TABLE} AS u
            LEFT JOIN {TRANSACTIONS_TABLE} AS t ON t.user_id = u.user_id
            GROUP BY u.acquisition_channel
            ORDER BY users DESC
        """,
    ),
    "group_by_having": QuerySpec(
        name="group_by_having",
        description="GROUP BY with HAVING on transaction count and average amount.",
        demonstrates=("GROUP BY", "HAVING", "AVG"),
        defaults={"min_transactions": 100, "min_average": 50.0},
        sql=f"""
            SELECT
                segment,
                COUNT(*) AS transactions,
                ROUND(CAST(AVG(transaction_amount) AS DECIMAL(18,2)), 2) AS average_amount
            FROM {TRANSACTIONS_TABLE}
            GROUP BY segment
            HAVING COUNT(*) >= :min_transactions
               AND AVG(transaction_amount) >= :min_average
            ORDER BY average_amount DESC
        """,
    ),
    "aggregate_summary": QuerySpec(
        name="aggregate_summary",
        description="COUNT/SUM/AVG/MIN/MAX over the transaction table.",
        demonstrates=("COUNT", "SUM", "AVG", "MIN", "MAX"),
        defaults={},
        sql=f"""
            SELECT
                COUNT(*) AS transactions,
                ROUND(CAST(SUM(transaction_amount) AS DECIMAL(18,2)), 2) AS total_amount,
                ROUND(CAST(AVG(transaction_amount) AS DECIMAL(18,2)), 2) AS average_amount,
                ROUND(CAST(MIN(transaction_amount) AS DECIMAL(18,2)), 2) AS minimum_amount,
                ROUND(CAST(MAX(transaction_amount) AS DECIMAL(18,2)), 2) AS maximum_amount
            FROM {TRANSACTIONS_TABLE}
        """,
    ),
    "above_average_users": QuerySpec(
        name="above_average_users",
        description="Subquery: users whose revenue exceeds the average user revenue.",
        demonstrates=("SUBQUERY",),
        defaults={"limit": 20},
        sql=f"""
            SELECT user_id, total_revenue
            FROM (
                SELECT user_id, ROUND(CAST(SUM(revenue) AS DECIMAL(18,2)), 2) AS total_revenue
                FROM {TRANSACTIONS_TABLE}
                GROUP BY user_id
            ) AS per_user
            WHERE total_revenue > (
                SELECT AVG(user_revenue)
                FROM (
                    SELECT SUM(revenue) AS user_revenue
                    FROM {TRANSACTIONS_TABLE}
                    GROUP BY user_id
                ) AS averages
            )
            ORDER BY total_revenue DESC
            LIMIT :limit
        """,
    ),
    "channel_retention_cte": QuerySpec(
        name="channel_retention_cte",
        description="CTE: verification and day-30 retention by acquisition channel.",
        demonstrates=("CTE", "LEFT JOIN", "GROUP BY"),
        defaults={},
        sql=f"""
            WITH user_outcomes AS (
                SELECT
                    u.user_id,
                    u.acquisition_channel,
                    MAX(CASE WHEN e.stage = 'verification' THEN 1 ELSE 0 END) AS verified,
                    MAX(CASE WHEN e.stage = 'retained_day30' THEN 1 ELSE 0 END) AS retained
                FROM {USERS_TABLE} AS u
                LEFT JOIN {EVENTS_TABLE} AS e ON e.user_id = u.user_id
                GROUP BY u.user_id, u.acquisition_channel
            )
            SELECT
                acquisition_channel,
                COUNT(*) AS users,
                SUM(verified) AS verified_users,
                ROUND(CAST(100.0 * SUM(verified) / COUNT(*) AS DECIMAL(18,2)), 2) AS verification_pct,
                SUM(retained) AS retained_users,
                ROUND(CAST(100.0 * SUM(retained) / COUNT(*) AS DECIMAL(18,2)), 2) AS retention_pct
            FROM user_outcomes
            GROUP BY acquisition_channel
            ORDER BY retention_pct DESC
        """,
    ),
    "revenue_rank_window": QuerySpec(
        name="revenue_rank_window",
        description="Window functions: rank and running revenue by country.",
        demonstrates=("WINDOW", "RANK", "SUM OVER"),
        defaults={"limit": 20},
        sql=f"""
            WITH per_user AS (
                SELECT
                    u.country,
                    u.user_id,
                    ROUND(CAST(SUM(t.revenue) AS DECIMAL(18,2)), 2) AS revenue
                FROM {USERS_TABLE} AS u
                INNER JOIN {TRANSACTIONS_TABLE} AS t ON t.user_id = u.user_id
                GROUP BY u.country, u.user_id
            )
            SELECT
                country,
                user_id,
                revenue,
                RANK() OVER (PARTITION BY country ORDER BY revenue DESC) AS revenue_rank,
                SUM(revenue) OVER (
                    PARTITION BY country
                    ORDER BY revenue DESC
                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                ) AS running_revenue
            FROM per_user
            ORDER BY country, revenue_rank
            LIMIT :limit
        """,
    ),
    "experiment_by_variant": QuerySpec(
        name="experiment_by_variant",
        description="Experiment conversion rates by variant from the assignment table.",
        demonstrates=("GROUP BY", "CASE", "COUNT"),
        defaults={},
        sql=f"""
            SELECT
                experiment_variant,
                COUNT(*) AS users,
                SUM(CASE WHEN verification THEN 1 ELSE 0 END) AS verified_users,
                ROUND(CAST(100.0 * SUM(CASE WHEN verification THEN 1 ELSE 0 END) / COUNT(*) AS DECIMAL(18,2)), 2) AS verification_pct,
                SUM(CASE WHEN first_transaction THEN 1 ELSE 0 END) AS converted_users,
                ROUND(CAST(100.0 * SUM(CASE WHEN first_transaction THEN 1 ELSE 0 END) / COUNT(*) AS DECIMAL(18,2)), 2) AS conversion_pct
            FROM {EXPERIMENT_TABLE}
            GROUP BY experiment_variant
            ORDER BY experiment_variant
        """,
    ),
}


def _assert_reset_allowed(engine: Engine) -> None:
    database = (engine.url.database or "").lower()
    if "test" not in database and os.environ.get("ALLOW_ANALYTICS_RESET") != "1":
        raise db.DatabaseError(
            "refusing to drop analytics tables outside a test database; "
            "set ALLOW_ANALYTICS_RESET=1 only if you are certain"
        )


def create_analytics_schema(engine: Engine) -> None:
    """Create the relational analytics tables and indexes if absent."""
    metadata.create_all(engine, checkfirst=True)


def drop_analytics_schema(engine: Engine) -> None:
    """Drop only the analytics tables; guarded to test databases by default."""
    _assert_reset_allowed(engine)
    metadata.drop_all(engine, checkfirst=True)


def _table_count(engine: Engine, table: Table) -> int:
    with engine.connect() as conn:
        return int(conn.execute(select(func.count()).select_from(table)).scalar_one())


def load_analytics_data(
    engine: Engine,
    data_dir: str | Path | None = None,
    *,
    force: bool = False,
) -> dict[str, Any]:
    """Load the synthetic CSVs into the relational tables if they are empty."""
    directory = Path(data_dir or DATA_SYNTHETIC_DIR)
    counts: dict[str, int] = {}
    loaded: list[str] = []
    tables = [USERS_TABLE, EVENTS_TABLE, TRANSACTIONS_TABLE, EXPERIMENT_TABLE]
    if force:
        if not os.environ.get("ALLOW_ANALYTICS_RESET") and "test" not in (engine.url.database or "").lower():
            raise db.DatabaseError("force reload requires a test database or ALLOW_ANALYTICS_RESET=1")
        # Delete children before parents so foreign keys remain satisfied.
        with engine.begin() as conn:
            for table_name in reversed(tables):
                conn.execute(metadata.tables[table_name].delete())
    for table_name in tables:
        table = metadata.tables[table_name]
        existing = _table_count(engine, table)
        if existing:
            counts[table_name] = existing
            continue
        path = directory / _DATA_FILES[table_name]
        if not path.exists():
            raise db.DatabaseError(f"missing synthetic dataset: {path}")
        frame = pd.read_csv(path)
        missing = [column for column in _REQUIRED_COLUMNS[table_name] if column not in frame.columns]
        if missing:
            raise db.DatabaseError(f"{path.name} is missing columns: {missing}")
        subset = frame.loc[:, _REQUIRED_COLUMNS[table_name]].copy()
        if "signup_date" in subset:
            subset["signup_date"] = pd.to_datetime(subset["signup_date"]).dt.date
        if "event_date" in subset:
            subset["event_date"] = pd.to_datetime(subset["event_date"]).dt.date
        if "transaction_date" in subset:
            subset["transaction_date"] = pd.to_datetime(subset["transaction_date"]).dt.date
        try:
            db.write_dataframe(
                engine,
                subset,
                table_name,
                if_exists="append",
                chunksize=2000,
            )
        except db.DatabaseError as exc:
            raise db.DatabaseError(f"loading {table_name} failed: {exc}") from exc
        counts[table_name] = len(subset)
        loaded.append(table_name)
    return {"tables": counts, "loaded": loaded, "source_dir": str(directory)}


def ensure_analytics_schema(
    engine: Engine,
    data_dir: str | Path | None = None,
    *,
    load: bool = True,
    force: bool = False,
    reset: bool = False,
) -> dict[str, Any]:
    """Create tables and optionally load the synthetic relational data."""
    if reset:
        drop_analytics_schema(engine)
    create_analytics_schema(engine)
    if load:
        result = load_analytics_data(engine, data_dir, force=force)
    else:
        result = {"tables": {}, "loaded": [], "source_dir": str(data_dir or DATA_SYNTHETIC_DIR)}
    return {
        "created": True,
        "loaded": result["loaded"],
        "tables": result["tables"],
    }


def query_catalog() -> list[dict[str, Any]]:
    """List named, trusted queries and their parameters."""
    return [spec.to_dict() for spec in QUERY_SPECS.values()]


def _validate_params(spec: QuerySpec, params: Mapping[str, Any] | None) -> dict[str, Any]:
    supplied = dict(params or {})
    unknown = set(supplied) - set(spec.defaults)
    if unknown:
        raise db.DatabaseError(
            f"unknown parameters for query {spec.name!r}: {sorted(unknown)}; "
            f"allowed: {sorted(spec.defaults)}"
        )
    merged = {**dict(spec.defaults), **supplied}
    for key in ("limit", "min_transactions"):
        if key in merged:
            value = merged[key]
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise db.DatabaseError(f"parameter {key!r} must be a non-negative integer")
    return merged


def run_query(
    engine: Engine,
    name: str,
    params: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Execute one named, parameterised query and return rows as JSON-safe dicts."""
    if name not in QUERY_SPECS:
        raise db.DatabaseError(
            f"unknown query {name!r}; available: {sorted(QUERY_SPECS)}"
        )
    spec = QUERY_SPECS[name]
    bound = _validate_params(spec, params)
    started = time.perf_counter()
    try:
        with engine.connect() as conn:
            result = conn.execute(text(spec.sql), bound)
            columns = list(result.keys())
            rows = [dict(row) for row in result.mappings()]
    except SQLAlchemyError as exc:
        raise db.DatabaseError(f"query {name!r} failed: {exc}") from exc
    from .serialization import to_jsonable

    return {
        "query": spec.name,
        "description": spec.description,
        "demonstrates": list(spec.demonstrates),
        "parameters": to_jsonable(bound),
        "columns": columns,
        "rows": to_jsonable(rows),
        "row_count": len(rows),
        "duration_ms": round((time.perf_counter() - started) * 1000, 2),
    }


def run_all_queries(engine: Engine) -> dict[str, dict[str, Any]]:
    """Run every registered query; useful for a demo or CI verification."""
    return {name: run_query(engine, name) for name in QUERY_SPECS}


def sql_analytics_report(engine: Engine) -> dict[str, Any]:
    """Run the catalog plus schema inspection, returning one JSON-safe document."""
    from .serialization import to_jsonable

    return to_jsonable(
        {
            "catalog": query_catalog(),
            "results": run_all_queries(engine),
            "schema": db.inspect_schema(engine, USERS_TABLE),
        }
    )
