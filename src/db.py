"""PostgreSQL persistence and generic SQLAlchemy DataFrame access.

The legacy history tables (quality/profiling/anomaly/experiment runs) are kept
exactly as before. On top of them this module adds validated DataFrame
read/write helpers, schema inspection, transactions and profiling. Identifiers
are validated and values are always bound parameters; no user input is
concatenated into SQL.

PostgreSQL remains the primary database. MySQL can be used through SQLAlchemy
for DataFrame operations with the optional PyMySQL driver; the legacy history
schema below is PostgreSQL-specific.
"""
from __future__ import annotations

import json
import re
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Iterator, Mapping, Optional, Sequence

import pandas as pd
from sqlalchemy import (
    MetaData,
    Table,
    create_engine,
    func,
    inspect,
    select,
    text,
)
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import SQLAlchemyError

from .config import DATABASE_URL

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_RESERVED_PREFIXES = ("pg_", "information_schema", "mysql", "performance_schema", "sys")
_ALLOWED_RUN_TABLES = {"quality_runs", "profiling_runs", "anomaly_runs", "experiment_runs"}
_FILTER_OPS = {"eq", "ne", "gt", "gte", "lt", "lte", "in", "not_in", "is_null", "not_null"}

_SCHEMA = """
CREATE TABLE IF NOT EXISTS quality_runs (
    id SERIAL PRIMARY KEY,
    dataset_name VARCHAR(100) NOT NULL,
    run_at TIMESTAMP NOT NULL,
    quality_score FLOAT NOT NULL,
    report_json JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS profiling_runs (
    id SERIAL PRIMARY KEY,
    dataset_name VARCHAR(100) NOT NULL,
    run_at TIMESTAMP NOT NULL,
    row_count INTEGER NOT NULL,
    column_count INTEGER NOT NULL,
    profile_json JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS anomaly_runs (
    id SERIAL PRIMARY KEY,
    dataset_name VARCHAR(100) NOT NULL,
    column_name VARCHAR(100) NOT NULL,
    run_at TIMESTAMP NOT NULL,
    rows_flagged INTEGER NOT NULL,
    result_json JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS experiment_runs (
    id SERIAL PRIMARY KEY,
    outcome_metric VARCHAR(100) NOT NULL,
    run_at TIMESTAMP NOT NULL,
    p_value FLOAT NOT NULL,
    significant BOOLEAN NOT NULL,
    result_json JSONB NOT NULL
);
"""


class DatabaseError(Exception):
    """A database operation failed or was rejected."""


@dataclass(frozen=True)
class FilterCondition:
    column: str
    op: str
    value: Any = None

    @classmethod
    def from_dict(cls, spec: Mapping[str, Any]) -> "FilterCondition":
        unknown = set(spec) - {"column", "op", "value"}
        if unknown:
            raise DatabaseError(f"filter has unknown keys: {sorted(unknown)}")
        column, op = spec.get("column"), spec.get("op", "eq")
        if not isinstance(column, str) or not column:
            raise DatabaseError("filter.column is required")
        if op not in _FILTER_OPS:
            raise DatabaseError(f"filter.op must be one of {sorted(_FILTER_OPS)}")
        value = spec.get("value")
        if op in {"in", "not_in"} and not isinstance(value, (list, tuple)):
            raise DatabaseError(f"filter {op} requires a list value")
        return cls(column=column, op=str(op), value=value)


def get_engine(database_url: Optional[str] = None, **kwargs: Any) -> Engine:
    """Create a PostgreSQL (or other SQLAlchemy) engine with connection health checks."""
    options = {"pool_pre_ping": True, **kwargs}
    return create_engine(database_url or DATABASE_URL, **options)


def _dialect(engine: Engine) -> str:
    return engine.dialect.name


def init_db(engine: Engine) -> None:
    """Create the legacy history tables (PostgreSQL only)."""
    if _dialect(engine) != "postgresql":
        raise DatabaseError(
            "the legacy history schema uses PostgreSQL JSONB/SERIAL; use PostgreSQL "
            "for this runner or use the generic DataFrame helpers with MySQL"
        )
    with engine.begin() as conn:
        for statement in _SCHEMA.strip().split(";\n\n"):
            if statement.strip():
                conn.execute(text(statement))


def database_health(engine: Engine) -> dict[str, Any]:
    """Verify connectivity with a parameter-free probe."""
    with engine.connect() as conn:
        value = conn.execute(text("SELECT 1")).scalar_one()
    return {"ok": value == 1, "dialect": _dialect(engine), "database": engine.url.database}


def validate_identifier(name: str, *, kind: str = "identifier") -> str:
    """Validate a SQL identifier before using SQLAlchemy quoting."""
    if not isinstance(name, str) or not _IDENTIFIER_RE.fullmatch(name):
        raise DatabaseError(
            f"invalid {kind} {name!r}: expected letters, digits and underscores "
            "starting with a letter or underscore (max 63 characters)"
        )
    lowered = name.lower()
    if any(lowered.startswith(prefix) for prefix in _RESERVED_PREFIXES):
        raise DatabaseError(f"reserved {kind} names are not allowed: {name!r}")
    return name


def _validate_table(table: str) -> str:
    return validate_identifier(table, kind="table name")


def _validate_schema(schema: str | None) -> str | None:
    return validate_identifier(schema, kind="schema name") if schema else None


def _reflect(engine: Engine, table: str, schema: str | None = None) -> Table:
    name = _validate_table(table)
    metadata = MetaData()
    try:
        return Table(name, metadata, autoload_with=engine, schema=_validate_schema(schema))
    except SQLAlchemyError as exc:
        raise DatabaseError(f"cannot inspect table {name!r}: {exc}") from exc


def write_dataframe(
    engine: Engine,
    dataframe: pd.DataFrame,
    table: str,
    *,
    schema: str | None = None,
    if_exists: str = "append",
    chunksize: int = 1000,
    index: bool = False,
    method: str | None = "multi",
) -> int:
    """Write a DataFrame inside one transaction and return the row count."""
    if not isinstance(dataframe, pd.DataFrame):
        raise TypeError("dataframe must be a pandas DataFrame")
    if if_exists not in {"fail", "replace", "append"}:
        raise DatabaseError("if_exists must be 'fail', 'replace' or 'append'")
    if chunksize < 1:
        raise DatabaseError("chunksize must be positive")
    table_name = _validate_table(table)
    schema_name = _validate_schema(schema)
    columns = [str(column) for column in dataframe.columns]
    for column in columns:
        validate_identifier(column, kind="column name")
    if len(set(columns)) != len(columns):
        raise DatabaseError("DataFrame has duplicate column names")
    if dataframe.empty and if_exists == "append":
        if not inspect(engine).has_table(table_name, schema=schema_name):
            raise DatabaseError("cannot append an empty DataFrame to a table that does not exist")
        return 0
    try:
        with engine.begin() as conn:
            dataframe.to_sql(
                name=table_name,
                con=conn,
                schema=schema_name,
                if_exists=if_exists,
                index=index,
                chunksize=int(chunksize),
                method=method,
            )
    except SQLAlchemyError as exc:
        raise DatabaseError(f"writing DataFrame to {table_name!r} failed: {exc}") from exc
    return int(len(dataframe))


def read_dataframe(
    engine: Engine,
    table: str,
    *,
    schema: str | None = None,
    columns: Sequence[str] | None = None,
    filters: Sequence[FilterCondition | Mapping[str, Any]] | None = None,
    order_by: str | None = None,
    descending: bool = False,
    limit: int | None = None,
) -> pd.DataFrame:
    """Read a table with validated identifiers and bound filter values."""
    if limit is not None and limit < 0:
        raise DatabaseError("limit must be non-negative")
    table_object = _reflect(engine, table, schema)
    selected_columns = []
    if columns:
        for column in columns:
            validate_identifier(column, kind="column name")
            if column not in table_object.c:
                raise DatabaseError(f"column {column!r} not found in table {table!r}")
            selected_columns.append(table_object.c[column])
    statement = select(*selected_columns) if selected_columns else select(table_object)
    parsed_filters = [
        item if isinstance(item, FilterCondition) else FilterCondition.from_dict(item)
        for item in (filters or [])
    ]
    for item in parsed_filters:
        validate_identifier(item.column, kind="column name")
        if item.column not in table_object.c:
            raise DatabaseError(f"filter column {item.column!r} not found in table {table!r}")
        column = table_object.c[item.column]
        try:
            if item.op == "eq":
                statement = statement.where(column == item.value)
            elif item.op == "ne":
                statement = statement.where(column != item.value)
            elif item.op == "gt":
                statement = statement.where(column > item.value)
            elif item.op == "gte":
                statement = statement.where(column >= item.value)
            elif item.op == "lt":
                statement = statement.where(column < item.value)
            elif item.op == "lte":
                statement = statement.where(column <= item.value)
            elif item.op == "in":
                statement = statement.where(column.in_(list(item.value)))
            elif item.op == "not_in":
                statement = statement.where(column.notin_(list(item.value)))
            elif item.op == "is_null":
                statement = statement.where(column.is_(None))
            elif item.op == "not_null":
                statement = statement.where(column.is_not(None))
        except (TypeError, ValueError) as exc:
            raise DatabaseError(f"invalid filter on {item.column!r}: {exc}") from exc
    if order_by:
        validate_identifier(order_by, kind="order-by column")
        if order_by not in table_object.c:
            raise DatabaseError(f"order_by column {order_by!r} not found")
        statement = statement.order_by(table_object.c[order_by].desc() if descending else table_object.c[order_by].asc())
    if limit is not None:
        statement = statement.limit(int(limit))
    try:
        with engine.connect() as conn:
            result = conn.execute(statement)
            return pd.DataFrame(result.fetchall(), columns=list(result.keys()))
    except SQLAlchemyError as exc:
        raise DatabaseError(f"reading table {table!r} failed: {exc}") from exc


def batch_insert(
    engine: Engine,
    table: str,
    rows: Sequence[Mapping[str, Any]],
    *,
    schema: str | None = None,
    chunksize: int = 1000,
) -> int:
    """Insert mapping rows using the validated DataFrame writer."""
    if not rows:
        return 0
    dataframe = pd.DataFrame(list(rows))
    return write_dataframe(
        engine,
        dataframe,
        table,
        schema=schema,
        if_exists="append",
        chunksize=chunksize,
    )


def inspect_schema(engine: Engine, table: str | None = None, *, schema: str | None = None) -> dict[str, Any]:
    """Inspect tables, columns, primary keys, foreign keys and indexes."""
    inspector = inspect(engine)
    schema_name = _validate_schema(schema)
    if table is None:
        names = inspector.get_table_names(schema=schema_name)
        return {"schema": schema_name, "tables": sorted(names), "count": len(names)}
    table_name = _validate_table(table)
    if not inspector.has_table(table_name, schema=schema_name):
        raise DatabaseError(f"table {table_name!r} not found")
    columns = []
    primary_key = inspector.get_pk_constraint(table_name, schema=schema_name).get("constrained_columns", [])
    for column in inspector.get_columns(table_name, schema=schema_name):
        columns.append(
            {
                "name": column.get("name"),
                "type": str(column.get("type")),
                "nullable": bool(column.get("nullable", True)),
                "default": None if column.get("default") is None else str(column.get("default")),
                "primary_key": column.get("name") in primary_key,
            }
        )
    foreign_keys = [
        {
            "name": fk.get("name"),
            "columns": list(fk.get("constrained_columns") or []),
            "referred_table": fk.get("referred_table"),
            "referred_columns": list(fk.get("referred_columns") or []),
        }
        for fk in inspector.get_foreign_keys(table_name, schema=schema_name)
    ]
    indexes = [
        {
            "name": index.get("name"),
            "columns": list(index.get("column_names") or []),
            "unique": bool(index.get("unique", False)),
        }
        for index in inspector.get_indexes(table_name, schema=schema_name)
    ]
    return {
        "schema": schema_name,
        "table": table_name,
        "columns": columns,
        "primary_key": list(primary_key),
        "foreign_keys": foreign_keys,
        "indexes": indexes,
    }


def profile_table(engine: Engine, table: str, *, schema: str | None = None) -> dict[str, Any]:
    """Row count, null counts and distinct counts computed in SQL."""
    table_object = _reflect(engine, table, schema)
    statements = [func.count().label("row_count")]
    for column in table_object.columns:
        statements.append(func.count(column).label(f"non_null__{column.name}"))
        statements.append(func.count(func.distinct(column)).label(f"distinct__{column.name}"))
    statement = select(*statements).select_from(table_object)
    try:
        with engine.connect() as conn:
            row = conn.execute(statement).mappings().one()
    except SQLAlchemyError as exc:
        raise DatabaseError(f"profiling table {table!r} failed: {exc}") from exc
    row_count = int(row["row_count"])
    columns = {}
    for column in table_object.columns:
        non_null = int(row[f"non_null__{column.name}"])
        columns[str(column.name)] = {
            "non_null": non_null,
            "null_count": row_count - non_null,
            "null_pct": round(100 * (row_count - non_null) / row_count, 2) if row_count else 0.0,
            "distinct": int(row[f"distinct__{column.name}"]),
            "dtype": str(column.type),
        }
    return {"table": str(table), "row_count": row_count, "columns": columns}


@contextmanager
def transaction(engine: Engine) -> Iterator[Connection]:
    """Yield a connection inside a transaction; rollback on exception."""
    with engine.begin() as conn:
        yield conn


# ---------------------------------------------------------------------------
# Legacy history writers/readers
# ---------------------------------------------------------------------------
def save_quality_run(engine: Engine, dataset_name: str, report: dict[str, Any]) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO quality_runs (dataset_name, run_at, quality_score, report_json)
                VALUES (:name, :run_at, :score, CAST(:report AS JSONB))
                """
            ),
            {
                "name": dataset_name,
                "run_at": datetime.now(),
                "score": report["quality_score"],
                "report": json.dumps(report),
            },
        )


def save_profiling_run(engine: Engine, dataset_name: str, profile: dict[str, Any]) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO profiling_runs (dataset_name, run_at, row_count, column_count, profile_json)
                VALUES (:name, :run_at, :rows, :cols, CAST(:profile AS JSONB))
                """
            ),
            {
                "name": dataset_name,
                "run_at": datetime.now(),
                "rows": profile["row_count"],
                "cols": profile["column_count"],
                "profile": json.dumps(profile),
            },
        )


def save_anomaly_run(engine: Engine, dataset_name: str, column: str, result: dict[str, Any]) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO anomaly_runs (dataset_name, column_name, run_at, rows_flagged, result_json)
                VALUES (:name, :col, :run_at, :flagged, CAST(:result AS JSONB))
                """
            ),
            {
                "name": dataset_name,
                "col": column,
                "run_at": datetime.now(),
                "flagged": result["rows_flagged"],
                "result": json.dumps(result),
            },
        )


def save_experiment_run(engine: Engine, result: dict[str, Any]) -> None:
    if "error" in result or result.get("p_value") is None:
        return
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO experiment_runs (outcome_metric, run_at, p_value, significant, result_json)
                VALUES (:metric, :run_at, :p, :sig, CAST(:result AS JSONB))
                """
            ),
            {
                "metric": result["outcome_metric"],
                "run_at": datetime.now(),
                "p": result["p_value"],
                "sig": result["significant_at_alpha"],
                "result": json.dumps(result),
            },
        )


def fetch_recent(engine: Engine, table: str, limit: int = 20) -> list[dict[str, Any]]:
    """Fetch recent history rows from an allow-listed table."""
    if table not in _ALLOWED_RUN_TABLES:
        raise DatabaseError(f"table must be one of {sorted(_ALLOWED_RUN_TABLES)}")
    if limit < 1 or limit > 1000:
        raise DatabaseError("limit must be between 1 and 1000")
    with engine.connect() as conn:
        result = conn.execute(
            text(f"SELECT * FROM {table} ORDER BY run_at DESC LIMIT :limit"),
            {"limit": int(limit)},
        )
        return [dict(row._mapping) for row in result]
