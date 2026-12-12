from __future__ import annotations

import uuid

import pandas as pd
import pytest
from sqlalchemy import text

from src import db


@pytest.mark.postgres
def test_dataframe_roundtrip_and_profile(postgres_engine) -> None:
    table = f"test_frame_{uuid.uuid4().hex[:8]}"
    frame = pd.DataFrame({"id": [1, 2, 3], "name": ["a", "b", "c"], "value": [1.5, None, 3.0]})
    assert db.write_dataframe(postgres_engine, frame, table, if_exists="replace") == 3
    loaded = db.read_dataframe(
        postgres_engine,
        table,
        filters=[{"column": "id", "op": "gte", "value": 2}],
        order_by="id",
        descending=True,
        limit=1,
    )
    assert loaded["id"].tolist() == [3]
    schema = db.inspect_schema(postgres_engine, table)
    assert {column["name"] for column in schema["columns"]} == {"id", "name", "value"}
    profile = db.profile_table(postgres_engine, table)
    assert profile["row_count"] == 3
    assert profile["columns"]["value"]["null_count"] == 1


@pytest.mark.postgres
def test_batch_insert(postgres_engine) -> None:
    table = f"test_batch_{uuid.uuid4().hex[:8]}"
    rows = [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
    db.write_dataframe(postgres_engine, pd.DataFrame(rows), table, if_exists="replace")
    assert db.batch_insert(postgres_engine, table, [{"id": 3, "name": "c"}]) == 1
    loaded = db.read_dataframe(postgres_engine, table)
    assert len(loaded) == 3


@pytest.mark.postgres
def test_transaction_rollback(postgres_engine) -> None:
    table = f"test_rollback_{uuid.uuid4().hex[:8]}"
    with pytest.raises(RuntimeError):
        with db.transaction(postgres_engine) as conn:
            conn.execute(text(f"CREATE TABLE {table} (id INTEGER)"))
            raise RuntimeError("rollback")
    assert not db.inspect(postgres_engine).has_table(table)


def test_identifier_validation() -> None:
    with pytest.raises(db.DatabaseError):
        db.validate_identifier("bad name; DROP TABLE users")
    with pytest.raises(db.DatabaseError):
        db.validate_identifier("pg_catalog")
    assert db.validate_identifier("safe_table_1") == "safe_table_1"


@pytest.mark.postgres
def test_invalid_table_raises(postgres_engine) -> None:
    with pytest.raises(db.DatabaseError):
        db.read_dataframe(postgres_engine, "table_that_does_not_exist")
    with pytest.raises(db.DatabaseError):
        db.fetch_recent(postgres_engine, "users", limit=5)
