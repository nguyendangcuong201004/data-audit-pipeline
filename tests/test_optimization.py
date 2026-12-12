from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.optimization import (
    OptimizationError,
    chunked_aggregate,
    memory_report,
    optimize_dataframe,
    read_parquet,
    write_parquet,
)


def test_memory_report() -> None:
    df = pd.DataFrame({"a": np.arange(100), "b": ["x"] * 100})
    report = memory_report(df)
    assert report["rows"] == 100
    assert report["total_bytes"] > 0
    assert report["per_column"]["b"]["dtype"] == "object"


def test_integer_and_float_downcast() -> None:
    df = pd.DataFrame(
        {
            "small": np.array([1, 2, 3], dtype="int64"),
            "float": np.array([1.5, 2.5, 3.5], dtype="float64"),
        }
    )
    result = optimize_dataframe(df)
    assert str(result.data["small"].dtype) == "int8"
    assert str(result.data["float"].dtype) == "float32"
    assert result.report["saved_bytes"] > 0


def test_category_optimization() -> None:
    df = pd.DataFrame({"country": ["VN", "US", "UK"] * 100})
    result = optimize_dataframe(df)
    assert str(result.data["country"].dtype) == "category"
    assert any(action["action"] == "category_encode" for action in result.report["actions"])


def test_float_precision_guard() -> None:
    df = pd.DataFrame({"precise": [1.0000000001, 2.0000000002, 3.0000000003]})
    result = optimize_dataframe(df, float_tolerance=1e-12)
    assert str(result.data["precise"].dtype) == "float64"


def test_chunked_aggregate_matches_groupby(tmp_path: Path) -> None:
    rng = np.random.default_rng(42)
    df = pd.DataFrame(
        {
            "country": rng.choice(["VN", "US", "UK", None], 5000),
            "amount": rng.random(5000) * 100,
            "quantity": rng.integers(1, 10, 5000),
        }
    )
    path = tmp_path / "data.csv"
    df.to_csv(path, index=False)
    chunked = chunked_aggregate(
        path,
        ["country"],
        {"amount": ["sum", "mean"], "quantity": "sum"},
        chunk_size=777,
    )
    full = df.groupby(["country"], dropna=False).agg({"amount": ["sum", "mean"], "quantity": ["sum"]})
    full.columns = [f"{column}_{aggregation}" for column, aggregation in full.columns]
    full = full.reset_index()
    left = chunked["data"].sort_values("country", na_position="last").reset_index(drop=True)
    right = full.sort_values("country", na_position="last").reset_index(drop=True)
    for column in ["amount_sum", "amount_mean", "quantity_sum"]:
        assert np.allclose(left[column].astype(float), right[column].astype(float), equal_nan=True)
    assert chunked["report"]["chunks"] > 1
    assert chunked["report"]["rows_processed"] == 5000


def test_chunked_rejects_unsupported_aggregation(tmp_path: Path) -> None:
    path = tmp_path / "data.csv"
    pd.DataFrame({"a": [1], "g": ["x"]}).to_csv(path, index=False)
    with pytest.raises(OptimizationError):
        chunked_aggregate(path, "g", {"a": "median"})


def test_parquet_roundtrip(tmp_path: Path) -> None:
    df = pd.DataFrame({"a": [1, 2], "b": ["x", "y"]})
    path = write_parquet(df, tmp_path / "data.parquet")
    assert path.exists()
    loaded = read_parquet(path, columns=["b"])
    assert loaded.columns.tolist() == ["b"]
    assert len(loaded) == 2


def test_invalid_category_ratio() -> None:
    with pytest.raises(OptimizationError):
        optimize_dataframe(pd.DataFrame({"a": [1]}), max_category_ratio=0)
