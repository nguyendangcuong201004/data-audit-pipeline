from __future__ import annotations

import pandas as pd
import pytest

from src.transforms import (
    TransformError,
    apply_derived_columns,
    filter_rows,
    groupby_aggregate,
    melt_frame,
    merge_frames,
    pivot_frame,
    select_columns,
    sort_rows,
)


def test_select_and_sort(sample_df: pd.DataFrame) -> None:
    selected = select_columns(sample_df, ["country", "amount"])
    assert list(selected.columns) == ["country", "amount"]
    ordered = sort_rows(sample_df, "amount", ascending=False)
    assert ordered["amount"].tolist() == [50.0, 40.0, 30.0, 20.0, 10.0]
    assert sample_df["amount"].tolist()[0] == 10.0


def test_filter_rows(sample_df: pd.DataFrame) -> None:
    result = filter_rows(
        sample_df,
        [
            {"column": "amount", "op": "gte", "value": 30},
            {"column": "country", "op": "in", "value": ["US"]},
        ],
    )
    assert result["amount"].tolist() == [30.0, 50.0]


def test_filter_contains_and_null() -> None:
    df = pd.DataFrame({"name": ["alpha", "beta", None]})
    assert filter_rows(df, [{"column": "name", "op": "contains", "value": "ph"}])["name"].tolist() == ["alpha"]
    assert len(filter_rows(df, [{"column": "name", "op": "is_null"}])) == 1


def test_filter_invalid_op() -> None:
    with pytest.raises(TransformError):
        filter_rows(pd.DataFrame({"a": [1]}), [{"column": "a", "op": "regex", "value": ".*"}])


def test_groupby_single_and_multiple_aggregations(sample_df: pd.DataFrame) -> None:
    single = groupby_aggregate(sample_df, "country", {"amount": "sum"})
    assert list(single.columns) == ["country", "amount"]
    multiple = groupby_aggregate(sample_df, "country", {"amount": ["sum", "mean"]})
    assert {"amount_sum", "amount_mean"}.issubset(multiple.columns)


def test_groupby_invalid_aggregation(sample_df: pd.DataFrame) -> None:
    with pytest.raises(TransformError):
        groupby_aggregate(sample_df, "country", {"amount": "median_absolute_deviation"})


def test_merge_and_cardinality_validation() -> None:
    left = pd.DataFrame({"id": [1, 2], "x": ["a", "b"]})
    right = pd.DataFrame({"id": [1, 2], "y": [10, 20]})
    merged = merge_frames(left, right, on="id", validate="one_to_one")
    assert merged.shape == (2, 3)
    duplicate = pd.DataFrame({"id": [1, 1], "z": [3, 4]})
    with pytest.raises(TransformError, match="cardinality"):
        merge_frames(left, duplicate, on="id", validate="one_to_one")


def test_pivot_and_melt() -> None:
    df = pd.DataFrame({"id": [1, 1, 2], "country": ["VN", "US", "VN"], "amount": [10, 20, 30]})
    pivoted = pivot_frame(df, index="id", columns="country", values="amount", aggfunc="sum")
    assert {"amount_US", "amount_VN"}.issubset(pivoted.columns)
    melted = melt_frame(df, id_vars=["id"], value_vars=["amount"])
    assert melted.shape == (3, 3)
    duplicate = pd.DataFrame({"id": [1, 1], "country": ["VN", "VN"], "amount": [1, 2]})
    with pytest.raises(TransformError, match="pivot failed"):
        pivot_frame(duplicate, index="id", columns="country", values="amount")


def test_derived_columns(sample_df: pd.DataFrame) -> None:
    result, report = apply_derived_columns(
        sample_df,
        [
            {"name": "double", "operation": "multiply", "left": "amount", "right": 2},
            {"name": "ratio", "operation": "divide", "left": "amount", "right": 0},
            {"name": "log_amount", "operation": "log1p", "left": "amount"},
        ],
    )
    assert result["double"].tolist()[:2] == [20.0, 40.0]
    assert result["ratio"].isna().all()
    assert report[1]["warnings"]
    with pytest.raises(TransformError, match="already exists"):
        apply_derived_columns(sample_df, [{"name": "amount", "operation": "abs", "left": "amount"}])


def test_select_missing_column(sample_df: pd.DataFrame) -> None:
    with pytest.raises(TransformError, match="unknown columns"):
        select_columns(sample_df, ["does_not_exist"])


def test_cross_join_has_no_keys() -> None:
    left = pd.DataFrame({"a": [1, 2]})
    right = pd.DataFrame({"b": [3, 4]})
    result = merge_frames(left, right, how="cross")
    assert len(result) == 4
