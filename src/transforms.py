"""Reusable DataFrame transformations.

These are plain functions (no expression evaluator, no ``eval``) used by the
CLI, API, dashboard and tests. They never modify their inputs; validation
errors raise :class:`TransformError` with an actionable message.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable, Literal, Mapping, Sequence

import numpy as np
import pandas as pd

ALLOWED_AGGREGATIONS = {
    "sum",
    "mean",
    "median",
    "min",
    "max",
    "count",
    "nunique",
    "std",
    "var",
    "first",
    "last",
}
ALLOWED_JOINS = {"inner", "left", "right", "outer", "cross"}
ALLOWED_VALIDATE = {None, "one_to_one", "one_to_many", "many_to_one", "many_to_many"}
ALLOWED_FILTER_OPS = {
    "eq",
    "ne",
    "gt",
    "gte",
    "lt",
    "lte",
    "in",
    "not_in",
    "between",
    "is_null",
    "not_null",
    "contains",
    "startswith",
    "endswith",
}
ALLOWED_DERIVED_OPS = {
    "add",
    "subtract",
    "multiply",
    "divide",
    "abs",
    "negate",
    "log1p",
    "sqrt",
    "round",
    "clip",
    "fillna",
}


class TransformError(ValueError):
    """A transformation cannot be applied as requested."""


def _ensure_columns(df: pd.DataFrame, columns: Iterable[str], *, context: str) -> None:
    missing = [str(column) for column in columns if column not in df.columns]
    if missing:
        raise TransformError(f"{context}: unknown columns {missing}")


@dataclass(frozen=True)
class FilterSpec:
    column: str
    op: str
    value: Any = None

    @classmethod
    def from_dict(cls, spec: Mapping[str, Any]) -> "FilterSpec":
        if not isinstance(spec, Mapping):
            raise TransformError("each filter must be an object")
        unknown = set(spec) - {"column", "op", "value"}
        if unknown:
            raise TransformError(f"filter: unknown keys {sorted(unknown)}")
        column = spec.get("column")
        op = spec.get("op")
        if not isinstance(column, str) or not column:
            raise TransformError("filter.column is required")
        if op not in ALLOWED_FILTER_OPS:
            raise TransformError(f"filter.op must be one of {sorted(ALLOWED_FILTER_OPS)}")
        value = spec.get("value")
        if op in {"in", "not_in"}:
            if not isinstance(value, (list, tuple, set)):
                raise TransformError(f"filter {op} requires a list value")
        if op == "between":
            if not isinstance(value, (list, tuple)) or len(value) != 2:
                raise TransformError("filter between requires a [low, high] value")
        if op in {"contains", "startswith", "endswith"} and not isinstance(value, str):
            raise TransformError(f"filter {op} requires a string value")
        return cls(column=column, op=str(op), value=value)

    def to_dict(self) -> dict[str, Any]:
        return {"column": self.column, "op": self.op, "value": self.value}


def select_columns(df: pd.DataFrame, columns: Sequence[str]) -> pd.DataFrame:
    """Select (and order) columns from a copy of ``df``."""
    if not columns:
        raise TransformError("select requires at least one column")
    _ensure_columns(df, columns, context="select")
    if len(set(columns)) != len(columns):
        raise TransformError("select contains duplicate columns")
    return df.loc[:, list(columns)].copy()


def _filter_mask(df: pd.DataFrame, spec: FilterSpec) -> pd.Series:
    _ensure_columns(df, [spec.column], context="filter")
    series = df[spec.column]
    try:
        if spec.op == "eq":
            mask = series == spec.value
        elif spec.op == "ne":
            mask = series != spec.value
        elif spec.op == "gt":
            mask = series > spec.value
        elif spec.op == "gte":
            mask = series >= spec.value
        elif spec.op == "lt":
            mask = series < spec.value
        elif spec.op == "lte":
            mask = series <= spec.value
        elif spec.op == "in":
            mask = series.isin(list(spec.value))
        elif spec.op == "not_in":
            mask = ~series.isin(list(spec.value))
        elif spec.op == "between":
            low, high = spec.value
            mask = series.between(low, high)
        elif spec.op == "is_null":
            mask = series.isna()
        elif spec.op == "not_null":
            mask = series.notna()
        elif spec.op == "contains":
            mask = series.astype("string").str.contains(str(spec.value), regex=False, na=False)
        elif spec.op == "startswith":
            mask = series.astype("string").str.startswith(str(spec.value), na=False)
        elif spec.op == "endswith":
            mask = series.astype("string").str.endswith(str(spec.value), na=False)
        else:  # pragma: no cover - guarded by FilterSpec
            raise TransformError(f"unsupported filter op {spec.op!r}")
    except TypeError as exc:
        raise TransformError(
            f"filter {spec.op} on column {spec.column!r} failed: {exc}"
        ) from exc
    return mask.fillna(False).astype(bool)


def filter_rows(
    df: pd.DataFrame,
    filters: Sequence[FilterSpec | Mapping[str, Any]],
    *,
    mode: Literal["and", "or"] = "and",
) -> pd.DataFrame:
    """Filter rows by one or more typed conditions (no expression strings)."""
    if mode not in {"and", "or"}:
        raise TransformError("filter mode must be 'and' or 'or'")
    parsed = [spec if isinstance(spec, FilterSpec) else FilterSpec.from_dict(spec) for spec in filters]
    if not parsed:
        return df.copy()
    masks = [_filter_mask(df, spec) for spec in parsed]
    combined = masks[0]
    for mask in masks[1:]:
        combined = combined & mask if mode == "and" else combined | mask
    return df.loc[combined].copy()


def sort_rows(
    df: pd.DataFrame,
    by: Sequence[str] | str,
    *,
    ascending: bool | Sequence[bool] = True,
    na_position: Literal["first", "last"] = "last",
) -> pd.DataFrame:
    """Sort rows without mutating the source DataFrame."""
    columns = [by] if isinstance(by, str) else list(by)
    if not columns:
        raise TransformError("sort requires at least one column")
    _ensure_columns(df, columns, context="sort")
    if na_position not in {"first", "last"}:
        raise TransformError("na_position must be 'first' or 'last'")
    return df.sort_values(columns, ascending=ascending, na_position=na_position).copy()


def groupby_aggregate(
    df: pd.DataFrame,
    by: Sequence[str] | str,
    aggregations: Mapping[str, str | Sequence[str]],
    *,
    dropna: bool = True,
    reset_index: bool = True,
) -> pd.DataFrame:
    """Group and aggregate, flattening the resulting column names.

    ``{"revenue": "sum"}`` yields ``revenue``; multiple aggregations yield
    ``revenue_sum``, ``revenue_mean``, etc.
    """
    keys = [by] if isinstance(by, str) else list(by)
    if not keys:
        raise TransformError("groupby requires at least one key column")
    _ensure_columns(df, keys, context="groupby")
    if not isinstance(aggregations, Mapping) or not aggregations:
        raise TransformError("aggregations must be a non-empty object")
    for target, operations in aggregations.items():
        _ensure_columns(df, [target], context="groupby aggregation")
        ops = [operations] if isinstance(operations, str) else list(operations)
        if not ops:
            raise TransformError(f"aggregation list for {target!r} cannot be empty")
        invalid = [op for op in ops if op not in ALLOWED_AGGREGATIONS]
        if invalid:
            raise TransformError(
                f"unsupported aggregations {invalid}; allowed: {sorted(ALLOWED_AGGREGATIONS)}"
            )
    try:
        grouped = df.groupby(keys, dropna=dropna, observed=True).agg(dict(aggregations))
    except (TypeError, ValueError, KeyError) as exc:
        raise TransformError(f"groupby failed: {exc}") from exc
    if isinstance(grouped.columns, pd.MultiIndex):
        grouped.columns = [
            f"{column}_{aggregation}" if aggregation else str(column)
            for column, aggregation in grouped.columns
        ]
    else:
        grouped.columns = [str(column) for column in grouped.columns]
    if reset_index:
        grouped = grouped.reset_index()
    return grouped


def merge_frames(
    left: pd.DataFrame,
    right: pd.DataFrame,
    *,
    on: str | Sequence[str] | None = None,
    how: str = "inner",
    suffixes: tuple[str, str] = ("_left", "_right"),
    validate: str | None = None,
    indicator: str | None = None,
) -> pd.DataFrame:
    """Validated merge/join between two DataFrames."""
    keys = [on] if isinstance(on, str) else list(on or [])
    if how not in ALLOWED_JOINS:
        raise TransformError(f"merge.how must be one of {sorted(ALLOWED_JOINS)}")
    if validate not in ALLOWED_VALIDATE:
        raise TransformError(
            f"merge.validate must be one of {sorted(value for value in ALLOWED_VALIDATE if value)} or null"
        )
    if how != "cross":
        if not keys:
            raise TransformError("merge requires at least one join key")
        _ensure_columns(left, keys, context="merge left")
        _ensure_columns(right, keys, context="merge right")
    if indicator is not None and (indicator in left.columns or indicator in right.columns):
        raise TransformError(f"merge indicator column {indicator!r} already exists")
    kwargs: dict[str, Any] = {
        "how": how,
        "suffixes": suffixes,
        "validate": validate,
        "indicator": indicator,
    }
    if how != "cross":
        kwargs["on"] = keys
    try:
        return pd.merge(left, right, **kwargs).copy()
    except pd.errors.MergeError as exc:
        raise TransformError(f"merge cardinality check failed: {exc}") from exc
    except (TypeError, KeyError, ValueError) as exc:
        raise TransformError(f"merge failed: {exc}") from exc


def pivot_frame(
    df: pd.DataFrame,
    *,
    index: str | Sequence[str],
    columns: str | Sequence[str],
    values: str | Sequence[str],
    aggfunc: str | None = None,
    fill_value: Any = None,
    reset_index: bool = True,
) -> pd.DataFrame:
    """Pivot unique keys, or use ``aggfunc`` for a pivot table."""
    index_columns = [index] if isinstance(index, str) else list(index)
    pivot_columns = [columns] if isinstance(columns, str) else list(columns)
    value_columns = [values] if isinstance(values, str) else list(values)
    _ensure_columns(df, [*index_columns, *pivot_columns, *value_columns], context="pivot")
    try:
        if aggfunc is None:
            if len(value_columns) != 1:
                raise TransformError("pivot without aggfunc accepts exactly one value column")
            duplicated = df.duplicated(subset=[*index_columns, *pivot_columns]).any()
            if duplicated:
                raise TransformError(
                    "pivot failed: duplicate index/column combinations; use aggfunc"
                )
            result = df.pivot(index=index_columns, columns=pivot_columns, values=value_columns[0])
            if fill_value is not None:
                result = result.fillna(fill_value)
        else:
            if aggfunc not in ALLOWED_AGGREGATIONS:
                raise TransformError(
                    f"pivot aggfunc must be one of {sorted(ALLOWED_AGGREGATIONS)}"
                )
            result = df.pivot_table(
                index=index_columns,
                columns=pivot_columns,
                values=value_columns,
                aggfunc=aggfunc,
                fill_value=fill_value,
                observed=True,
            )
    except ValueError as exc:
        raise TransformError(
            f"pivot failed: {exc}; use aggfunc for duplicate index/column combinations"
        ) from exc
    if isinstance(result.columns, pd.MultiIndex):
        result.columns = [
            "_".join(str(part) for part in column if str(part)) for column in result.columns
        ]
    if reset_index:
        result = result.reset_index()
    return result


def melt_frame(
    df: pd.DataFrame,
    *,
    id_vars: Sequence[str] | str,
    value_vars: Sequence[str] | str | None = None,
    var_name: str = "variable",
    value_name: str = "value",
) -> pd.DataFrame:
    """Unpivot wide columns into long format."""
    identifiers = [id_vars] if isinstance(id_vars, str) else list(id_vars)
    _ensure_columns(df, identifiers, context="melt id_vars")
    if value_vars is None:
        values = [column for column in df.columns if column not in identifiers]
    else:
        values = [value_vars] if isinstance(value_vars, str) else list(value_vars)
        _ensure_columns(df, values, context="melt value_vars")
    if var_name in identifiers or var_name in values:
        raise TransformError(f"melt var_name {var_name!r} collides with an existing column")
    return df.melt(
        id_vars=identifiers,
        value_vars=values,
        var_name=var_name,
        value_name=value_name,
    ).copy()


@dataclass(frozen=True)
class DerivedSpec:
    """A safe, declarative derived-column definition."""

    name: str
    operation: str
    left: str | None = None
    right: Any = None
    right_is_column: bool = False
    value: Any = None
    params: Mapping[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, spec: Mapping[str, Any]) -> "DerivedSpec":
        if not isinstance(spec, Mapping):
            raise TransformError("each derived column must be an object")
        allowed = {"name", "operation", "left", "right", "right_is_column", "value", "params"}
        unknown = set(spec) - allowed
        if unknown:
            raise TransformError(f"derived column: unknown keys {sorted(unknown)}")
        name = spec.get("name")
        operation = spec.get("operation")
        if not isinstance(name, str) or not name:
            raise TransformError("derived column name is required")
        if operation not in ALLOWED_DERIVED_OPS:
            raise TransformError(
                f"derived operation must be one of {sorted(ALLOWED_DERIVED_OPS)}"
            )
        params = spec.get("params", {})
        if not isinstance(params, Mapping):
            raise TransformError("derived params must be an object")
        return cls(
            name=name,
            operation=str(operation),
            left=spec.get("left"),
            right=spec.get("right"),
            right_is_column=bool(spec.get("right_is_column", False)),
            value=spec.get("value"),
            params=params,
        )


def _numeric_right(df: pd.DataFrame, spec: DerivedSpec) -> pd.Series | float:
    if spec.right_is_column:
        if not isinstance(spec.right, str):
            raise TransformError("right must be a column name when right_is_column is true")
        _ensure_columns(df, [spec.right], context="derived column")
        return pd.to_numeric(df[spec.right], errors="coerce")
    return float(spec.right)


def apply_derived_columns(
    df: pd.DataFrame,
    specs: Sequence[DerivedSpec | Mapping[str, Any]],
    *,
    overwrite: bool = False,
) -> tuple[pd.DataFrame, list[dict[str, Any]]]:
    """Apply declarative arithmetic/utility columns and return an audit list."""
    result = df.copy()
    reports: list[dict[str, Any]] = []
    for raw_spec in specs:
        spec = raw_spec if isinstance(raw_spec, DerivedSpec) else DerivedSpec.from_dict(raw_spec)
        if spec.name in result.columns and not overwrite:
            raise TransformError(
                f"derived column {spec.name!r} already exists (pass overwrite=True)"
            )
        warnings: list[str] = []
        non_finite = 0
        try:
            if spec.operation in {"add", "subtract", "multiply", "divide"}:
                if not spec.left:
                    raise TransformError(f"derived {spec.operation} requires left column")
                _ensure_columns(result, [spec.left], context="derived column")
                left = pd.to_numeric(result[spec.left], errors="coerce")
                right = _numeric_right(result, spec)
                if spec.operation == "add":
                    values = left + right
                elif spec.operation == "subtract":
                    values = left - right
                elif spec.operation == "multiply":
                    values = left * right
                else:
                    values = left / right
                numeric = pd.to_numeric(values, errors="coerce").astype("float64")
                non_finite = int((~np.isfinite(numeric) & numeric.notna()).sum())
                if non_finite:
                    warnings.append(
                        f"{non_finite} non-finite result(s) were converted to null "
                        "(check division by zero or overflow)"
                    )
                values = numeric.replace([np.inf, -np.inf], np.nan)
            elif spec.operation in {"abs", "negate", "log1p", "sqrt"}:
                if not spec.left:
                    raise TransformError(f"derived {spec.operation} requires left column")
                _ensure_columns(result, [spec.left], context="derived column")
                source = pd.to_numeric(result[spec.left], errors="coerce")
                if spec.operation == "abs":
                    values = source.abs()
                elif spec.operation == "negate":
                    values = -source
                elif spec.operation == "log1p":
                    invalid = (source < 0).sum()
                    if invalid:
                        warnings.append(f"{invalid} negative value(s) produce null under log1p")
                    values = np.log1p(source.where(source >= 0))
                else:
                    invalid = (source < 0).sum()
                    if invalid:
                        warnings.append(f"{invalid} negative value(s) produce null under sqrt")
                    values = np.sqrt(source.where(source >= 0))
            elif spec.operation == "round":
                if not spec.left:
                    raise TransformError("derived round requires left column")
                _ensure_columns(result, [spec.left], context="derived column")
                decimals = int(spec.value if spec.value is not None else spec.params.get("decimals", 0))
                values = pd.to_numeric(result[spec.left], errors="coerce").round(decimals)
            elif spec.operation == "clip":
                if not spec.left:
                    raise TransformError("derived clip requires left column")
                _ensure_columns(result, [spec.left], context="derived column")
                lower = spec.params.get("lower")
                upper = spec.params.get("upper")
                if lower is None and upper is None:
                    raise TransformError("derived clip requires params.lower and/or params.upper")
                values = pd.to_numeric(result[spec.left], errors="coerce").clip(lower=lower, upper=upper)
            elif spec.operation == "fillna":
                if not spec.left:
                    raise TransformError("derived fillna requires left column")
                _ensure_columns(result, [spec.left], context="derived column")
                if spec.value is None:
                    raise TransformError("derived fillna requires a value")
                values = result[spec.left].fillna(spec.value)
            else:  # pragma: no cover - guarded by DerivedSpec
                raise TransformError(f"unsupported derived operation {spec.operation!r}")
        except TransformError:
            raise
        except (TypeError, ValueError, OverflowError) as exc:
            raise TransformError(f"derived column {spec.name!r} failed: {exc}") from exc
        result[spec.name] = values
        reports.append(
            {
                "name": spec.name,
                "operation": spec.operation,
                "dtype": str(result[spec.name].dtype),
                "warnings": warnings,
            }
        )
    return result, reports
