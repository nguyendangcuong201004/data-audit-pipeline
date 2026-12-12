"""Reusable feature engineering.

All functions are non-mutating and declarative; the optional
:class:`FeatureConfig` lets the API/dashboard request features from JSON
without exposing arbitrary Python execution.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping, Sequence

import numpy as np
import pandas as pd
from pandas.api import types as ptypes

from .transforms import ALLOWED_AGGREGATIONS

ALLOWED_DATETIME_PARTS = {
    "year",
    "month",
    "day",
    "dayofweek",
    "day_name",
    "quarter",
    "week",
    "is_weekend",
    "hour",
    "minute",
}
ALLOWED_NUMERIC_TRANSFORMS = {"log1p", "sqrt", "zscore", "minmax", "bin", "rank"}


class FeatureError(ValueError):
    """A feature transformation cannot be applied."""


def _ensure_column(df: pd.DataFrame, column: str, *, context: str) -> None:
    if column not in df.columns:
        raise FeatureError(f"{context}: unknown column {column!r}")


def add_datetime_features(
    df: pd.DataFrame,
    column: str,
    parts: Sequence[str] = ("year", "month", "day", "dayofweek", "is_weekend"),
    *,
    prefix: str | None = None,
) -> pd.DataFrame:
    """Add calendar features without dropping/replacing the source column."""
    _ensure_column(df, column, context="datetime features")
    invalid_parts = [part for part in parts if part not in ALLOWED_DATETIME_PARTS]
    if invalid_parts:
        raise FeatureError(
            f"unsupported datetime parts {invalid_parts}; allowed: {sorted(ALLOWED_DATETIME_PARTS)}"
        )
    parsed = pd.to_datetime(df[column], errors="coerce")
    failures = int(df[column].notna().sum() - parsed.notna().sum())
    if failures:
        raise FeatureError(
            f"column {column!r}: {failures} non-null value(s) cannot be parsed as datetime"
        )
    result = df.copy()
    stem = prefix or column
    for part in parts:
        name = f"{stem}_{part}"
        if name in result.columns:
            raise FeatureError(f"datetime feature {name!r} already exists")
        if part == "year":
            result[name] = parsed.dt.year.astype("Int64")
        elif part == "month":
            result[name] = parsed.dt.month.astype("Int64")
        elif part == "day":
            result[name] = parsed.dt.day.astype("Int64")
        elif part == "dayofweek":
            result[name] = parsed.dt.dayofweek.astype("Int64")
        elif part == "day_name":
            result[name] = parsed.dt.day_name().astype("string")
        elif part == "quarter":
            result[name] = parsed.dt.quarter.astype("Int64")
        elif part == "week":
            result[name] = parsed.dt.isocalendar().week.astype("Int64")
        elif part == "is_weekend":
            result[name] = parsed.dt.dayofweek.isin([5, 6])
        elif part == "hour":
            result[name] = parsed.dt.hour.astype("Int64")
        elif part == "minute":
            result[name] = parsed.dt.minute.astype("Int64")
    return result


def add_numeric_transform(
    df: pd.DataFrame,
    column: str,
    method: str,
    *,
    output: str | None = None,
    bins: int = 5,
) -> tuple[pd.DataFrame, str]:
    """Add a transformed numeric column; returns ``(dataframe, warnings)``."""
    _ensure_column(df, column, context="numeric feature")
    if method not in ALLOWED_NUMERIC_TRANSFORMS:
        raise FeatureError(
            f"unsupported numeric transform {method!r}; allowed: {sorted(ALLOWED_NUMERIC_TRANSFORMS)}"
        )
    name = output or f"{column}_{method}"
    if name in df.columns:
        raise FeatureError(f"numeric feature {name!r} already exists")
    source = pd.to_numeric(df[column], errors="coerce")
    warning = ""
    result = df.copy()
    if method == "log1p":
        negative = int((source < 0).sum())
        if negative:
            warning = f"{negative} negative value(s) became null under log1p"
        result[name] = np.log1p(source.where(source >= 0))
    elif method == "sqrt":
        negative = int((source < 0).sum())
        if negative:
            warning = f"{negative} negative value(s) became null under sqrt"
        result[name] = np.sqrt(source.where(source >= 0))
    elif method == "zscore":
        mean, std = source.mean(), source.std(ddof=0)
        if not std or not np.isfinite(std):
            result[name] = 0.0
            warning = "zero variance; z-scores set to 0"
        else:
            result[name] = (source - mean) / std
    elif method == "minmax":
        low, high = source.min(), source.max()
        if pd.isna(low) or pd.isna(high) or high == low:
            result[name] = 0.0
            warning = "constant or empty column; min-max scaled values set to 0"
        else:
            result[name] = (source - low) / (high - low)
    elif method == "bin":
        if int(bins) < 2:
            raise FeatureError("bins must be at least 2")
        try:
            result[name] = pd.qcut(source, q=int(bins), duplicates="drop")
        except ValueError as exc:
            raise FeatureError(f"cannot bin column {column!r}: {exc}") from exc
    else:  # rank
        result[name] = source.rank(pct=True)
    return result, warning


def encode_categorical(
    df: pd.DataFrame,
    columns: Sequence[str],
    *,
    drop_first: bool = False,
    max_categories: int = 50,
    prefix_separator: str = "_",
) -> tuple[pd.DataFrame, dict[str, int]]:
    """One-hot encode categorical columns with a cardinality guard."""
    if not columns:
        raise FeatureError("one-hot encoding requires at least one column")
    _ensure_column_list(df, columns, context="one-hot encoding")
    cardinalities: dict[str, int] = {}
    for column in columns:
        unique = int(df[column].nunique(dropna=True))
        cardinalities[column] = unique
        if unique > max_categories:
            raise FeatureError(
                f"column {column!r} has {unique} categories, above the limit "
                f"of {max_categories}; encode it explicitly or raise the limit"
            )
    try:
        encoded = pd.get_dummies(
            df,
            columns=list(columns),
            drop_first=drop_first,
            dtype="int8",
            prefix_sep=prefix_separator,
        )
    except (TypeError, ValueError) as exc:
        raise FeatureError(f"one-hot encoding failed: {exc}") from exc
    return encoded, cardinalities


def add_frequency_encoding(
    df: pd.DataFrame,
    column: str,
    *,
    output: str | None = None,
    normalize: bool = True,
) -> pd.DataFrame:
    """Add a frequency (count share) encoding column."""
    _ensure_column(df, column, context="frequency encoding")
    name = output or f"{column}_frequency"
    if name in df.columns:
        raise FeatureError(f"frequency feature {name!r} already exists")
    counts = df[column].value_counts(dropna=True)
    if normalize and len(df):
        counts = counts / len(df)
    result = df.copy()
    result[name] = result[column].map(counts)
    return result


def add_group_aggregate_feature(
    df: pd.DataFrame,
    keys: Sequence[str],
    value: str,
    aggregation: str,
    *,
    output: str,
) -> pd.DataFrame:
    """Add a group-level aggregate broadcast back to every row."""
    _ensure_column_list(df, [*keys, value], context="group aggregate feature")
    if aggregation not in ALLOWED_AGGREGATIONS:
        raise FeatureError(
            f"unsupported aggregation {aggregation!r}; allowed: {sorted(ALLOWED_AGGREGATIONS)}"
        )
    if output in df.columns:
        raise FeatureError(f"group feature {output!r} already exists")
    try:
        values = df.groupby(list(keys), dropna=False, observed=True)[value].transform(aggregation)
    except (TypeError, ValueError) as exc:
        raise FeatureError(f"group aggregate feature failed: {exc}") from exc
    result = df.copy()
    result[output] = values
    return result


def _ensure_column_list(df: pd.DataFrame, columns: Iterable[str], *, context: str) -> None:
    missing = [str(column) for column in columns if column not in df.columns]
    if missing:
        raise FeatureError(f"{context}: unknown columns {missing}")


@dataclass(frozen=True)
class FeatureConfig:
    """Declarative feature engineering configuration."""

    datetime: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    numeric: Mapping[str, str] = field(default_factory=dict)
    one_hot: tuple[str, ...] = ()
    frequency: tuple[str, ...] = ()
    group_aggregates: tuple[dict[str, Any], ...] = ()
    drop_original: tuple[str, ...] = ()
    max_categories: int = 50

    @classmethod
    def from_dict(cls, spec: Mapping[str, Any] | None) -> "FeatureConfig":
        if spec is None:
            return cls()
        if not isinstance(spec, Mapping):
            raise FeatureError("feature configuration must be an object")
        allowed = {
            "datetime",
            "numeric",
            "one_hot",
            "frequency",
            "group_aggregates",
            "drop_original",
            "max_categories",
        }
        unknown = set(spec) - allowed
        if unknown:
            raise FeatureError(f"unknown feature configuration keys: {sorted(unknown)}")
        datetime_spec = spec.get("datetime", {})
        if not isinstance(datetime_spec, Mapping):
            raise FeatureError("datetime features must be an object keyed by column")
        numeric_spec = spec.get("numeric", {})
        if not isinstance(numeric_spec, Mapping):
            raise FeatureError("numeric transformations must be an object keyed by column")
        one_hot = spec.get("one_hot", [])
        frequency = spec.get("frequency", [])
        group_aggregates = spec.get("group_aggregates", [])
        drop_original = spec.get("drop_original", [])
        for name, values in (("one_hot", one_hot), ("frequency", frequency), ("drop_original", drop_original), ("group_aggregates", group_aggregates)):
            if not isinstance(values, (list, tuple)):
                raise FeatureError(f"{name} must be a list")
        parsed_groups: list[dict[str, Any]] = []
        for index, item in enumerate(group_aggregates):
            if not isinstance(item, Mapping) or set(item) != {"keys", "value", "aggregation", "output"}:
                raise FeatureError(
                    f"group_aggregates[{index}] requires keys, value, aggregation and output"
                )
            keys = item["keys"]
            if isinstance(keys, str):
                keys = [keys]
            if not isinstance(keys, (list, tuple)) or not keys:
                raise FeatureError(f"group_aggregates[{index}].keys must be a non-empty list")
            parsed_groups.append(
                {
                    "keys": tuple(str(key) for key in keys),
                    "value": str(item["value"]),
                    "aggregation": str(item["aggregation"]),
                    "output": str(item["output"]),
                }
            )
        max_categories = int(spec.get("max_categories", 50))
        if max_categories < 1:
            raise FeatureError("max_categories must be positive")
        return cls(
            datetime={
                str(column): tuple(str(part) for part in parts)
                for column, parts in datetime_spec.items()
            },
            numeric={str(column): str(method) for column, method in numeric_spec.items()},
            one_hot=tuple(str(column) for column in one_hot),
            frequency=tuple(str(column) for column in frequency),
            group_aggregates=tuple(parsed_groups),
            drop_original=tuple(str(column) for column in drop_original),
            max_categories=max_categories,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "datetime": {column: list(parts) for column, parts in self.datetime.items()},
            "numeric": dict(self.numeric),
            "one_hot": list(self.one_hot),
            "frequency": list(self.frequency),
            "group_aggregates": [dict(item) for item in self.group_aggregates],
            "drop_original": list(self.drop_original),
            "max_categories": self.max_categories,
        }


def apply_feature_config(
    df: pd.DataFrame, config: FeatureConfig | Mapping[str, Any] | None
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Apply a validated feature configuration and return an audit report."""
    parsed = config if isinstance(config, FeatureConfig) else FeatureConfig.from_dict(config)
    result = df.copy()
    report: dict[str, Any] = {
        "datetime": {},
        "numeric": {},
        "one_hot": {},
        "frequency": {},
        "group_aggregates": [],
        "dropped_original": list(parsed.drop_original),
        "warnings": [],
    }
    for column, parts in parsed.datetime.items():
        before = set(result.columns)
        result = add_datetime_features(result, column, parts)
        report["datetime"][column] = sorted(set(result.columns) - before)
    for column, method in parsed.numeric.items():
        result, warning = add_numeric_transform(result, column, method)
        report["numeric"][column] = {"method": method, "output": f"{column}_{method}", "warning": warning}
    # Group aggregates must be computed before one-hot encoding removes the
    # original categorical columns.
    for group in parsed.group_aggregates:
        result = add_group_aggregate_feature(
            result,
            group["keys"],
            group["value"],
            group["aggregation"],
            output=group["output"],
        )
        report["group_aggregates"].append(dict(group))
    for column in parsed.frequency:
        result = add_frequency_encoding(result, column)
        report["frequency"][column] = f"{column}_frequency"
    if parsed.one_hot:
        result, cardinalities = encode_categorical(
            result, parsed.one_hot, max_categories=parsed.max_categories
        )
        report["one_hot"] = cardinalities
    missing = [column for column in parsed.drop_original if column not in result.columns]
    if missing:
        raise FeatureError(f"drop_original references unknown columns: {missing}")
    if parsed.drop_original:
        result = result.drop(columns=list(parsed.drop_original))
    report["config"] = parsed.to_dict()
    return result, report
