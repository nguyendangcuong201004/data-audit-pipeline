"""Dataset schema and semantic type inference.

The inference layer is deliberately explainable: every column records the
evidence used (conversion ratios, thresholds, sample size) instead of asking
a third-party profiler to make an opaque decision. Downstream modules use the
semantic type to choose statistics and charts.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Iterable

import numpy as np
import pandas as pd
from pandas.api import types as ptypes

from .serialization import to_jsonable

# A string must reach this share of successful conversions to be treated as
# a numeric/datetime column rather than categorical text.
NUMERIC_INFERENCE_THRESHOLD = 0.95
DATETIME_INFERENCE_THRESHOLD = 0.95
DTYPE_SAMPLE_SIZE = 10_000
AUDIT_COLUMN = "_source_row_id"

_BOOLEAN_TOKENS = {
    "true": True,
    "false": False,
    "yes": True,
    "no": False,
    "y": True,
    "n": False,
    "t": True,
    "f": False,
}
_DATE_HINT = re.compile(
    r"[-/:]|\b(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)\b",
    re.IGNORECASE,
)
_INTEGRAL_FLOAT_LIMIT = 2**53


@dataclass(frozen=True)
class ColumnSchema:
    """Explainable description of one column."""

    name: str
    dtype: str
    semantic_type: str
    nullable: bool
    missing_count: int
    missing_pct: float
    unique_count: int
    examples: tuple[Any, ...] = ()
    warnings: tuple[str, ...] = ()
    evidence: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)


@dataclass(frozen=True)
class DatasetSchema:
    """Schema for a full DataFrame."""

    row_count: int
    column_count: int
    columns: tuple[ColumnSchema, ...]
    inferred_from_rows: int
    warnings: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "row_count": self.row_count,
            "column_count": self.column_count,
            "inferred_from_rows": self.inferred_from_rows,
            "warnings": list(self.warnings),
            "columns": [column.to_dict() for column in self.columns],
            "semantic_type_counts": self.type_counts(),
        }

    def type_counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for column in self.columns:
            counts[column.semantic_type] = counts.get(column.semantic_type, 0) + 1
        return counts

    def column(self, name: str) -> ColumnSchema:
        for column in self.columns:
            if column.name == name:
                return column
        raise KeyError(name)

    def names(self, semantic_type: str | None = None) -> list[str]:
        return [
            column.name
            for column in self.columns
            if semantic_type is None or column.semantic_type == semantic_type
        ]


def _sample(series: pd.Series, sample_size: int) -> pd.Series:
    present = series.dropna()
    if len(present) <= sample_size:
        return present
    return present.sample(sample_size, random_state=42)


def _datetime_ratio(present: pd.Series) -> float:
    if present.empty:
        return 0.0
    if ptypes.is_datetime64_any_dtype(present.dtype):
        return 1.0
    values = present.astype(str).str.strip()
    if values.empty:
        return 0.0
    hint = values.str.contains(_DATE_HINT, regex=True, na=False)
    if hint.mean() < DATETIME_INFERENCE_THRESHOLD:
        return 0.0
    parsed = pd.to_datetime(values.where(hint), errors="coerce")
    return float(parsed.notna().sum() / len(values))


def _boolean_ratio(present: pd.Series) -> float:
    if present.empty:
        return 0.0
    if ptypes.is_bool_dtype(present.dtype):
        return 1.0
    if not (ptypes.is_object_dtype(present.dtype) or ptypes.is_string_dtype(present.dtype)):
        return 0.0
    tokens = present.astype(str).str.strip().str.casefold()
    recognized = tokens.isin(_BOOLEAN_TOKENS)
    return float(recognized.mean()) if len(tokens) else 0.0


def _numeric_ratio(present: pd.Series) -> float:
    if present.empty:
        return 0.0
    if ptypes.is_numeric_dtype(present.dtype) and not ptypes.is_bool_dtype(present.dtype):
        return 1.0
    converted = pd.to_numeric(present, errors="coerce")
    return float(converted.notna().sum() / len(present))


def _semantic_type(present: pd.Series, unique_count: int) -> tuple[str, dict[str, Any], list[str]]:
    warnings: list[str] = []
    if ptypes.is_bool_dtype(present.dtype):
        return "boolean", {"method": "pandas_dtype", "dtype": str(present.dtype)}, warnings
    if ptypes.is_datetime64_any_dtype(present.dtype):
        return "datetime", {"method": "pandas_dtype", "dtype": str(present.dtype)}, warnings
    if ptypes.is_numeric_dtype(present.dtype):
        if ptypes.is_complex_dtype(present.dtype):
            warnings.append("complex values are not supported by the core statistics")
            return "text", {"method": "pandas_dtype", "dtype": str(present.dtype)}, warnings
        return "numeric", {"method": "pandas_dtype", "dtype": str(present.dtype)}, warnings

    boolean_ratio = _boolean_ratio(present)
    if boolean_ratio >= 0.95:
        return "boolean", {"method": "token_ratio", "ratio": round(boolean_ratio, 4)}, warnings

    datetime_ratio = _datetime_ratio(present)
    if datetime_ratio >= DATETIME_INFERENCE_THRESHOLD:
        evidence = {"method": "datetime_parse_ratio", "ratio": round(datetime_ratio, 4)}
        if datetime_ratio < 1.0:
            warnings.append(
                f"{round(100 * (1 - datetime_ratio), 2)}% of non-null values "
                "could not be parsed as datetimes"
            )
        return "datetime", evidence, warnings

    numeric_ratio = _numeric_ratio(present)
    if numeric_ratio >= NUMERIC_INFERENCE_THRESHOLD:
        evidence = {"method": "numeric_conversion_ratio", "ratio": round(numeric_ratio, 4)}
        if numeric_ratio < 1.0:
            warnings.append(
                f"{round(100 * (1 - numeric_ratio), 2)}% of non-null values are not numeric; "
                "declare the column type explicitly before analysis"
            )
        return "numeric", evidence, warnings

    evidence = {
        "method": "categorical_heuristic",
        "numeric_conversion_ratio": round(numeric_ratio, 4),
        "unique_count": int(unique_count),
    }
    if numeric_ratio >= 0.5:
        warnings.append(
            "column is only partially numeric; treated as categorical rather than "
            "silently coercing invalid values"
        )
    present_count = max(len(present), 1)
    average_length = float(present.astype(str).str.len().mean()) if len(present) else 0.0
    if unique_count > 50 or unique_count / present_count > 0.5 or average_length > 80:
        evidence["average_text_length"] = round(average_length, 2)
        return "text", evidence, warnings
    return "categorical", evidence, warnings


def infer_column_schema(
    series: pd.Series,
    name: str | None = None,
    *,
    sample_size: int = DTYPE_SAMPLE_SIZE,
) -> ColumnSchema:
    """Infer one column's semantic type with recorded evidence."""
    column_name = str(name if name is not None else series.name)
    total = int(len(series))
    missing = int(series.isna().sum())
    sample = _sample(series, sample_size)
    unique_count = int(sample.nunique(dropna=True))
    if sample.empty:
        return ColumnSchema(
            name=column_name,
            dtype=str(series.dtype),
            semantic_type="text",
            nullable=missing > 0,
            missing_count=missing,
            missing_pct=round(100 * missing / total, 2) if total else 0.0,
            unique_count=0,
            examples=(),
            warnings=("column has no non-null values; semantic type is unknown",),
            evidence={"method": "empty_column"},
        )

    semantic_type, evidence, warnings = _semantic_type(sample, unique_count)
    examples = tuple(to_jsonable(value) for value in sample.head(5).tolist())
    if total and len(sample) < total:
        evidence = {**evidence, "sample_size": int(len(sample)), "sampled": True}
    return ColumnSchema(
        name=column_name,
        dtype=str(series.dtype),
        semantic_type=semantic_type,
        nullable=missing > 0,
        missing_count=missing,
        missing_pct=round(100 * missing / total, 2) if total else 0.0,
        unique_count=unique_count,
        examples=examples,
        warnings=tuple(warnings),
        evidence=evidence,
    )


def infer_schema(
    df: pd.DataFrame,
    *,
    sample_size: int = DTYPE_SAMPLE_SIZE,
) -> DatasetSchema:
    """Infer a :class:`DatasetSchema` for every column of ``df``."""
    if not isinstance(df, pd.DataFrame):
        raise TypeError("df must be a pandas DataFrame")
    columns = tuple(
        infer_column_schema(df[column], str(column), sample_size=sample_size)
        for column in df.columns
    )
    warnings: list[str] = []
    for column in columns:
        for warning in column.warnings:
            warnings.append(f"{column.name}: {warning}")
    return DatasetSchema(
        row_count=int(len(df)),
        column_count=int(len(df.columns)),
        columns=columns,
        inferred_from_rows=min(len(df), sample_size),
        warnings=tuple(warnings),
    )


def semantic_type(series: pd.Series) -> str:
    """Return just the inferred semantic type of a Series."""
    return infer_column_schema(series).semantic_type


def coerce_numeric(series: pd.Series) -> pd.Series:
    """Numeric conversion with NaN/Infinity removed and float dtype."""
    numeric = pd.to_numeric(series, errors="coerce").astype("float64")
    return numeric.replace([np.inf, -np.inf], np.nan)


def numeric_columns(schema: DatasetSchema) -> list[str]:
    return schema.names("numeric")


def categorical_columns(schema: DatasetSchema) -> list[str]:
    return [name for name in schema.names() if schema.column(name).semantic_type in {"categorical", "text"}]


def ensure_columns(found: Iterable[str], required: Iterable[str], *, context: str = "DataFrame") -> None:
    """Raise a clear error when required columns are absent."""
    found_set = {str(column) for column in found}
    missing = [str(column) for column in required if str(column) not in found_set]
    if missing:
        raise KeyError(f"{context} is missing required columns: {', '.join(missing)}")
