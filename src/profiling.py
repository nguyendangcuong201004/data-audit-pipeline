"""Data profiling.

Produces the kind of summary someone opening an unfamiliar dataset needs
before trusting or analysing it: shape, types, missingness, duplication,
distributions and per-column summary statistics.
"""
from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

from .schema import coerce_numeric, infer_column_schema


def _numeric_summary(series: pd.Series) -> dict[str, Any]:
    s = coerce_numeric(series).dropna()
    if s.empty:
        return {}
    return {
        "min": float(s.min()),
        "max": float(s.max()),
        "range": float(s.max() - s.min()),
        "mean": round(float(s.mean()), 2),
        "median": float(s.median()),
        "std": round(float(s.std(ddof=1)), 2) if len(s) > 1 else 0.0,
        "p25": float(s.quantile(0.25)),
        "p75": float(s.quantile(0.75)),
        "skew": round(float(s.skew()), 3) if len(s) > 2 and float(s.std(ddof=1)) > 0 else None,
        "kurtosis": round(float(s.kurtosis()), 3) if len(s) > 3 and float(s.std(ddof=1)) > 0 else None,
    }


def _categorical_summary(series: pd.Series, top_n: int = 5) -> dict[str, Any]:
    s = series.dropna().astype(str)
    if s.empty:
        return {}
    counts = s.value_counts().head(top_n)
    total = int(s.value_counts().sum())
    return {
        "top_values": {str(key): int(value) for key, value in counts.items()},
        "top_share_pct": {
            str(key): round(100 * int(value) / total, 2) for key, value in counts.items()
        } if total else {},
    }


def _boolean_summary(series: pd.Series) -> dict[str, Any]:
    if pd.api.types.is_bool_dtype(series.dtype):
        values = series.dropna().astype(bool)
    else:
        tokens = series.dropna().astype(str).str.strip().str.casefold()
        true_tokens = {"true", "yes", "y", "t"}
        false_tokens = {"false", "no", "n", "f"}
        values = pd.Series(
            [True if token in true_tokens else False for token in tokens if token in true_tokens | false_tokens]
        )
    total = int(len(values))
    true_count = int(values.sum())
    return {
        "true": true_count,
        "false": total - true_count,
        "true_pct": round(100 * true_count / total, 2) if total else 0.0,
    }


def _datetime_summary(series: pd.Series) -> dict[str, Any]:
    values = pd.to_datetime(series, errors="coerce").dropna()
    if values.empty:
        return {}
    if isinstance(values.dtype, pd.DatetimeTZDtype):
        values = values.dt.tz_convert("UTC").dt.tz_localize(None)
    return {
        "min": values.min().isoformat(),
        "max": values.max().isoformat(),
        "range_days": int((values.max() - values.min()).days),
    }


def profile_column(series: pd.Series) -> dict[str, Any]:
    n = len(series)
    missing = int(series.isna().sum())
    present = series.dropna()
    inferred = infer_column_schema(series)
    semantic = inferred.semantic_type

    col_profile: dict[str, Any] = {
        "dtype": str(series.dtype),
        "row_count": n,
        "missing_count": missing,
        "missing_pct": round(100 * missing / n, 2) if n else 0.0,
        "unique_count": int(present.nunique()),
        "semantic_type": semantic,
        "inference": dict(inferred.evidence),
        "warnings": list(inferred.warnings),
    }

    if semantic == "numeric":
        col_profile["inferred_type"] = "numeric"
        col_profile["stats"] = _numeric_summary(present)
    elif semantic == "boolean":
        col_profile["inferred_type"] = "boolean"
        col_profile["stats"] = _boolean_summary(present)
    elif semantic == "datetime":
        col_profile["inferred_type"] = "datetime"
        col_profile["stats"] = _datetime_summary(present)
    else:
        col_profile["inferred_type"] = "categorical/text"
        col_profile["stats"] = _categorical_summary(present)

    return col_profile


def profile_dataset(df: pd.DataFrame) -> dict[str, Any]:
    """Full profile: shape, duplicates, and a per-column breakdown."""
    columns = {str(col): profile_column(df[col]) for col in df.columns}
    type_counts: dict[str, int] = {}
    warnings: list[str] = []
    for name, profile in columns.items():
        semantic = str(profile["semantic_type"])
        type_counts[semantic] = type_counts.get(semantic, 0) + 1
        for warning in profile["warnings"]:
            warnings.append(f"{name}: {warning}")
    return {
        "row_count": int(len(df)),
        "column_count": int(len(df.columns)),
        "duplicate_rows": int(df.duplicated().sum()),
        "missing_cells": int(df.isna().sum().sum()),
        "semantic_type_counts": type_counts,
        "columns": columns,
        "warnings": warnings,
    }


def profile_to_flat_table(profile: dict[str, Any]) -> pd.DataFrame:
    """Flatten a profile dict into a table for display/CSV export."""
    rows = []
    for col, p in profile["columns"].items():
        row = {
            "column": col,
            "dtype": p["dtype"],
            "inferred_type": p["inferred_type"],
            "semantic_type": p.get("semantic_type"),
            "missing_pct": p["missing_pct"],
            "unique_count": p["unique_count"],
            "warning_count": len(p.get("warnings", [])),
        }
        if p["inferred_type"] == "numeric" and p["stats"]:
            row.update({f"stat_{k}": v for k, v in p["stats"].items() if not isinstance(v, (dict, list))})
        rows.append(row)
    return pd.DataFrame(rows)
