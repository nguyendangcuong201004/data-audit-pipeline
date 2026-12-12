"""Anomaly detection.

Two independent, well-understood statistical methods are implemented
rather than one, because they catch different things: IQR is robust to
extreme outliers and skew (good for small, messy business data like
salaries); z-score assumes rough normality and is the more standard
"how many std devs away" measure. Every flagged value carries the record
it came from, the method, and the threshold that flagged it, so the
result is auditable rather than a bare list of numbers.
"""
from __future__ import annotations

from typing import Any, Optional, Sequence

import numpy as np
import pandas as pd

from .serialization import to_jsonable


def _ensure_column(df: pd.DataFrame, column: str) -> pd.Series:
    if column not in df.columns:
        raise KeyError(f"column '{column}' not found")
    return df[column]


def _json_scalar(value: Any) -> Any:
    return to_jsonable(value)


def iqr_anomalies(df: pd.DataFrame, column: str, k: float = 1.5) -> pd.DataFrame:
    """Flag values outside [Q1 - k*IQR, Q3 + k*IQR]. k=1.5 is the
    conventional Tukey fence."""
    if k <= 0:
        raise ValueError("k must be positive")
    s = pd.to_numeric(_ensure_column(df, column), errors="coerce")
    q1, q3 = s.quantile(0.25), s.quantile(0.75)
    if pd.isna(q1) or pd.isna(q3):
        return df.iloc[0:0].copy()
    iqr = q3 - q1
    lower, upper = q1 - k * iqr, q3 + k * iqr
    mask = (s < lower) | (s > upper)
    mask = mask.fillna(False)
    flagged = df.loc[mask].copy()
    flagged["anomaly_method"] = "IQR"
    flagged["anomaly_column"] = column
    flagged["anomaly_reason"] = [
        f"{_json_scalar(value)} outside fence [{lower:.2f}, {upper:.2f}]"
        for value in s.loc[mask]
    ]
    flagged["lower_bound"] = round(float(lower), 2)
    flagged["upper_bound"] = round(float(upper), 2)
    flagged["iqr_k"] = float(k)
    return flagged


def zscore_anomalies(df: pd.DataFrame, column: str, threshold: float = 2.5) -> pd.DataFrame:
    """Flag values more than ``threshold`` standard deviations from the mean."""
    if threshold <= 0:
        raise ValueError("threshold must be positive")
    s = pd.to_numeric(_ensure_column(df, column), errors="coerce")
    mean, std = s.mean(), s.std(ddof=1)
    if not std or pd.isna(std) or not np.isfinite(std):
        return df.iloc[0:0].copy()
    z = (s - mean) / std
    mask = (z.abs() > threshold).fillna(False)
    flagged = df.loc[mask].copy()
    flagged["anomaly_method"] = "z-score"
    flagged["anomaly_column"] = column
    flagged["z_score"] = z.loc[mask].round(2)
    flagged["anomaly_reason"] = [
        f"z={round(float(value), 2)} exceeds threshold {threshold}"
        for value in z.loc[mask]
    ]
    flagged["z_threshold"] = float(threshold)
    return flagged


def detect_anomalies(
    df: pd.DataFrame,
    column: str,
    methods: Optional[list[str]] = None,
    *,
    iqr_k: float = 1.5,
    zscore_threshold: float = 2.5,
) -> dict:
    """Run the requested methods and return auditable, deduplicated records."""
    methods = methods or ["iqr", "zscore"]
    invalid = [method for method in methods if method not in {"iqr", "zscore"}]
    if invalid:
        raise ValueError(f"unsupported anomaly methods: {invalid}")
    _ensure_column(df, column)
    results: dict[str, pd.DataFrame] = {}
    if "iqr" in methods:
        results["iqr"] = iqr_anomalies(df, column, k=iqr_k)
    if "zscore" in methods:
        results["zscore"] = zscore_anomalies(df, column, threshold=zscore_threshold)

    flagged_indices: set[Any] = set()
    records: list[dict[str, Any]] = []
    for method, flagged_df in results.items():
        for idx, row in flagged_df.iterrows():
            flagged_indices.add(idx)
            record: dict[str, Any] = {
                "row_index": _json_scalar(idx),
                "value": _json_scalar(row[column]),
                "method": row["anomaly_method"],
                "reason": row["anomaly_reason"],
            }
            if "_source_row_id" in row.index:
                record["source_row_id"] = _json_scalar(row["_source_row_id"])
            records.append(record)

    return {
        "column": column,
        "methods_used": methods,
        "iqr_k": iqr_k if "iqr" in methods else None,
        "zscore_threshold": zscore_threshold if "zscore" in methods else None,
        "rows_flagged": len(flagged_indices),
        "total_rows": len(df),
        "flagged_pct": round(100 * len(flagged_indices) / len(df), 2) if len(df) else 0.0,
        "records": records,
    }


def detect_multicolumn_anomalies(
    df: pd.DataFrame,
    columns: Sequence[str],
    methods: Optional[list[str]] = None,
    *,
    iqr_k: float = 1.5,
    zscore_threshold: float = 2.5,
) -> dict[str, Any]:
    """Run anomaly detection on several columns and summarise the union.

    Columns are not combined into a distance score; each column keeps its own
    method and threshold, and the summary reports how many rows are flagged
    by at least one column.
    """
    if not columns:
        raise ValueError("columns cannot be empty")
    per_column: dict[str, Any] = {}
    union: set[Any] = set()
    for column in columns:
        result = detect_anomalies(
            df,
            column,
            methods,
            iqr_k=iqr_k,
            zscore_threshold=zscore_threshold,
        )
        per_column[column] = {
            "rows_flagged": result["rows_flagged"],
            "flagged_pct": result["flagged_pct"],
            "methods_used": result["methods_used"],
        }
        union.update(record["row_index"] for record in result["records"])
    return {
        "columns": list(columns),
        "methods_used": methods or ["iqr", "zscore"],
        "per_column": per_column,
        "rows_flagged_any_column": len(union),
        "total_rows": len(df),
        "flagged_pct_any_column": round(100 * len(union) / len(df), 2) if len(df) else 0.0,
        "note": (
            "A row can be flagged by multiple columns; this union is not a "
            "multivariate distance or a probability."
        ),
    }
