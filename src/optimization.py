"""Memory optimization and chunked processing for larger-than-memory CSVs.

Claims in this module are backed by measurements returned in the report:
DataFrame memory is measured with ``memory_usage(deep=True)`` and chunked
aggregation only stores group-level accumulators, never the full concatenated
input.
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator, Mapping, Sequence

import numpy as np
import pandas as pd
from pandas.api import types as ptypes

from .serialization import to_jsonable

CHUNKED_AGGREGATIONS = {"sum", "count", "min", "max", "mean"}
_NA_SENTINEL = object()


class OptimizationError(ValueError):
    """A memory optimization or chunked operation cannot be applied."""


@dataclass
class OptimizationResult:
    data: pd.DataFrame
    report: dict[str, Any]


def _usage(df: pd.DataFrame) -> pd.Series:
    return df.memory_usage(deep=True)


def memory_report(df: pd.DataFrame) -> dict[str, Any]:
    """Return deep memory usage overall and per column."""
    usage = _usage(df)
    total = int(usage.sum())
    columns = {
        str(column): {
            "bytes": int(usage.get(column, 0)),
            "mb": round(float(usage.get(column, 0)) / (1024 * 1024), 4),
            "dtype": str(df[column].dtype),
        }
        for column in df.columns
    }
    return {
        "rows": int(len(df)),
        "columns": int(len(df.columns)),
        "total_bytes": total,
        "total_mb": round(total / (1024 * 1024), 4),
        "index_bytes": int(usage.get("Index", 0)),
        "per_column": columns,
    }


def _downcast_integer(series: pd.Series) -> tuple[pd.Series, dict[str, Any] | None]:
    if ptypes.is_bool_dtype(series.dtype) or not ptypes.is_integer_dtype(series.dtype):
        return series, None
    if series.isna().any():
        return series, None
    values = series.to_numpy()
    minimum, maximum = int(values.min()), int(values.max())
    target = None
    for dtype in (np.int8, np.int16, np.int32, np.int64):
        info = np.iinfo(dtype)
        if info.min <= minimum and maximum <= info.max:
            target = dtype
            break
    if target is None or series.dtype == np.dtype(target):
        return series, None
    before = int(series.memory_usage(deep=True))
    converted = series.astype(target)
    after = int(converted.memory_usage(deep=True))
    return converted, {
        "column": str(series.name),
        "action": "integer_downcast",
        "from": str(series.dtype),
        "to": str(converted.dtype),
        "before_bytes": before,
        "after_bytes": after,
        "saved_bytes": max(0, before - after),
    }


def _downcast_float(
    series: pd.Series, *, tolerance: float
) -> tuple[pd.Series, dict[str, Any] | None]:
    if series.dtype != np.dtype("float64"):
        return series, None
    values = series.to_numpy(dtype="float64", copy=False)
    finite = np.isfinite(values)
    converted = series.astype(np.float32)
    candidate = converted.to_numpy(dtype="float64", copy=False)
    if not np.allclose(values[finite], candidate[finite], rtol=tolerance, atol=0.0, equal_nan=True):
        return series, None
    before = int(series.memory_usage(deep=True))
    after = int(converted.memory_usage(deep=True))
    if after >= before:
        return series, None
    return converted, {
        "column": str(series.name),
        "action": "float_downcast",
        "from": str(series.dtype),
        "to": str(converted.dtype),
        "before_bytes": before,
        "after_bytes": after,
        "saved_bytes": before - after,
        "relative_tolerance": tolerance,
    }


def _to_category(
    series: pd.Series,
    *,
    max_category_ratio: float,
    max_categories: int | None,
) -> tuple[pd.Series, dict[str, Any] | None]:
    if ptypes.is_bool_dtype(series.dtype) or ptypes.is_datetime64_any_dtype(series.dtype):
        return series, None
    if not (ptypes.is_object_dtype(series.dtype) or ptypes.is_string_dtype(series.dtype) or ptypes.is_categorical_dtype(series.dtype)):
        return series, None
    if ptypes.is_categorical_dtype(series.dtype):
        return series, None
    present = int(series.notna().sum())
    if present == 0:
        return series, None
    unique = int(series.nunique(dropna=True))
    if max_categories is not None and unique > max_categories:
        return series, None
    if unique / present > max_category_ratio:
        return series, None
    before = int(series.memory_usage(deep=True))
    try:
        converted = series.astype("category")
    except (TypeError, ValueError):
        return series, None
    after = int(converted.memory_usage(deep=True))
    if after >= before:
        return series, None
    return converted, {
        "column": str(series.name),
        "action": "category_encode",
        "from": str(series.dtype),
        "to": str(converted.dtype),
        "unique_values": unique,
        "before_bytes": before,
        "after_bytes": after,
        "saved_bytes": before - after,
    }


def optimize_dataframe(
    df: pd.DataFrame,
    *,
    downcast_integers: bool = True,
    downcast_floats: bool = True,
    categoricals: bool = True,
    max_category_ratio: float = 0.5,
    max_categories: int | None = 10_000,
    float_tolerance: float = 1e-6,
) -> OptimizationResult:
    """Return an optimized copy plus measured before/after memory usage."""
    if not isinstance(df, pd.DataFrame):
        raise TypeError("df must be a pandas DataFrame")
    if not (0 < max_category_ratio <= 1):
        raise OptimizationError("max_category_ratio must be in (0, 1]")
    before = memory_report(df)
    result = df.copy()
    actions: list[dict[str, Any]] = []
    for column in result.columns:
        series = result[column]
        action = None
        if downcast_integers:
            series, action = _downcast_integer(series)
        if downcast_floats and action is None:
            series, action = _downcast_float(series, tolerance=float_tolerance)
        if categoricals and action is None:
            series, action = _to_category(
                series,
                max_category_ratio=max_category_ratio,
                max_categories=max_categories,
            )
        if action is not None:
            result[column] = series
            actions.append(action)
    after = memory_report(result)
    saved = before["total_bytes"] - after["total_bytes"]
    report = {
        "before": before,
        "after": after,
        "saved_bytes": int(saved),
        "saved_mb": round(saved / (1024 * 1024), 4),
        "saved_pct": round(100 * saved / before["total_bytes"], 2) if before["total_bytes"] else 0.0,
        "actions": actions,
    }
    return OptimizationResult(data=result, report=to_jsonable(report))


def _normalise_key(value: Any) -> Any:
    if value is None:
        return _NA_SENTINEL
    try:
        if pd.isna(value):
            return _NA_SENTINEL
    except (TypeError, ValueError):
        pass
    return value


def _restore_key(value: Any) -> Any:
    return np.nan if value is _NA_SENTINEL else value


def _key_tuple(key: Any) -> tuple[Any, ...]:
    if isinstance(key, tuple):
        return tuple(_normalise_key(item) for item in key)
    return (_normalise_key(key),)


def _parse_aggregations(
    aggregations: Mapping[str, str | Sequence[str]],
) -> dict[str, list[str]]:
    if not isinstance(aggregations, Mapping) or not aggregations:
        raise OptimizationError("aggregations must be a non-empty object")
    parsed: dict[str, list[str]] = {}
    for column, operations in aggregations.items():
        ops = [operations] if isinstance(operations, str) else list(operations)
        if not ops:
            raise OptimizationError(f"aggregation list for {column!r} cannot be empty")
        invalid = [op for op in ops if op not in CHUNKED_AGGREGATIONS]
        if invalid:
            raise OptimizationError(
                f"chunked aggregation {invalid} is not supported; allowed: "
                f"{sorted(CHUNKED_AGGREGATIONS)}"
            )
        parsed[str(column)] = [str(op) for op in ops]
    return parsed


def iter_csv_chunks(
    source: str | Path,
    *,
    chunk_size: int = 100_000,
    usecols: Sequence[str] | None = None,
    encoding: str = "utf-8",
    delimiter: str | None = None,
) -> Iterator[pd.DataFrame]:
    """Yield CSV chunks without materialising the whole file."""
    if chunk_size < 1:
        raise OptimizationError("chunk_size must be positive")
    try:
        reader = pd.read_csv(
            source,
            chunksize=int(chunk_size),
            usecols=list(usecols) if usecols else None,
            encoding=encoding,
            sep=delimiter if delimiter else ",",
            on_bad_lines="error",
        )
    except (pd.errors.ParserError, UnicodeDecodeError, ValueError) as exc:
        raise OptimizationError(f"cannot read CSV chunks: {exc}") from exc
    yield from reader


def chunked_aggregate(
    source: str | Path,
    by: str | Sequence[str],
    aggregations: Mapping[str, str | Sequence[str]],
    *,
    chunk_size: int = 100_000,
    encoding: str = "utf-8",
    delimiter: str | None = None,
) -> dict[str, Any]:
    """Incrementally aggregate a CSV using only per-group accumulators.

    Semantics match ``pandas.groupby(..., dropna=False)`` for sum/count/min/
    max/mean. The source file is streamed chunk by chunk; chunks are not
    concatenated into one DataFrame.
    """
    keys = [by] if isinstance(by, str) else list(by)
    if not keys:
        raise OptimizationError("by must contain at least one column")
    parsed = _parse_aggregations(aggregations)
    needed = list(dict.fromkeys([*keys, *parsed]))
    started = time.perf_counter()
    chunks = 0
    rows = 0
    accumulators: dict[tuple[Any, ...], dict[str, float | int]] = {}

    for chunk in iter_csv_chunks(
        source,
        chunk_size=chunk_size,
        usecols=needed,
        encoding=encoding,
        delimiter=delimiter,
    ):
        missing = [column for column in needed if column not in chunk.columns]
        if missing:
            raise OptimizationError(f"CSV is missing columns: {missing}")
        chunks += 1
        rows += len(chunk)
        for column, operations in parsed.items():
            requested: list[str] = []
            for operation in operations:
                for required in (("sum", "count") if operation == "mean" else (operation,)):
                    if required not in requested:
                        requested.append(required)
            grouped = chunk.groupby(keys, dropna=False, sort=False, observed=True)[column].agg(requested)
            if isinstance(grouped, pd.Series):
                grouped = grouped.to_frame(name=request[0])
            for raw_key, values in grouped.iterrows():
                key = _key_tuple(raw_key)
                acc = accumulators.setdefault(key, {})
                value_map = values.to_dict()
                for operation in operations:
                    if operation == "mean":
                        total_key = f"{column}__mean_sum"
                        count_key = f"{column}__mean_count"
                        count = float(value_map.get("count", 0) or 0)
                        total = float(value_map.get("sum", 0) or 0)
                        acc[total_key] = float(acc.get(total_key, 0.0)) + total
                        acc[count_key] = float(acc.get(count_key, 0.0)) + count
                    elif operation == "sum":
                        acc[f"{column}__sum"] = float(acc.get(f"{column}__sum", 0.0)) + float(value_map.get("sum", 0) or 0)
                    elif operation == "count":
                        acc[f"{column}__count"] = float(acc.get(f"{column}__count", 0.0)) + float(value_map.get("count", 0) or 0)
                    elif operation == "min":
                        current = value_map.get("min")
                        if current is not None and not (isinstance(current, float) and np.isnan(current)):
                            acc[f"{column}__min"] = min(acc.get(f"{column}__min", current), current)
                    elif operation == "max":
                        current = value_map.get("max")
                        if current is not None and not (isinstance(current, float) and np.isnan(current)):
                            acc[f"{column}__max"] = max(acc.get(f"{column}__max", current), current)

    output_rows: list[dict[str, Any]] = []
    multiple_outputs = sum(len(operations) for operations in parsed.values()) > 1
    for key, acc in accumulators.items():
        row = {column: _restore_key(value) for column, value in zip(keys, key)}
        for column, operations in parsed.items():
            for operation in operations:
                if operation == "mean":
                    count = acc.get(f"{column}__mean_count", 0.0)
                    value = acc.get(f"{column}__mean_sum", 0.0) / count if count else np.nan
                else:
                    value = acc.get(f"{column}__{operation}", np.nan)
                name = f"{column}_{operation}" if multiple_outputs else column
                row[name] = value
        output_rows.append(row)
    result = pd.DataFrame(output_rows)
    if not result.empty:
        try:
            result = result.sort_values(keys, na_position="last").reset_index(drop=True)
        except TypeError:
            # Mixed key types cannot be ordered; deterministic sort by string form.
            result = (
                result.assign(**{"__sort_key": result[keys].astype(str).agg("|".join, axis=1)})
                .sort_values("__sort_key")
                .drop(columns="__sort_key")
                .reset_index(drop=True)
            )
    report = {
        "rows_processed": rows,
        "chunks": chunks,
        "chunk_size": chunk_size,
        "groups": int(len(result)),
        "duration_ms": round((time.perf_counter() - started) * 1000, 2),
        "aggregations": {column: list(operations) for column, operations in parsed.items()},
        "dropna": False,
    }
    return {"data": result, "report": to_jsonable(report)}


def write_parquet(
    df: pd.DataFrame,
    path: str | Path,
    *,
    compression: str = "zstd",
    partition_cols: Sequence[str] | None = None,
) -> Path:
    """Write compressed Parquet, optionally partitioned."""
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    try:
        df.to_parquet(
            destination,
            engine="pyarrow",
            compression=compression,
            index=False,
            partition_cols=list(partition_cols) if partition_cols else None,
        )
    except ImportError as exc:  # pragma: no cover
        raise OptimizationError(
            "Parquet requires pyarrow; install pyarrow==18.1.0"
        ) from exc
    return destination


def read_parquet(path: str | Path, *, columns: Sequence[str] | None = None) -> pd.DataFrame:
    """Read Parquet with column projection."""
    try:
        return pd.read_parquet(path, engine="pyarrow", columns=list(columns) if columns else None)
    except ImportError as exc:  # pragma: no cover
        raise OptimizationError(
            "Parquet requires pyarrow; install pyarrow==18.1.0"
        ) from exc
