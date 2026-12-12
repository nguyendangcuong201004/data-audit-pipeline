"""Distributed ETL with deterministic deduplication and bounded validation.

The Spark job is the primary processing path. Pandas is used only as a small,
bounded reference for equivalence checking; large inputs are not loaded into
Pandas by default. The database sink appends run-tagged rows and never drops or
replaces an existing analytics table.

Logical pipeline:

    CSV -> exact-row deduplication -> null filtering -> group/aggregate
        -> Spark SQL -> validated Parquet -> optional bounded Pandas check
        -> optional append-only PostgreSQL analytics sink
"""
from __future__ import annotations

import re
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

import pandas as pd

from ..serialization import write_json
from .spark import (
    SparkConfig,
    create_spark_session,
    deduplicate,
    read_spark,
    spark_sql,
    to_pandas_small,
    write_spark,
)

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_COUNT_KEYS = {"input_rows", "dedup_rows", "duplicates_removed", "prepared_rows"}


def _safe_identifier(name: str) -> str:
    if not _IDENTIFIER.fullmatch(name):
        raise ValueError(f"invalid SQL identifier: {name!r}")
    return name


def _choose_group_columns(columns: Sequence[str], requested: Sequence[str] | None) -> list[str]:
    if requested:
        missing = [column for column in requested if column not in columns]
        if missing:
            raise ValueError(f"group_by columns not found: {missing}")
        return [_safe_identifier(column) for column in requested]
    candidates = [column for column in ("country", "acquisition_channel") if column in columns]
    if not candidates:
        raise ValueError("provide group_by columns; no default country/acquisition_channel found")
    return candidates


def _choose_value_columns(
    columns: Sequence[str],
    requested: Sequence[str] | None,
) -> list[str]:
    if requested:
        missing = [column for column in requested if column not in columns]
        if missing:
            raise ValueError(f"value columns not found: {missing}")
        return [_safe_identifier(column) for column in requested]
    preferred = [column for column in ("amount", "revenue", "transaction_amount") if column in columns]
    if preferred:
        return preferred[:2]
    return [column for column in columns if column in {"user_id", "quantity", "score"}][:2]


def _pandas_equivalent(
    path: str | Path,
    group_by: Sequence[str],
    value_columns: Sequence[str],
) -> tuple[pd.DataFrame, dict[str, int]]:
    """Compute a Pandas reference using the same logical steps as Spark.

    Only called for inputs below ``comparison_max_rows`` so a large dataset is
    never pulled into the driver just for validation.
    """
    frame = pd.read_csv(path)
    input_rows = int(len(frame))
    # Full-row deduplication is deterministic and matches Spark's set semantics.
    frame = frame.drop_duplicates(keep="first")
    dedup_rows = int(len(frame))
    duplicates_removed = input_rows - dedup_rows
    null_counts = {column: int(frame[column].isna().sum()) for column in value_columns}
    if value_columns:
        frame = frame.dropna(subset=list(value_columns))
    prepared_rows = int(len(frame))
    frame = frame.assign(__row_count__=1)
    named: dict[str, tuple[str, str]] = {"rows": ("__row_count__", "size")}
    for column in value_columns:
        named[f"{column}_sum"] = (column, "sum")
        named[f"{column}_mean"] = (column, "mean")
    if frame.empty:
        aggregated = pd.DataFrame(columns=[*group_by, *named])
    else:
        aggregated = (
            frame.groupby(list(group_by), dropna=False, observed=True)
            .agg(**named)
            .reset_index()
        )
    counts = {
        "input_rows": input_rows,
        "dedup_rows": dedup_rows,
        "duplicates_removed": duplicates_removed,
        "prepared_rows": prepared_rows,
        **{f"nulls_{column}": count for column, count in null_counts.items()},
    }
    return aggregated, counts


def _compare_counts(spark_counts: Mapping[str, int], pandas_counts: Mapping[str, Any]) -> dict[str, Any]:
    """Compare row/null counts before and after each logical stage."""
    shared = sorted(key for key in spark_counts if key in pandas_counts and key not in {"aggregate_rows"})
    mismatches = []
    for key in shared:
        if int(spark_counts[key]) != int(pandas_counts[key]):
            mismatches.append(
                {"metric": key, "spark": int(spark_counts[key]), "pandas": int(pandas_counts[key])}
            )
    return {
        "equivalent": not mismatches,
        "checked_metrics": shared,
        "mismatches": mismatches,
    }


def _compare_frames(
    spark_pdf: pd.DataFrame,
    pandas_pdf: pd.DataFrame,
    group_by: Sequence[str],
    value_columns: Sequence[str],
    *,
    tolerance: float = 1e-6,
) -> dict[str, Any]:
    """Compare aggregate rows with explicit missing-metric and total checks."""
    metrics = [
        "rows",
        *[f"{column}_sum" for column in value_columns],
        *[f"{column}_mean" for column in value_columns],
    ]
    if spark_pdf.empty and pandas_pdf.empty:
        return {
            "performed": True,
            "equivalent": True,
            "rows_compared": 0,
            "unmatched_rows": 0,
            "max_abs_diff": {metric: 0.0 for metric in metrics},
            "missing_metrics": [],
            "row_totals": {"spark": 0, "pandas": 0, "match": True},
        }
    if spark_pdf.empty or pandas_pdf.empty:
        return {
            "performed": True,
            "equivalent": False,
            "rows_compared": 0,
            "unmatched_rows": max(len(spark_pdf), len(pandas_pdf)),
            "max_abs_diff": {metric: None for metric in metrics},
            "missing_metrics": [],
            "reason": "one side produced zero aggregate rows",
            "row_totals": {
                "spark": int(pd.to_numeric(spark_pdf.get("rows"), errors="coerce").fillna(0).sum()),
                "pandas": int(pd.to_numeric(pandas_pdf.get("rows"), errors="coerce").fillna(0).sum()),
                "match": False,
            },
        }

    try:
        merged = pandas_pdf.merge(
            spark_pdf,
            on=list(group_by),
            how="outer",
            suffixes=("_pandas", "_spark"),
            indicator=True,
        )
    except (KeyError, ValueError) as exc:
        return {
            "performed": True,
            "equivalent": False,
            "rows_compared": 0,
            "unmatched_rows": 0,
            "max_abs_diff": {metric: None for metric in metrics},
            "missing_metrics": [],
            "reason": f"cannot align aggregate rows: {exc}",
        }

    unmatched = int((merged["_merge"] != "both").sum())
    missing_metrics = [metric for metric in metrics if f"{metric}_spark" not in merged or f"{metric}_pandas" not in merged]
    max_diff: dict[str, float | None] = {}
    differences_within_tolerance = True
    for metric in metrics:
        if metric in missing_metrics:
            max_diff[metric] = None
            differences_within_tolerance = False
            continue
        left = pd.to_numeric(merged[f"{metric}_pandas"], errors="coerce")
        right = pd.to_numeric(merged[f"{metric}_spark"], errors="coerce")
        difference = (left - right).abs()
        maximum = float(difference.max()) if difference.notna().any() else 0.0
        max_diff[metric] = round(maximum, 10)
        if maximum > tolerance:
            differences_within_tolerance = False

    spark_total = int(pd.to_numeric(spark_pdf.get("rows"), errors="coerce").fillna(0).sum())
    pandas_total = int(pd.to_numeric(pandas_pdf.get("rows"), errors="coerce").fillna(0).sum())
    rows_match = spark_total == pandas_total
    equivalent = unmatched == 0 and not missing_metrics and differences_within_tolerance and rows_match
    return {
        "performed": True,
        "equivalent": bool(equivalent),
        "tolerance": tolerance,
        "rows_compared": int(len(merged) - unmatched),
        "unmatched_rows": unmatched,
        "missing_metrics": missing_metrics,
        "max_abs_diff": max_diff,
        "row_totals": {"spark": spark_total, "pandas": pandas_total, "match": rows_match},
        "checks": {
            "all_keys_match": unmatched == 0,
            "all_metrics_present": not missing_metrics,
            "metrics_within_tolerance": differences_within_tolerance,
            "row_totals_match": rows_match,
        },
        "note": (
            "Spark includes null group keys, and Pandas groupby uses dropna=False. "
            "Small floating-point differences are tolerated by the configured tolerance."
        ),
    }


def _spark_counts(prepared, value_columns: Sequence[str], input_rows: int, dedup_rows: int) -> dict[str, int]:
    null_counts = {
        column: int(prepared.filter(f"`{column}` IS NULL").count()) for column in value_columns
    }
    return {
        "input_rows": input_rows,
        "dedup_rows": dedup_rows,
        "duplicates_removed": input_rows - dedup_rows,
        "prepared_rows": int(prepared.count()),
        **{f"nulls_{column}": count for column, count in null_counts.items()},
    }


def _aggregate_sql(keys: Sequence[str], values: Sequence[str]) -> str:
    parts = ["COUNT(*) AS rows"]
    for column in values:
        parts.append(f"SUM({_safe_identifier(column)}) AS {column}_sum")
        parts.append(f"AVG({_safe_identifier(column)}) AS {column}_mean")
    return (
        f"SELECT {', '.join(_safe_identifier(key) for key in keys)}, {', '.join(parts)} "
        "FROM distributed_prepared "
        f"GROUP BY {', '.join(_safe_identifier(key) for key in keys)}"
    )


def run_distributed_pipeline(
    input_path: str | Path,
    output_dir: str | Path,
    *,
    master: str = "local[*]",
    group_by: Sequence[str] | None = None,
    value_columns: Sequence[str] | None = None,
    database_url: str | None = None,
    database_table: str = "distributed_channel_metrics",
    spark_config: SparkConfig | None = None,
    spark=None,
    tolerance: float = 1e-6,
    comparison_max_rows: int = 100_000,
    max_collect_rows: int = 100_000,
) -> dict[str, Any]:
    """Run the Spark ETL and validate it without unbounded driver collection.

    - Exact duplicate rows are removed deterministically.
    - Pandas equivalence is skipped for inputs above ``comparison_max_rows``.
    - Aggregate results are collected only up to ``max_collect_rows``.
    - The optional database sink appends run-tagged rows; it never replaces a
      table. The Parquet output is overwritten because it is an explicit ETL
      artifact path.
    """
    if comparison_max_rows < 1 or max_collect_rows < 1:
        raise ValueError("comparison_max_rows and max_collect_rows must be positive")
    if tolerance < 0:
        raise ValueError("tolerance must be non-negative")
    config = spark_config or SparkConfig(master=master)
    started = time.perf_counter()
    owns_session = spark is None
    spark = spark or create_spark_session(config)
    run_id = str(uuid.uuid4())
    created_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    try:
        read_started = time.perf_counter()
        frame = read_spark(spark, input_path, format="csv")
        columns = list(frame.columns)
        keys = _choose_group_columns(columns, group_by)
        values = _choose_value_columns(columns, value_columns)
        read_seconds = time.perf_counter() - read_started

        # Deterministic full-row dedup. A subset-based dedup would require an
        # explicit order_by and is exposed by src.distributed.spark.deduplicate.
        dedup_started = time.perf_counter()
        prepared = deduplicate(frame)
        input_rows = int(frame.count())
        dedup_rows = int(prepared.count())
        spark_counts = _spark_counts(prepared, values, input_rows, dedup_rows)
        if values:
            prepared = prepared.dropna(subset=values)
        # Recompute prepared row count after null filtering for exact validation.
        prepared_rows = int(prepared.count())
        spark_counts["prepared_rows"] = prepared_rows
        dedup_seconds = time.perf_counter() - dedup_started

        from pyspark.sql import functions as F

        expressions = [F.count(F.lit(1)).alias("rows")]
        for column in values:
            expressions.append(F.sum(F.col(column)).alias(f"{column}_sum"))
            expressions.append(F.avg(F.col(column)).alias(f"{column}_mean"))
        aggregate_started = time.perf_counter()
        aggregated = prepared.groupBy(*keys).agg(*expressions)
        aggregate_seconds = time.perf_counter() - aggregate_started
        aggregate_rows = int(aggregated.count())
        collect_limited = aggregate_rows > max_collect_rows
        spark_pdf = None if collect_limited else to_pandas_small(aggregated, limit=max_collect_rows + 1)

        prepared.createOrReplaceTempView("distributed_prepared")
        sql_started = time.perf_counter()
        sql_result = None
        sql_comparison: dict[str, Any] = {"performed": False, "reason": "aggregate collection limit exceeded"}
        if not collect_limited:
            sql_frame = spark_sql(spark, _aggregate_sql(keys, values))
            sql_result = to_pandas_small(sql_frame, limit=max_collect_rows + 1)
            sql_comparison = _compare_frames(
                sql_result,
                spark_pdf,
                keys,
                values,
                tolerance=tolerance,
            )
        sql_seconds = time.perf_counter() - sql_started

        output_root = str(output_dir).rstrip("/")
        parquet_path = f"{output_root}/aggregates"
        write_started = time.perf_counter()
        write_spark(aggregated, parquet_path, format="parquet", mode="overwrite", partition_by=[keys[0]])
        write_seconds = time.perf_counter() - write_started

        parquet_reader = read_spark(spark, parquet_path, format="parquet")
        parquet_rows = int(parquet_reader.count())
        parquet_columns = list(parquet_reader.columns)
        parquet_schema = dict(parquet_reader.dtypes)
        parquet_check = {
            "rows": parquet_rows,
            "columns": parquet_columns,
            "schema": parquet_schema,
            "row_count_matches": parquet_rows == aggregate_rows,
        }

        pandas_counts: dict[str, Any]
        comparison: dict[str, Any]
        if input_rows > comparison_max_rows:
            pandas_counts = {
                "skipped": True,
                "reason": (
                    f"source rows {input_rows} exceed comparison_max_rows "
                    f"{comparison_max_rows}; full Pandas load avoided"
                ),
            }
            comparison = {
                "performed": False,
                "equivalent": None,
                "reason": pandas_counts["reason"],
            }
        elif spark_pdf is None:
            pandas_counts = {
                "skipped": True,
                "reason": (
                    f"aggregate rows {aggregate_rows} exceed max_collect_rows "
                    f"{max_collect_rows}; driver collection avoided"
                ),
            }
            comparison = {
                "performed": False,
                "equivalent": None,
                "reason": pandas_counts["reason"],
            }
        else:
            pandas_started = time.perf_counter()
            pandas_agg, pandas_counts = _pandas_equivalent(input_path, keys, values)
            pandas_seconds = time.perf_counter() - pandas_started
            comparison = _compare_frames(spark_pdf, pandas_agg, keys, values, tolerance=tolerance)
            comparison["counts"] = _compare_counts(
                {key: value for key, value in spark_counts.items()},
                pandas_counts,
            )
            comparison["equivalent"] = bool(
                comparison.get("equivalent") and comparison["counts"]["equivalent"]
            )
            comparison["pandas_seconds"] = round(pandas_seconds, 4)

        database_result = None
        if database_url:
            if spark_pdf is None:
                database_result = {
                    "written": False,
                    "reason": "aggregate collection limit exceeded; database sink skipped",
                }
            else:
                from .. import db

                db_frame = spark_pdf.copy()
                db_frame.insert(0, "etl_run_id", run_id)
                db_frame.insert(1, "created_at", created_at)
                engine = db.get_engine(database_url)
                try:
                    rows = db.write_dataframe(
                        engine,
                        db_frame,
                        database_table,
                        if_exists="append",
                        chunksize=1000,
                    )
                finally:
                    engine.dispose()
                database_result = {
                    "written": True,
                    "table": database_table,
                    "if_exists": "append",
                    "etl_run_id": run_id,
                    "rows": rows,
                }

        result = {
            "run_id": run_id,
            "input": str(input_path),
            "output": parquet_path,
            "master": master,
            "group_by": keys,
            "value_columns": values,
            "spark_rows": input_rows,
            "dedup_rows": dedup_rows,
            "prepared_rows": prepared_rows,
            "aggregate_rows": aggregate_rows,
            "collected_aggregates": not collect_limited,
            "pandas_counts": pandas_counts,
            "spark_counts": spark_counts,
            "comparison": comparison,
            "sql_comparison": sql_comparison,
            "spark_sql_rows": int(len(sql_result)) if sql_result is not None else 0,
            "spark_sql_preview": (
                sql_result.head(10).to_dict(orient="records")
                if sql_result is not None
                else []
            ),
            "parquet": parquet_check,
            "timings": {
                "read_seconds": round(read_seconds, 4),
                "dedup_null_seconds": round(dedup_seconds, 4),
                "aggregate_seconds": round(aggregate_seconds, 4),
                "spark_sql_seconds": round(sql_seconds, 4),
                "parquet_write_seconds": round(write_seconds, 4),
                "total_seconds": round(time.perf_counter() - started, 4),
            },
            "database": database_result,
            "artifacts": {"parquet": parquet_path},
            "limitations": [
                "Spark driver memory and JVM memory are not directly comparable to Pandas memory.",
                "Pandas equivalence is intentionally skipped above comparison_max_rows; this avoids loading a large dataset into the driver.",
                "A local[*] run is not a distributed-cluster performance claim.",
                "Parquet output is overwritten because it is a produced artifact; the optional DB sink appends run-tagged rows.",
            ],
        }
        if not str(output_dir).startswith(("hdfs://", "s3a://", "file://")):
            write_json(Path(output_dir) / "distributed_result.json", result)
        return result
    finally:
        if owns_session:
            spark.stop()
