"""Distributed ETL pipeline with an explicit Pandas equivalence check.

The Spark pipeline reads, deduplicates, drops null values, aggregates,
executes Spark SQL and writes partitioned Parquet. A Pandas implementation of
the same logical steps runs on the driver and the aggregate results are
compared row by row. Differences are reported; no "equivalent" claim is made
without evidence.
"""
from __future__ import annotations

import re
import time
from pathlib import Path
from typing import Any, Sequence

import pandas as pd

from ..serialization import write_json
from .spark import SparkConfig, create_spark_session, read_spark, spark_sql, to_pandas_small, write_spark

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")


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
    numeric = []
    for column in columns:
        if column in {"user_id", "quantity", "score"}:
            numeric.append(column)
    return numeric[:2]


def _pandas_equivalent(
    path: str,
    group_by: Sequence[str],
    value_columns: Sequence[str],
) -> tuple[pd.DataFrame, dict[str, int]]:
    frame = pd.read_csv(path)
    before = len(frame)
    if "user_id" in frame.columns:
        frame = frame.drop_duplicates(subset=["user_id"], keep="first")
    duplicates_removed = before - len(frame)
    null_counts = {column: int(frame[column].isna().sum()) for column in value_columns}
    if value_columns:
        frame = frame.dropna(subset=list(value_columns))
    named: dict[str, tuple[str, str]] = {}
    frame = frame.assign(__row_count__=1)
    named["rows"] = ("__row_count__", "size")
    for column in value_columns:
        named[f"{column}_sum"] = (column, "sum")
        named[f"{column}_mean"] = (column, "mean")
    aggregated = (
        frame.groupby(list(group_by), dropna=False, observed=True)
        .agg(**named)
        .reset_index()
    )
    return aggregated, {
        "input_rows": before,
        "rows_after_dedup": int(len(frame)),
        "duplicates_removed": int(duplicates_removed),
        **{f"nulls_{column}": count for column, count in null_counts.items()},
    }


def _compare_frames(
    spark_pdf: pd.DataFrame,
    pandas_pdf: pd.DataFrame,
    group_by: Sequence[str],
    value_columns: Sequence[str],
    *,
    tolerance: float = 1e-6,
) -> dict[str, Any]:
    metrics = ["rows", *[f"{column}_sum" for column in value_columns], *[f"{column}_mean" for column in value_columns]]
    if spark_pdf.empty and pandas_pdf.empty:
        return {"equivalent": True, "rows_compared": 0, "max_abs_diff": {}, "unmatched_rows": 0}
    merged = pandas_pdf.merge(
        spark_pdf,
        on=list(group_by),
        how="outer",
        suffixes=("_pandas", "_spark"),
        indicator=True,
    )
    unmatched = int((merged["_merge"] != "both").sum())
    max_diff: dict[str, float | None] = {}
    for metric in metrics:
        left = pd.to_numeric(merged.get(f"{metric}_pandas"), errors="coerce")
        right = pd.to_numeric(merged.get(f"{metric}_spark"), errors="coerce")
        difference = (left - right).abs()
        max_diff[metric] = round(float(difference.max()), 10) if difference.notna().any() else None
    equivalent = unmatched == 0 and all(
        value is not None and value <= tolerance for value in max_diff.values()
    )
    return {
        "equivalent": bool(equivalent),
        "tolerance": tolerance,
        "rows_compared": int(len(merged) - unmatched),
        "unmatched_rows": unmatched,
        "max_abs_diff": max_diff,
        "note": (
            "Spark includes null group keys and Pandas is called with dropna=False; "
            "tiny floating-point differences are expected."
        ),
    }


def run_distributed_pipeline(
    input_path: str | Path,
    output_dir: str | Path,
    *,
    master: str = "local[*]",
    group_by: Sequence[str] | None = None,
    value_columns: Sequence[str] | None = None,
    database_url: str | None = None,
    spark_config: SparkConfig | None = None,
    spark=None,
    tolerance: float = 1e-6,
) -> dict[str, Any]:
    """Run the Spark ETL and compare its aggregates with Pandas.

    Pass an existing ``spark`` session to keep it alive after the function
    returns (tests/dashboards); otherwise a session is created and stopped.
    """
    config = spark_config or SparkConfig(master=master)
    started = time.perf_counter()
    owns_session = spark is None
    spark = spark or create_spark_session(config)
    logical_start = time.perf_counter()
    try:
        frame = read_spark(spark, input_path, format="csv")
        columns = list(frame.columns)
        keys = _choose_group_columns(columns, group_by)
        values = _choose_value_columns(columns, value_columns)
        read_seconds = time.perf_counter() - logical_start

        from pyspark.sql import Window
        from pyspark.sql import functions as F

        prepared = frame
        if "user_id" in columns:
            # Keep the first physical row per user, matching Pandas keep="first".
            prepared = prepared.withColumn("_input_order", F.monotonically_increasing_id())
            first_row = Window.partitionBy("user_id").orderBy("_input_order")
            prepared = (
                prepared.withColumn("_row_number", F.row_number().over(first_row))
                .filter(F.col("_row_number") == 1)
                .drop("_input_order", "_row_number")
            )
        null_metrics = {
            column: int(prepared.filter(F.col(column).isNull()).count()) for column in values
        }
        if values:
            prepared = prepared.dropna(subset=values)
        prepared_rows = int(prepared.count())
        expressions = [F.count(F.lit(1)).alias("rows")]
        for column in values:
            expressions.append(F.sum(F.col(column)).alias(f"{column}_sum"))
            expressions.append(F.avg(F.col(column)).alias(f"{column}_mean"))
        spark_start = time.perf_counter()
        aggregated = prepared.groupBy(*keys).agg(*expressions)
        aggregate_seconds = time.perf_counter() - spark_start
        spark_pdf = to_pandas_small(aggregated, limit=1_000_000)

        prepared.createOrReplaceTempView("distributed_prepared")
        sql_seconds_start = time.perf_counter()
        if values:
            select_parts = ", ".join(f"SUM({_safe_identifier(column)}) AS total_{column}" for column in values)
            query = (
                f"SELECT {', '.join(_safe_identifier(key) for key in keys)}, "
                f"COUNT(*) AS rows, {select_parts} "
                "FROM distributed_prepared "
                f"GROUP BY {', '.join(_safe_identifier(key) for key in keys)} "
                f"ORDER BY rows DESC LIMIT 20"
            )
        else:
            query = (
                f"SELECT {', '.join(_safe_identifier(key) for key in keys)}, COUNT(*) AS rows "
                "FROM distributed_prepared "
                f"GROUP BY {', '.join(_safe_identifier(key) for key in keys)} "
                "ORDER BY rows DESC LIMIT 20"
            )
        sql_result = to_pandas_small(spark_sql(spark, query), limit=20)
        sql_seconds = time.perf_counter() - sql_seconds_start

        output_root = str(output_dir).rstrip("/")
        parquet_path = f"{output_root}/aggregates"
        write_start = time.perf_counter()
        write_spark(aggregated, parquet_path, format="parquet", mode="overwrite", partition_by=[keys[0]])
        write_seconds = time.perf_counter() - write_start

        pandas_start = time.perf_counter()
        pandas_agg, pandas_counts = _pandas_equivalent(str(input_path), keys, values)
        pandas_seconds = time.perf_counter() - pandas_start
        comparison = _compare_frames(spark_pdf, pandas_agg, keys, values, tolerance=tolerance)

        database_result = None
        if database_url:
            from .. import db

            engine = db.get_engine(database_url)
            rows = db.write_dataframe(
                engine,
                pandas_agg,
                "distributed_channel_metrics",
                if_exists="replace",
                chunksize=1000,
            )
            database_result = {"table": "distributed_channel_metrics", "rows": rows}

        result = {
            "input": str(input_path),
            "output": parquet_path,
            "master": master,
            "group_by": keys,
            "value_columns": values,
            "spark_rows": int(frame.count()),
            "prepared_rows": prepared_rows,
            "aggregate_rows": int(len(spark_pdf)),
            "pandas_counts": pandas_counts,
            "spark_null_counts": null_metrics,
            "comparison": comparison,
            "spark_sql_rows": int(len(sql_result)),
            "spark_sql_preview": sql_result.head(10).to_dict(orient="records"),
            "timings": {
                "read_seconds": round(read_seconds, 4),
                "aggregate_seconds": round(aggregate_seconds, 4),
                "spark_sql_seconds": round(sql_seconds, 4),
                "parquet_write_seconds": round(write_seconds, 4),
                "pandas_equivalent_seconds": round(pandas_seconds, 4),
                "total_seconds": round(time.perf_counter() - started, 4),
            },
            "database": database_result,
            "artifacts": {"parquet": parquet_path},
            "limitations": [
                "Spark driver memory and JVM memory are not directly comparable to Pandas memory.",
                "The comparison covers the selected aggregate metrics, not every intermediate row.",
                "A local[*] run is not a distributed-cluster performance claim.",
            ],
        }
        if not str(output_dir).startswith(("hdfs://", "s3a://", "file://")):
            write_json(Path(output_dir) / "distributed_result.json", result)
        return result
    finally:
        if owns_session:
            spark.stop()
