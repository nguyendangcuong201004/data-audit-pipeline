"""Optional PySpark helpers.

PySpark is not installed by the core requirements. Importing this module is
safe; a clear :class:`BigDataDependencyError` is raised only when a Spark
session is requested without PySpark installed.
"""
from __future__ import annotations

import os
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping, Sequence

import pandas as pd

from ..transforms import FilterSpec, TransformError

ALLOWED_SPARK_AGGREGATIONS = {"sum", "avg", "mean", "min", "max", "count", "countDistinct"}
ALLOWED_SPARK_FORMATS = {"csv", "json", "parquet"}
ALLOWED_SPARK_JOINS = {"inner", "left", "right", "outer"}
_ALLOWED_CASTS = {
    "string",
    "integer",
    "long",
    "double",
    "float",
    "boolean",
    "date",
    "timestamp",
    "decimal",
}
_VIEW_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")


class BigDataDependencyError(RuntimeError):
    """PySpark or Java is not available."""


@dataclass(frozen=True)
class SparkConfig:
    master: str = "local[*]"
    app_name: str = "data-audit-pipeline"
    shuffle_partitions: int = 8
    driver_memory: str | None = None
    executor_memory: str | None = None
    jars: tuple[str, ...] = ()
    hadoop_conf_dir: str | None = None
    python_executable: str = sys.executable
    extra_conf: Mapping[str, str] = field(default_factory=dict)
    log_level: str = "WARN"

    def to_dict(self) -> dict[str, Any]:
        return {
            "master": self.master,
            "app_name": self.app_name,
            "shuffle_partitions": self.shuffle_partitions,
            "driver_memory": self.driver_memory,
            "executor_memory": self.executor_memory,
            "jars": list(self.jars),
            "hadoop_conf_dir": self.hadoop_conf_dir,
            "python_executable": self.python_executable,
            "extra_conf": dict(self.extra_conf),
        }


def create_spark_session(config: SparkConfig | None = None):
    """Create (or reuse) a SparkSession; raises if PySpark is unavailable."""
    cfg = config or SparkConfig()
    try:
        from pyspark.sql import SparkSession
    except ImportError as exc:  # pragma: no cover - optional dependency
        raise BigDataDependencyError(
            "PySpark is not installed; install requirements-bigdata.txt "
            "and run with Java 17+"
        ) from exc
    try:
        os.environ.setdefault("PYSPARK_PYTHON", cfg.python_executable)
        os.environ.setdefault("PYSPARK_DRIVER_PYTHON", cfg.python_executable)
        builder = SparkSession.builder.master(cfg.master).appName(cfg.app_name)
        builder = builder.config("spark.sql.shuffle.partitions", str(cfg.shuffle_partitions))
        builder = builder.config("spark.ui.enabled", "false")
        builder = builder.config("spark.pyspark.python", cfg.python_executable)
        builder = builder.config("spark.pyspark.driver.python", cfg.python_executable)
        if cfg.driver_memory:
            builder = builder.config("spark.driver.memory", cfg.driver_memory)
        if cfg.executor_memory:
            builder = builder.config("spark.executor.memory", cfg.executor_memory)
        if cfg.hadoop_conf_dir:
            os.environ["HADOOP_CONF_DIR"] = cfg.hadoop_conf_dir
        if cfg.jars:
            for jar in cfg.jars:
                if not Path(jar).exists():
                    raise BigDataDependencyError(f"Spark jar not found: {jar}")
            builder = builder.config("spark.jars", ",".join(cfg.jars))
        for key, value in cfg.extra_conf.items():
            builder = builder.config(str(key), str(value))
        session = builder.getOrCreate()
        session.sparkContext.setLogLevel(cfg.log_level)
        return session
    except BigDataDependencyError:
        raise
    except Exception as exc:  # noqa: BLE001 - JVM startup errors are environment-specific
        raise BigDataDependencyError(
            f"cannot start Spark ({cfg.master}): {exc}. PySpark requires Java 17+ "
            "and a working JAVA_HOME."
        ) from exc


def read_spark(
    spark,
    path: str | Path,
    *,
    format: str = "csv",
    options: Mapping[str, Any] | None = None,
):
    """Read a Spark DataFrame with safe format/option handling."""
    kind = format.lower()
    if kind not in ALLOWED_SPARK_FORMATS:
        raise ValueError(f"format must be one of {sorted(ALLOWED_SPARK_FORMATS)}")
    reader = spark.read.format(kind)
    merged: dict[str, Any] = {}
    if kind == "csv":
        merged.update({"header": "true", "inferSchema": "true"})
    merged.update(dict(options or {}))
    return reader.options(**{str(key): str(value) for key, value in merged.items()}).load(str(path))


def _ensure_spark_columns(df, columns: Sequence[str], *, context: str) -> None:
    missing = [column for column in columns if column not in df.columns]
    if missing:
        raise ValueError(f"{context}: unknown columns {missing}")


def cast_columns(df, casts: Mapping[str, str]):
    """Cast Spark columns to an allow-listed set of types."""
    from pyspark.sql import functions as F

    _ensure_spark_columns(df, list(casts), context="cast")
    result = df
    for column, target in casts.items():
        lowered = str(target).lower()
        if lowered not in _ALLOWED_CASTS:
            raise ValueError(f"unsupported Spark cast {target!r}; allowed: {sorted(_ALLOWED_CASTS)}")
        result = result.withColumn(column, F.col(column).cast(lowered))
    return result


def fill_missing(df, mapping: Mapping[str, Any]):
    """Replace nulls with explicit values; columns are validated."""
    _ensure_spark_columns(df, list(mapping), context="fill_missing")
    return df.fillna(dict(mapping))


def drop_nulls(df, subset: Sequence[str] | None = None):
    if subset:
        _ensure_spark_columns(df, subset, context="drop_nulls")
    return df.dropna(subset=list(subset) if subset else None)


def deduplicate(
    df,
    *,
    subset: Sequence[str] | None = None,
    order_by: Sequence[str] | str | None = None,
):
    """Remove duplicates deterministically.

    - With no subset, exact duplicate rows are removed (the resulting *set* is
      deterministic).
    - Deduplicating by a subset requires an explicit ``order_by``; the first
      row according to that order is retained. Remaining columns are used as
      tie-breakers, so the selection does not depend on Spark partition
      scheduling. Without ``order_by`` the function refuses rather than
      silently keeping an arbitrary row.
    """
    if not subset:
        return df.dropDuplicates()

    keys = [subset] if isinstance(subset, str) else list(subset)
    _ensure_spark_columns(df, keys, context="deduplicate")
    if not order_by:
        raise ValueError(
            "deduplicate by subset requires order_by for deterministic row selection"
        )
    ordering = [order_by] if isinstance(order_by, str) else list(order_by)
    if not ordering:
        raise ValueError("order_by cannot be empty")
    _ensure_spark_columns(df, ordering, context="deduplicate order_by")
    tie_breakers = [column for column in df.columns if column not in keys and column not in ordering]
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    window = Window.partitionBy(*keys).orderBy(*[F.col(column) for column in [*ordering, *tie_breakers]])
    marker = "__dedup_row_number__"
    return (
        df.withColumn(marker, F.row_number().over(window))
        .filter(F.col(marker) == 1)
        .drop(marker)
    )


def drop_duplicates(
    df,
    subset: Sequence[str] | None = None,
    *,
    order_by: Sequence[str] | str | None = None,
):
    """Backward-compatible wrapper around :func:`deduplicate`."""
    return deduplicate(df, subset=subset, order_by=order_by)


def filter_frame(df, filters: Sequence[FilterSpec | Mapping[str, Any]]):
    """Apply typed filters to a Spark DataFrame (no raw SQL expressions)."""
    from pyspark.sql import functions as F

    parsed = [item if isinstance(item, FilterSpec) else FilterSpec.from_dict(item) for item in filters]
    combined = None
    for spec in parsed:
        _ensure_spark_columns(df, [spec.column], context="filter")
        column = F.col(spec.column)
        if spec.op == "eq":
            condition = column == spec.value
        elif spec.op == "ne":
            condition = column != spec.value
        elif spec.op == "gt":
            condition = column > spec.value
        elif spec.op == "gte":
            condition = column >= spec.value
        elif spec.op == "lt":
            condition = column < spec.value
        elif spec.op == "lte":
            condition = column <= spec.value
        elif spec.op == "in":
            condition = column.isin(list(spec.value))
        elif spec.op == "not_in":
            condition = ~column.isin(list(spec.value))
        elif spec.op == "between":
            low, high = spec.value
            condition = column.between(low, high)
        elif spec.op == "is_null":
            condition = column.isNull()
        elif spec.op == "not_null":
            condition = column.isNotNull()
        elif spec.op == "contains":
            condition = column.contains(str(spec.value))
        elif spec.op == "startswith":
            condition = column.startswith(str(spec.value))
        elif spec.op == "endswith":
            condition = column.endswith(str(spec.value))
        else:  # pragma: no cover - FilterSpec validates ops
            raise TransformError(f"unsupported Spark filter op {spec.op!r}")
        combined = condition if combined is None else (combined & condition)
    return df if combined is None else df.filter(combined)


def aggregate(df, by: str | Sequence[str], aggregations: Mapping[str, str | Sequence[str]]):
    """Group and aggregate on Spark; output columns are flattened."""
    from pyspark.sql import functions as F

    keys = [by] if isinstance(by, str) else list(by)
    _ensure_spark_columns(df, keys, context="groupBy")
    expressions = []
    for column, operations in aggregations.items():
        _ensure_spark_columns(df, [column], context="aggregation")
        ops = [operations] if isinstance(operations, str) else list(operations)
        if not ops:
            raise ValueError(f"aggregation list for {column!r} cannot be empty")
        for operation in ops:
            if operation not in ALLOWED_SPARK_AGGREGATIONS:
                raise ValueError(
                    f"unsupported Spark aggregation {operation!r}; "
                    f"allowed: {sorted(ALLOWED_SPARK_AGGREGATIONS)}"
                )
            if operation == "countDistinct":
                expression = F.countDistinct(F.col(column))
                alias = f"{column}_countDistinct"
            else:
                expression = getattr(F, operation)(F.col(column))
                alias = f"{column}_{operation}"
            expressions.append(expression.alias(alias))
    return df.groupBy(*keys).agg(*expressions)


def join_frames(left, right, *, on: str | Sequence[str], how: str = "inner"):
    """Join Spark DataFrames with validated keys and join type."""
    keys = [on] if isinstance(on, str) else list(on)
    if not keys:
        raise ValueError("join requires at least one key")
    if how not in ALLOWED_SPARK_JOINS:
        raise ValueError(f"join how must be one of {sorted(ALLOWED_SPARK_JOINS)}")
    _ensure_spark_columns(left, keys, context="join left")
    _ensure_spark_columns(right, keys, context="join right")
    return left.join(right, on=keys, how=how)


def window_analysis(
    df,
    *,
    partition_by: Sequence[str],
    order_by: str,
    value: str | None = None,
    output: str,
    operation: str = "row_number",
    periods: int = 1,
):
    """Add a window-function column (rank/row_number/running sum/lag)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    _ensure_spark_columns(df, [*partition_by, order_by], context="window")
    if output in df.columns:
        raise ValueError(f"window output column {output!r} already exists")
    window = Window.partitionBy(*partition_by).orderBy(order_by)
    if operation == "row_number":
        result = df.withColumn(output, F.row_number().over(window))
    elif operation == "rank":
        result = df.withColumn(output, F.rank().over(window))
    elif operation == "dense_rank":
        result = df.withColumn(output, F.dense_rank().over(window))
    elif operation == "running_sum":
        if not value:
            raise ValueError("running_sum requires a value column")
        _ensure_spark_columns(df, [value], context="window")
        running = Window.partitionBy(*partition_by).orderBy(order_by).rowsBetween(
            Window.unboundedPreceding, Window.currentRow
        )
        result = df.withColumn(output, F.sum(F.col(value)).over(running))
    elif operation == "lag":
        if not value:
            raise ValueError("lag requires a value column")
        _ensure_spark_columns(df, [value], context="window")
        result = df.withColumn(output, F.lag(F.col(value), int(periods)).over(window))
    else:
        raise ValueError("operation must be row_number, rank, dense_rank, running_sum or lag")
    return result


def spark_sql(spark, sql: str, views: Mapping[str, Any] | None = None):
    """Run a trusted SQL query after registering validated temporary views."""
    for name, dataframe in (views or {}).items():
        if not _VIEW_NAME.fullmatch(name):
            raise ValueError(f"invalid temporary view name {name!r}")
        dataframe.createOrReplaceTempView(name)
    return spark.sql(sql)


def write_spark(
    df,
    path: str | Path,
    *,
    format: str = "parquet",
    mode: str = "overwrite",
    partition_by: Sequence[str] | None = None,
    options: Mapping[str, Any] | None = None,
) -> None:
    if format.lower() not in ALLOWED_SPARK_FORMATS:
        raise ValueError(f"format must be one of {sorted(ALLOWED_SPARK_FORMATS)}")
    if mode not in {"overwrite", "append", "ignore", "error"}:
        raise ValueError("mode must be overwrite, append, ignore or error")
    writer = df.write.mode(mode).format(format.lower()).options(**{str(k): str(v) for k, v in (options or {}).items()})
    if partition_by:
        _ensure_spark_columns(df, partition_by, context="partition_by")
        writer = writer.partitionBy(*partition_by)
    writer.save(str(path))


def read_spark_sql(spark, view_name: str):
    if not _VIEW_NAME.fullmatch(view_name):
        raise ValueError("invalid view name")
    return spark.table(view_name)


def to_pandas_small(df, limit: int = 10_000) -> pd.DataFrame:
    """Collect a bounded result for reporting/comparison."""
    if limit < 1:
        raise ValueError("limit must be positive")
    rows = df.limit(int(limit)).toPandas()
    return rows
