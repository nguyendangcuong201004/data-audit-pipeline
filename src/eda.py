"""Automated exploratory data analysis (Auto-EDA).

The engine is dataset-agnostic and explainable: column types come from
:mod:`src.schema`, descriptive statistics from :mod:`src.statistics`, outlier
rules from :mod:`src.anomaly`, and quality from :mod:`src.quality`. Expensive
bivariate analysis is performed on a seeded sample when the dataset is large,
and that sampling decision is recorded in the result.

The output is strict-JSON-safe and contains chart specifications consumed by
:mod:`src.visualization`; it does not embed arbitrary HTML.
"""
from __future__ import annotations

import dataclasses
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Mapping, Sequence

import numpy as np
import pandas as pd

from . import anomaly, profiling, quality, statistics
from .insights import InsightConfig, generate_insights
from .schema import AUDIT_COLUMN, DatasetSchema, infer_schema
from .serialization import to_jsonable

_CHART_LIMIT = 40


@dataclass(frozen=True)
class EDAConfig:
    sample_size: int = 10_000
    random_seed: int = 42
    max_columns: int = 100
    histogram_bins: int = 10
    max_correlation_pairs: int = 30
    max_group_comparisons: int = 20
    max_crosstabs: int = 20
    max_group_categories: int = 20
    max_charts: int = _CHART_LIMIT
    outlier_iqr_k: float = 1.5
    outlier_z_threshold: float = 2.5
    outlier_columns: int = 20
    correlation_method: str = "pearson"
    date_column: str | None = None
    target: str | None = None
    reference_date: datetime | None = None
    insight_config: InsightConfig = field(default_factory=InsightConfig)

    @classmethod
    def from_dict(cls, spec: Mapping[str, Any] | None) -> "EDAConfig":
        if spec is None:
            return cls()
        if not isinstance(spec, Mapping):
            raise ValueError("EDA configuration must be an object")
        allowed = {
            "sample_size",
            "random_seed",
            "max_columns",
            "histogram_bins",
            "max_correlation_pairs",
            "max_group_comparisons",
            "max_crosstabs",
            "max_group_categories",
            "max_charts",
            "outlier_iqr_k",
            "outlier_z_threshold",
            "outlier_columns",
            "correlation_method",
            "date_column",
            "target",
            "reference_date",
            "insight_config",
        }
        unknown = set(spec) - allowed
        if unknown:
            raise ValueError(f"unknown EDA configuration keys: {sorted(unknown)}")
        sample_size = int(spec.get("sample_size", 10_000))
        if sample_size < 1:
            raise ValueError("sample_size must be positive")
        method = str(spec.get("correlation_method", "pearson"))
        if method not in {"pearson", "spearman"}:
            raise ValueError("correlation_method must be 'pearson' or 'spearman'")
        histogram_bins = int(spec.get("histogram_bins", 10))
        if histogram_bins < 2:
            raise ValueError("histogram_bins must be at least 2")
        reference = spec.get("reference_date")
        if isinstance(reference, str):
            reference = datetime.fromisoformat(reference)
        if reference is not None and not isinstance(reference, datetime):
            raise ValueError("reference_date must be an ISO datetime string or null")
        insight_spec = spec.get("insight_config")
        if insight_spec is not None and not isinstance(insight_spec, Mapping):
            raise ValueError("insight_config must be an object")
        try:
            insight_config = InsightConfig(**(insight_spec or {})) if insight_spec else InsightConfig()
        except TypeError as exc:
            raise ValueError(f"invalid insight_config: {exc}") from exc
        return cls(
            sample_size=sample_size,
            random_seed=int(spec.get("random_seed", 42)),
            max_columns=int(spec.get("max_columns", 100)),
            histogram_bins=histogram_bins,
            max_correlation_pairs=int(spec.get("max_correlation_pairs", 30)),
            max_group_comparisons=int(spec.get("max_group_comparisons", 20)),
            max_crosstabs=int(spec.get("max_crosstabs", 20)),
            max_group_categories=int(spec.get("max_group_categories", 20)),
            max_charts=int(spec.get("max_charts", _CHART_LIMIT)),
            outlier_iqr_k=float(spec.get("outlier_iqr_k", 1.5)),
            outlier_z_threshold=float(spec.get("outlier_z_threshold", 2.5)),
            outlier_columns=int(spec.get("outlier_columns", 20)),
            correlation_method=method,
            date_column=spec.get("date_column"),
            target=spec.get("target"),
            reference_date=reference,
            insight_config=insight_config,
        )

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(
            {
                "sample_size": self.sample_size,
                "random_seed": self.random_seed,
                "max_columns": self.max_columns,
                "histogram_bins": self.histogram_bins,
                "max_correlation_pairs": self.max_correlation_pairs,
                "max_group_comparisons": self.max_group_comparisons,
                "max_crosstabs": self.max_crosstabs,
                "max_group_categories": self.max_group_categories,
                "max_charts": self.max_charts,
                "outlier_iqr_k": self.outlier_iqr_k,
                "outlier_z_threshold": self.outlier_z_threshold,
                "outlier_columns": self.outlier_columns,
                "correlation_method": self.correlation_method,
                "date_column": self.date_column,
                "target": self.target,
                "reference_date": self.reference_date,
                "insight_config": self.insight_config.to_dict(),
            }
        )


def _sample(df: pd.DataFrame, config: EDAConfig) -> tuple[pd.DataFrame, dict[str, Any]]:
    if len(df) <= config.sample_size:
        return df, {
            "source_rows": int(len(df)),
            "analysis_rows": int(len(df)),
            "sampled": False,
            "sample_size": config.sample_size,
            "random_seed": config.random_seed,
            "note": "All rows were analysed.",
        }
    sampled = df.sample(config.sample_size, random_state=config.random_seed)
    return sampled, {
        "source_rows": int(len(df)),
        "analysis_rows": int(len(sampled)),
        "sampled": True,
        "sample_size": config.sample_size,
        "random_seed": config.random_seed,
        "note": (
            "Bivariate/outlier analysis uses a seeded sample. Counts and quality "
            "metrics use the full dataset unless stated otherwise."
        ),
    }


def _detect_date_column(df: pd.DataFrame, schema: DatasetSchema, requested: str | None) -> str | None:
    if requested:
        if requested not in df.columns:
            raise ValueError(f"date_column '{requested}' not found")
        return requested
    for column in schema.columns:
        if column.semantic_type == "datetime":
            return column.name
    return None


def _time_trend(
    df: pd.DataFrame,
    date_column: str,
    value_column: str,
) -> dict[str, Any] | None:
    dates = pd.to_datetime(df[date_column], errors="coerce")
    if isinstance(dates.dtype, pd.DatetimeTZDtype):
        dates = dates.dt.tz_convert("UTC").dt.tz_localize(None)
    values = pd.to_numeric(df[value_column], errors="coerce")
    working = pd.DataFrame({"date": dates, "value": values}).replace([np.inf, -np.inf], np.nan).dropna()
    if len(working) < 3:
        return None
    span_days = max((working["date"].max() - working["date"].min()).days, 1)
    frequency = "D" if span_days <= 60 else "W" if span_days <= 365 else "MS"
    grouped = (
        working.set_index("date")
        .resample(frequency)["value"]
        .agg(["mean", "count"])
        .dropna(subset=["mean"])
    )
    if len(grouped) < 3:
        return None
    positions = pd.Series(np.arange(len(grouped), dtype="float64"))
    correlation = statistics.correlation(positions, pd.Series(grouped["mean"].to_numpy()))
    slope = float(np.polyfit(np.arange(len(grouped)), grouped["mean"].to_numpy(), 1)[0])
    points = [
        {
            "period": index.strftime("%Y-%m-%d") if hasattr(index, "strftime") else str(index),
            "mean": round(float(row["mean"]), 4),
            "count": int(row["count"]),
        }
        for index, row in grouped.iterrows()
    ]
    return {
        "date_column": date_column,
        "value_column": value_column,
        "frequency": frequency,
        "points": points,
        "slope_per_period": round(slope, 6),
        "direction": "increasing" if slope > 0 else "decreasing" if slope < 0 else "flat",
        "correlation": correlation,
        "limitations": [
            "Trends depend on the chosen time frequency and observation window.",
            "A trend in aggregated means can be driven by composition changes over time.",
        ],
    }


def _univariate(
    df: pd.DataFrame,
    schema: DatasetSchema,
    columns: Sequence[str],
    config: EDAConfig,
) -> dict[str, Any]:
    results: dict[str, Any] = {}
    for column in columns:
        profile = profiling.profile_column(df[column])
        present = int(df[column].notna().sum())
        entry: dict[str, Any] = {
            **profile,
            "present_count": present,
            "missing_pct": round(100 * (len(df) - present) / len(df), 2) if len(df) else 0.0,
        }
        semantic = profile.get("semantic_type")
        if semantic == "numeric":
            entry["distribution"] = statistics.distribution_summary(
                df[column], bins=config.histogram_bins
            )
            outliers = anomaly.detect_anomalies(
                df,
                column,
                methods=["iqr", "zscore"],
                iqr_k=config.outlier_iqr_k,
                zscore_threshold=config.outlier_z_threshold,
            )
            entry["outliers"] = {
                "rows_flagged": outliers["rows_flagged"],
                "flagged_pct": outliers["flagged_pct"],
                "methods_used": outliers["methods_used"],
                "records_sample": outliers["records"][:5],
                "iqr_k": config.outlier_iqr_k,
                "zscore_threshold": config.outlier_z_threshold,
            }
        elif semantic == "datetime":
            entry["trend_ready"] = True
        elif semantic in {"categorical", "text"}:
            values = df[column].dropna().astype(str)
            entry["average_length"] = round(float(values.str.len().mean()), 2) if len(values) else 0.0
            entry["rare_categories"] = int((values.value_counts() == 1).sum())
        results[column] = entry
    return results


def _bivariate(
    df: pd.DataFrame,
    schema: DatasetSchema,
    columns: Sequence[str],
    config: EDAConfig,
    date_column: str | None,
) -> dict[str, Any]:
    numeric = [column for column in columns if schema.column(column).semantic_type == "numeric"]
    categorical = [
        column for column in columns if schema.column(column).semantic_type in {"categorical", "text"}
    ]
    datetime_columns = [
        column for column in columns if schema.column(column).semantic_type == "datetime"
    ]

    correlations = statistics.pairwise_correlations(
        df,
        numeric,
        method=config.correlation_method,
        max_pairs=config.max_correlation_pairs,
    )
    group_comparisons: list[dict[str, Any]] = []
    seen_groups = 0
    for value_column in numeric:
        for group_column in categorical:
            if seen_groups >= config.max_group_comparisons:
                break
            cardinality = int(df[group_column].nunique(dropna=True))
            if not 2 <= cardinality <= config.max_group_categories:
                continue
            result = statistics.compare_groups(df, value_column, group_column, method="anova")
            if result.get("test", {}).get("defined"):
                result["cardinality"] = cardinality
                group_comparisons.append(result)
                seen_groups += 1
        if seen_groups >= config.max_group_comparisons:
            break

    crosstabs: list[dict[str, Any]] = []
    seen_crosstabs = 0
    for index, left in enumerate(categorical):
        for right in categorical[index + 1 :]:
            if seen_crosstabs >= config.max_crosstabs:
                break
            left_cardinality = int(df[left].nunique(dropna=True))
            right_cardinality = int(df[right].nunique(dropna=True))
            if not (2 <= left_cardinality <= config.max_group_categories and 2 <= right_cardinality <= config.max_group_categories):
                continue
            result = statistics.chi_square_association(df, left, right)
            if "error" not in result:
                result["cardinalities"] = [left_cardinality, right_cardinality]
                crosstabs.append(result)
                seen_crosstabs += 1
        if seen_crosstabs >= config.max_crosstabs:
            break

    time_trends: list[dict[str, Any]] = []
    for column in datetime_columns:
        for value_column in numeric[:5]:
            trend = _time_trend(df, column, value_column)
            if trend is not None:
                time_trends.append(trend)
            if len(time_trends) >= config.max_group_comparisons:
                break
    if date_column and date_column not in datetime_columns:
        # Explicitly requested date-like text column.
        for value_column in numeric[:5]:
            trend = _time_trend(df, date_column, value_column)
            if trend is not None:
                time_trends.append(trend)

    defined = [pair for pair in correlations if pair.get("r") is not None]
    strongest = defined[:10]
    return {
        "numeric_numeric": correlations,
        "strongest_correlations": strongest,
        "numeric_categorical": group_comparisons,
        "categorical_categorical": crosstabs,
        "time_trends": time_trends,
        "limits": {
            "max_correlation_pairs": config.max_correlation_pairs,
            "max_group_comparisons": config.max_group_comparisons,
            "max_crosstabs": config.max_crosstabs,
            "note": "Pair lists are capped; this does not claim every pair was tested.",
        },
    }


def _charts(
    df: pd.DataFrame,
    schema: DatasetSchema,
    columns: Sequence[str],
    bivariate: Mapping[str, Any],
    config: EDAConfig,
    date_column: str | None,
) -> list[dict[str, Any]]:
    charts: list[dict[str, Any]] = []
    numeric = [column for column in columns if schema.column(column).semantic_type == "numeric"]
    categorical = [
        column for column in columns if schema.column(column).semantic_type in {"categorical", "text"}
    ]
    datetime_columns = [
        column for column in columns if schema.column(column).semantic_type == "datetime"
    ]

    def add(kind: str, chart_columns: list[str], title: str, reason: str) -> None:
        if len(charts) >= config.max_charts:
            return
        charts.append(
            {
                "id": f"chart_{len(charts) + 1:03d}",
                "kind": kind,
                "columns": chart_columns,
                "title": title,
                "reason": reason,
            }
        )

    for column in numeric[:8]:
        add("histogram", [column], f"Distribution of {column}", "numeric univariate distribution")
        add("boxplot", [column], f"Boxplot of {column}", "outlier inspection")
    for column in categorical[:8]:
        add("bar", [column], f"Top categories in {column}", "categorical frequency")
    for column in (datetime_columns or ([date_column] if date_column else []))[:2]:
        metric = numeric[0] if numeric else None
        add(
            "line",
            [column, *([metric] if metric else [])],
            f"Trend over {column}",
            "temporal pattern",
        )
    if len(numeric) >= 2:
        add("heatmap", numeric, "Correlation heatmap", "multivariate association")
    missing_columns = [column for column in columns if df[column].isna().any()]
    if missing_columns:
        add("missingness", missing_columns[:20], "Missing values by column", "data completeness")
    for pair in bivariate.get("strongest_correlations", [])[:3]:
        pair_columns = pair.get("columns", [])
        if len(pair_columns) == 2 and pair.get("r") is not None:
            add(
                "scatter",
                pair_columns,
                f"{pair_columns[0]} vs {pair_columns[1]}",
                f"correlation r={pair['r']}",
            )
    return charts[: config.max_charts]


def analyze_dataset(
    df: pd.DataFrame,
    config: EDAConfig | Mapping[str, Any] | None = None,
    *,
    target: str | None = None,
    date_column: str | None = None,
) -> dict[str, Any]:
    """Run a complete Auto-EDA analysis and return a JSON-safe result."""
    if not isinstance(df, pd.DataFrame):
        raise TypeError("df must be a pandas DataFrame")
    parsed = config if isinstance(config, EDAConfig) else EDAConfig.from_dict(config)
    if target is not None:
        if target not in df.columns:
            raise ValueError(f"target '{target}' not found")
        parsed = dataclasses.replace(parsed, target=target)
    if date_column is not None:
        if date_column not in df.columns:
            raise ValueError(f"date_column '{date_column}' not found")
        parsed = dataclasses.replace(parsed, date_column=date_column)

    schema = infer_schema(df)
    metadata_columns = [column.name for column in schema.columns if column.name == AUDIT_COLUMN]
    analysis_candidates = [column.name for column in schema.columns if column.name != AUDIT_COLUMN]
    columns = analysis_candidates[: parsed.max_columns]
    excluded = analysis_candidates[parsed.max_columns :]
    analysis_df, sampling = _sample(df, parsed)
    analysis_columns = [column for column in columns if column in analysis_df.columns]
    effective_date = _detect_date_column(analysis_df, schema, parsed.date_column)

    completeness = quality.completeness(df)
    uniqueness = quality.uniqueness(df)
    timeliness = (
        quality.timeliness(df, effective_date, parsed.reference_date)
        if effective_date
        else {"overall_pct": None, "note": "no datetime column detected"}
    )
    missing_columns = {
        column: {
            "missing_count": int(df[column].isna().sum()),
            "missing_pct": round(100 * float(df[column].isna().mean()), 2) if len(df) else 0.0,
        }
        for column in columns
    }
    missing_values = {
        "columns": missing_columns,
        "high_missing_columns": [
            column for column, payload in missing_columns.items() if float(payload["missing_pct"]) >= 20
        ],
        "total_missing_cells": int(df[columns].isna().sum().sum()) if columns else 0,
        "total_cells": int(len(df) * len(columns)),
        "missing_pct": round(
            100 * float(df[columns].isna().sum().sum()) / (len(df) * len(columns)), 2
        ) if len(df) and columns else 0.0,
    }

    univariate = _univariate(analysis_df, schema, analysis_columns, parsed)
    bivariate = _bivariate(analysis_df, schema, analysis_columns, parsed, effective_date)
    outliers_columns = [
        column
        for column in analysis_columns
        if schema.column(column).semantic_type == "numeric"
    ][: parsed.outlier_columns]
    outliers = {
        column: {
            "rows_flagged": univariate[column]["outliers"]["rows_flagged"],
            "flagged_pct": univariate[column]["outliers"]["flagged_pct"],
            "methods_used": univariate[column]["outliers"]["methods_used"],
        }
        for column in outliers_columns
        if "outliers" in univariate.get(column, {})
    }

    result: dict[str, Any] = {
        "overview": {
            "row_count": int(len(df)),
            "column_count": int(len(df.columns)),
            "duplicate_rows": int(df.duplicated().sum()),
            "duplicate_pct": round(100 * float(df.duplicated().mean()), 2) if len(df) else 0.0,
            "missing_cells": missing_values["total_missing_cells"],
            "semantic_type_counts": schema.type_counts(),
        },
        "config": parsed.to_dict(),
        "sampling": sampling,
        "schema": schema.to_dict(),
        "quality": {
            "completeness": completeness,
            "uniqueness": uniqueness,
            "timeliness": timeliness,
            "note": (
                "Validity and consistency require dataset-specific declared rules; "
                "use cleaning validations or quality.run_quality_checks with explicit rules."
            ),
        },
        "missing_values": missing_values,
        "univariate": univariate,
        "bivariate": bivariate,
        "multivariate": {
            "correlation": statistics.correlation_matrix(
                analysis_df,
                [column for column in analysis_columns if schema.column(column).semantic_type == "numeric"],
                method=parsed.correlation_method,
            ),
            "group_comparisons": bivariate["numeric_categorical"][:10],
            "note": "Multivariate analysis is exploratory; it does not adjust for confounding.",
        },
        "outliers": outliers,
        "charts": [],
        "insights": [],
        "metadata_columns": metadata_columns,
        "excluded_columns": excluded,
        "limitations": [
            "EDA describes this dataset; it does not establish causal relationships.",
            "Statistical tests assume independent observations and may be underpowered for small groups.",
            "When sampling is enabled, fine-grained patterns in unsampled rows may be missed.",
        ],
    }
    result["charts"] = _charts(analysis_df, schema, analysis_columns, bivariate, parsed, effective_date)
    result["insights"] = generate_insights(result, parsed.insight_config)
    return to_jsonable(result)
