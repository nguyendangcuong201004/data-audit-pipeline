"""Application services shared by the CLI, FastAPI and Streamlit.

Each operation creates a run record, executes real processing modules, stores
artifacts inside the run directory, and records failures instead of swallowing
them. The API/dashboard layers should call these functions rather than
reimplementing analytics.
"""
from __future__ import annotations

import time
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping, Sequence

import pandas as pd

from . import cleaning, eda, features, profiling, quality, schema as schema_module, statistics
from .datasets import DatasetWorkspace, RunRecord
from .report import build_full_eda_report
from .serialization import dataframe_preview


class ServiceError(ValueError):
    """Invalid service request."""


def _safe_date(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError as exc:
        raise ServiceError(f"invalid ISO date/datetime: {value!r}") from exc


def _generic_quality(
    df: pd.DataFrame,
    *,
    date_column: str | None,
    reference_date: datetime | None,
) -> dict[str, Any]:
    completeness = quality.completeness(df)
    uniqueness = quality.uniqueness(df)
    timeliness = (
        quality.timeliness(df, date_column, reference_date)
        if date_column
        else {"overall_pct": None, "note": "no date column selected or detected"}
    )
    scores = [completeness["overall_pct"], round(100 - uniqueness["duplicate_row_pct"], 2)]
    if timeliness.get("overall_pct") is not None:
        scores.append(float(timeliness["overall_pct"]))
    return {
        "completeness": completeness,
        "validity": {
            "overall_pct": None,
            "note": "No dataset-specific validity rules were declared; use cleaning validations.",
        },
        "uniqueness": uniqueness,
        "consistency": {
            "overall_pct": None,
            "note": "No cross-field consistency rules were declared for this dataset.",
        },
        "timeliness": timeliness,
        "quality_score": round(sum(scores) / len(scores), 2) if scores else 0.0,
        "score_note": (
            "This generic score averages completeness, uniqueness and (when available) "
            "timeliness. It omits validity and consistency because no rules were declared."
        ),
    }


def _finish_failure(workspace: DatasetWorkspace, run: RunRecord, exc: Exception, started: float) -> None:
    workspace.finish_run(
        run.run_id,
        status="failed",
        error=f"{type(exc).__name__}: {exc}",
        duration_ms=(time.perf_counter() - started) * 1000,
    )


def _execute(
    workspace: DatasetWorkspace,
    dataset_id: str,
    kind: str,
    config: Mapping[str, Any] | None,
    operation,
) -> dict[str, Any]:
    run = workspace.create_run(dataset_id, kind, config=config)
    started = time.perf_counter()
    try:
        result, artifacts = operation(run)
    except Exception as exc:  # noqa: BLE001 - recorded and re-raised to the caller
        _finish_failure(workspace, run, exc, started)
        raise
    record = workspace.finish_run(
        run.run_id,
        status="succeeded",
        result=result,
        artifacts=artifacts,
        duration_ms=(time.perf_counter() - started) * 1000,
    )
    return record.to_dict()


def ingest_dataset(
    workspace: DatasetWorkspace,
    dataset_id: str,
    *,
    format: str | None = None,
    encoding: str = "utf-8",
    delimiter: str | None = None,
    sheet_name: str | int | None = 0,
    columns: Sequence[str] | None = None,
    dtype: dict[str, str] | None = None,
    json_orient: str | None = None,
) -> dict[str, Any]:
    config = {
        "format": format,
        "encoding": encoding,
        "delimiter": delimiter,
        "sheet_name": sheet_name,
        "columns": list(columns) if columns else None,
        "dtype": dtype,
        "json_orient": json_orient,
    }

    def operation(run: RunRecord):
        dataframe, metadata = workspace.ingest(
            dataset_id,
            format=format,
            encoding=encoding,
            delimiter=delimiter,
            sheet_name=sheet_name,
            columns=columns,
            dtype=dtype,
            json_orient=json_orient,
        )
        result = {
            "dataset_id": dataset_id,
            "rows": int(len(dataframe)),
            "columns": int(len(dataframe.columns)),
            "ingestion": metadata,
            "preview": dataframe_preview(dataframe, 20),
        }
        return result, {}

    return _execute(workspace, dataset_id, "ingest", config, operation)


def clean_dataset(
    workspace: DatasetWorkspace,
    dataset_id: str,
    *,
    cleaning_config: Mapping[str, Any] | None = None,
    feature_config: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    config = {
        "cleaning": cleaning_config or {},
        "features": feature_config or {},
    }

    def operation(run: RunRecord):
        dataframe, stage = workspace.load_frame(dataset_id)
        cleaned = cleaning.clean_dataframe(dataframe, cleaning_config)
        transformed = cleaned.data
        feature_report = None
        if feature_config:
            transformed, feature_report = features.apply_feature_config(transformed, feature_config)
        workspace.save_cleaned(dataset_id, transformed, cleaned.report.to_dict())
        result = {
            "dataset_id": dataset_id,
            "input_stage": stage,
            "rows_before": cleaned.report.input_rows,
            "rows_after": int(len(transformed)),
            "cleaning": cleaned.report.to_dict(),
            "features": feature_report,
            "preview": dataframe_preview(transformed, 20),
        }
        return result, {}

    return _execute(workspace, dataset_id, "clean", config, operation)


def quality_dataset(
    workspace: DatasetWorkspace,
    dataset_id: str,
    *,
    date_column: str | None = None,
    reference_date: str | None = None,
) -> dict[str, Any]:
    config = {"date_column": date_column, "reference_date": reference_date}

    def operation(run: RunRecord):
        dataframe, stage = workspace.load_frame(dataset_id)
        if date_column:
            if date_column not in dataframe.columns:
                raise ServiceError(f"date column {date_column!r} not found")
        else:
            inferred = schema_module.infer_schema(dataframe)
            for column in inferred.columns:
                if column.semantic_type == "datetime":
                    date_column_used = column.name
                    break
            else:
                date_column_used = None
        if date_column:
            date_column_used = date_column
        result = _generic_quality(
            dataframe,
            date_column=date_column_used,
            reference_date=_safe_date(reference_date),
        )
        result.update(
            {
                "dataset_id": dataset_id,
                "stage": stage,
                "rows": int(len(dataframe)),
                "columns": int(len(dataframe.columns)),
            }
        )
        return result, {}

    return _execute(workspace, dataset_id, "quality", config, operation)


def profile_dataset(workspace: DatasetWorkspace, dataset_id: str) -> dict[str, Any]:
    def operation(run: RunRecord):
        dataframe, stage = workspace.load_frame(dataset_id)
        profile = profiling.profile_dataset(dataframe)
        result = {
            "dataset_id": dataset_id,
            "stage": stage,
            "profile": profile,
            "schema": schema_module.infer_schema(dataframe).to_dict(),
        }
        return result, {}

    return _execute(workspace, dataset_id, "profile", None, operation)


def statistics_dataset(
    workspace: DatasetWorkspace,
    dataset_id: str,
    *,
    columns: Sequence[str] | None = None,
    group_column: str | None = None,
    value_column: str | None = None,
    correlation_method: str = "pearson",
    sample_size: int = 10_000,
) -> dict[str, Any]:
    if correlation_method not in {"pearson", "spearman"}:
        raise ServiceError("correlation_method must be 'pearson' or 'spearman'")
    if sample_size < 1:
        raise ServiceError("sample_size must be positive")
    config = {
        "columns": list(columns) if columns else None,
        "group_column": group_column,
        "value_column": value_column,
        "correlation_method": correlation_method,
        "sample_size": sample_size,
    }

    def operation(run: RunRecord):
        dataframe, stage = workspace.load_frame(dataset_id)
        inferred = schema_module.infer_schema(dataframe)
        numeric = [
            column
            for column in inferred.names("numeric")
            if column != schema_module.AUDIT_COLUMN
        ]
        selected = list(columns) if columns else numeric[:30]
        missing = [column for column in selected if column not in dataframe.columns]
        if missing:
            raise ServiceError(f"unknown columns: {missing}")
        non_numeric = [column for column in selected if column not in numeric]
        if non_numeric:
            raise ServiceError(f"statistics require numeric columns; not numeric: {non_numeric}")
        analysis = dataframe
        sampling = {"sampled": False, "rows": int(len(dataframe))}
        if len(dataframe) > sample_size:
            analysis = dataframe.sample(sample_size, random_state=42)
            sampling = {"sampled": True, "rows": int(len(analysis)), "source_rows": int(len(dataframe)), "random_seed": 42}
        descriptive = {column: statistics.descriptive_stats(analysis[column]) for column in selected}
        distributions = {
            column: statistics.distribution_summary(analysis[column])
            for column in selected[:10]
        }
        matrix = statistics.correlation_matrix(
            analysis,
            selected,
            method=correlation_method,
        )
        group_comparison = None
        if group_column or value_column:
            if not group_column or not value_column:
                raise ServiceError("group_column and value_column must be provided together")
            group_comparison = statistics.compare_groups(
                analysis, value_column, group_column, method="anova"
            )
        result = {
            "dataset_id": dataset_id,
            "stage": stage,
            "sampling": sampling,
            "columns": selected,
            "descriptive": descriptive,
            "distributions": distributions,
            "correlation": matrix,
            "group_comparison": group_comparison,
            "limitations": [
                "Statistical results describe associations in this dataset; they do not establish causation.",
                "Small groups and non-random samples limit generalisation.",
            ],
        }
        return result, {}

    return _execute(workspace, dataset_id, "statistics", config, operation)


def eda_dataset(
    workspace: DatasetWorkspace,
    dataset_id: str,
    *,
    eda_config: Mapping[str, Any] | None = None,
    target: str | None = None,
    date_column: str | None = None,
) -> dict[str, Any]:
    config = {"eda": eda_config or {}, "target": target, "date_column": date_column}

    def operation(run: RunRecord):
        dataframe, stage = workspace.load_frame(dataset_id)
        result = eda.analyze_dataset(
            dataframe,
            eda_config,
            target=target,
            date_column=date_column,
        )
        result["dataset_id"] = dataset_id
        result["stage"] = stage
        return result, {}

    return _execute(workspace, dataset_id, "eda", config, operation)


def report_dataset(
    workspace: DatasetWorkspace,
    dataset_id: str,
    *,
    eda_config: Mapping[str, Any] | None = None,
    target: str | None = None,
    date_column: str | None = None,
    include_interactive: bool = True,
    include_optional_profilers: bool = True,
    profiler_sample_rows: int | None = None,
) -> dict[str, Any]:
    config = {
        "eda": eda_config or {},
        "target": target,
        "date_column": date_column,
        "include_interactive": include_interactive,
        "include_optional_profilers": include_optional_profilers,
        "profiler_sample_rows": profiler_sample_rows,
    }

    def operation(run: RunRecord):
        dataframe, stage = workspace.load_frame(dataset_id)
        output_dir = workspace.run_dir(run.run_id) / "artifacts"
        bundle = build_full_eda_report(
            dataframe,
            output_dir,
            dataset_name=workspace.get_dataset(dataset_id).original_filename,
            eda_config=eda_config,
            target=target,
            date_column=date_column,
            include_interactive=include_interactive,
            include_optional_profilers=include_optional_profilers,
            profiler_sample_rows=profiler_sample_rows,
        )
        artifacts = {}
        for name, path in bundle["artifacts"].items():
            artifacts[name] = str(Path(path).relative_to(workspace.run_dir(run.run_id)))
        result = {
            "dataset_id": dataset_id,
            "stage": stage,
            "overview": bundle["eda"]["overview"],
            "insights": bundle["eda"]["insights"],
            "chart_count": len(bundle["charts"]["static"]),
            "interactive_chart_count": len(bundle["charts"]["interactive"]),
            "chart_failures": bundle["charts"]["failures"],
            "optional_profilers": bundle.get("optional_profilers"),
            "artifacts": artifacts,
        }
        return result, artifacts

    return _execute(workspace, dataset_id, "report", config, operation)


def preview_dataset(
    workspace: DatasetWorkspace,
    dataset_id: str,
    *,
    stage: str = "auto",
    rows: int = 20,
) -> dict[str, Any]:
    if rows < 0 or rows > 500:
        raise ServiceError("rows must be between 0 and 500")
    dataframe, used_stage = workspace.load_frame(dataset_id, stage=stage)
    return {
        "dataset_id": dataset_id,
        "stage": used_stage,
        "rows": int(len(dataframe)),
        "columns": int(len(dataframe.columns)),
        "schema": schema_module.infer_schema(dataframe).to_dict(),
        "preview": dataframe_preview(dataframe, rows),
    }
