"""Pydantic request models for the dataset API."""
from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class IngestRequest(StrictModel):
    format: str | None = None
    encoding: str = "utf-8"
    delimiter: str | None = None
    sheet_name: str | int = 0
    columns: list[str] | None = None
    dtype: dict[str, str] | None = None
    json_orient: Literal["records", "columns", "index"] | None = None


class CleaningRequest(StrictModel):
    cleaning: dict[str, Any] = Field(default_factory=dict)
    features: dict[str, Any] | None = None


class QualityRequest(StrictModel):
    date_column: str | None = None
    reference_date: str | None = None


class StatisticsRequest(StrictModel):
    columns: list[str] | None = None
    group_column: str | None = None
    value_column: str | None = None
    correlation_method: Literal["pearson", "spearman"] = "pearson"
    sample_size: int = Field(default=10_000, ge=1, le=1_000_000)


class EDARequest(StrictModel):
    config: dict[str, Any] | None = None
    target: str | None = None
    date_column: str | None = None


class ReportRequest(StrictModel):
    eda_config: dict[str, Any] | None = None
    target: str | None = None
    date_column: str | None = None
    include_interactive: bool = True
    include_optional_profilers: bool = True
    # Third-party profilers can be slow on large datasets; sampling is explicit
    # and recorded inside their reports.
    profiler_sample_rows: int | None = Field(default=20_000, ge=1, le=1_000_000)
