"""FastAPI application.

The ten original endpoints are preserved. New dataset-scoped endpoints expose
ingestion, cleaning, quality, profiling, statistics, Auto-EDA, reports and run
status. Uploads are size-limited and stored under server-generated UUID paths;
no endpoint accepts arbitrary SQL or filesystem paths.
"""
from __future__ import annotations

import logging
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pandas as pd
from fastapi import FastAPI, File, HTTPException, UploadFile
from fastapi.responses import FileResponse

from api.schemas import (
    CleaningRequest,
    EDARequest,
    IngestRequest,
    QualityRequest,
    ReportRequest,
    StatisticsRequest,
)
from src import anomaly, business, experiment, funnel, profiling, quality, services
from src import db as db_module
from src.config import (
    EXPERIMENT_CSV,
    FUNNEL_EVENTS_CSV,
    JOB_POSTINGS_CSV,
    MAX_UPLOAD_BYTES,
    TRANSACTIONS_CSV,
    USERS_CSV,
)
from src.datasets import (
    DatasetNotFound,
    DatasetWorkspace,
    RunNotFound,
    UnsafePathError,
    UnsupportedUploadError,
    WorkspaceError,
)
from src.ingestion import IngestionError, UnsupportedFormatError
from src.serialization import to_jsonable

log = logging.getLogger("api")

_REPORT_MEDIA = {
    "html": "text/html",
    "json": "application/json",
    "markdown": "text/markdown",
}


def _http_error(exc: Exception) -> HTTPException:
    if isinstance(exc, (DatasetNotFound, RunNotFound)):
        return HTTPException(404, str(exc))
    if isinstance(exc, UnsupportedUploadError):
        return HTTPException(415, str(exc))
    if isinstance(exc, UnsafePathError):
        return HTTPException(400, str(exc))
    if isinstance(exc, (UnsupportedFormatError, IngestionError, services.ServiceError, ValueError, KeyError)):
        return HTTPException(400, str(exc))
    if isinstance(exc, db_module.DatabaseError):
        return HTTPException(503, f"database unavailable: {exc}")
    if isinstance(exc, WorkspaceError):
        return HTTPException(400, str(exc))
    return HTTPException(500, f"{type(exc).__name__}: {exc}")


def create_app(
    workspace: DatasetWorkspace | None = None,
    database_url: str | None = None,
) -> FastAPI:
    """Application factory used by tests and deployments."""
    active_workspace = workspace or DatasetWorkspace()
    active_database_url = database_url

    app = FastAPI(
        title="Data Audit & Analytics Pipeline API",
        description=(
            "Data quality, profiling, statistics, Auto-EDA, cleaning, charts and SQL analytics "
            "over the sample dataset and arbitrary uploaded datasets."
        ),
        version="3.0.0",
    )
    app.state.workspace = active_workspace

    def engine():
        return db_module.get_engine(active_database_url)

    @app.on_event("startup")
    def _startup() -> None:
        try:
            db_module.init_db(engine())
        except Exception as exc:  # noqa: BLE001 - DB is optional for non-DB endpoints
            log.warning("database initialization skipped: %s", exc)

    # ------------------------------------------------------------------
    # Legacy endpoints (unchanged paths; additive persistence metadata)
    # ------------------------------------------------------------------
    @app.post("/run-audit")
    def run_audit():
        df = pd.read_csv(JOB_POSTINGS_CSV)
        report = quality.run_quality_checks(df)
        payload = report.to_dict()
        try:
            db_module.save_quality_run(engine(), "job_postings", payload)
            payload["persistence"] = {"status": "succeeded"}
        except Exception as exc:  # noqa: BLE001
            payload["persistence"] = {"status": "failed", "error": str(exc)}
        return to_jsonable(payload)

    @app.get("/results")
    def get_results(limit: int = 20):
        try:
            return {"results": to_jsonable(db_module.fetch_recent(engine(), "quality_runs", limit))}
        except Exception as exc:
            raise HTTPException(503, f"database unavailable: {exc}")

    @app.get("/profile")
    def get_profile():
        df = pd.read_csv(JOB_POSTINGS_CSV)
        profile = profiling.profile_dataset(df)
        try:
            db_module.save_profiling_run(engine(), "job_postings", profile)
            profile["persistence"] = {"status": "succeeded"}
        except Exception as exc:  # noqa: BLE001
            profile["persistence"] = {"status": "failed", "error": str(exc)}
        return to_jsonable(profile)

    @app.get("/anomalies/{column}")
    def get_anomalies(column: str):
        df = pd.read_csv(JOB_POSTINGS_CSV)
        if column not in df.columns:
            raise HTTPException(404, f"column '{column}' not found")
        result = anomaly.detect_anomalies(df, column)
        try:
            db_module.save_anomaly_run(engine(), "job_postings", column, result)
        except Exception as exc:  # noqa: BLE001
            log.warning("anomaly persistence skipped: %s", exc)
        return to_jsonable(result)

    @app.get("/funnel")
    def get_funnel():
        events = pd.read_csv(FUNNEL_EVENTS_CSV)
        return to_jsonable(funnel.funnel_counts(events).to_dict(orient="records"))

    @app.get("/funnel/by/{dimension}")
    def get_funnel_by_dimension(dimension: str):
        events = pd.read_csv(FUNNEL_EVENTS_CSV)
        users = pd.read_csv(USERS_CSV)
        if dimension not in users.columns:
            raise HTTPException(404, f"dimension '{dimension}' not found on users table")
        return to_jsonable(funnel.funnel_by_dimension(events, users, dimension).to_dict(orient="index"))

    @app.get("/experiment/{outcome_stage}")
    def get_experiment(outcome_stage: str):
        exp = pd.read_csv(EXPERIMENT_CSV)
        result = experiment.experiment_summary(exp, outcome_stage)
        if "error" in result:
            raise HTTPException(400, result["error"])
        return to_jsonable(result)

    @app.get("/business/segment-value")
    def get_segment_value():
        transactions = pd.read_csv(TRANSACTIONS_CSV)
        return to_jsonable(business.segment_value(transactions).to_dict(orient="index"))

    @app.get("/business/incentive-profitability")
    def get_incentive_profitability():
        transactions = pd.read_csv(TRANSACTIONS_CSV)
        return to_jsonable(business.incentive_profitability(transactions))

    @app.get("/health")
    def health():
        return {"status": "ok"}

    # ------------------------------------------------------------------
    # Dataset API
    # ------------------------------------------------------------------
    def call(operation, *args, **kwargs) -> Any:
        try:
            return to_jsonable(operation(*args, **kwargs))
        except HTTPException:
            raise
        except Exception as exc:  # noqa: BLE001 - mapped to HTTP semantics
            raise _http_error(exc)

    @app.post("/datasets/upload", status_code=201)
    async def upload_dataset(file: UploadFile = File(...)):
        filename = file.filename or "upload"
        try:
            record = active_workspace.save_upload(file.file, filename, max_bytes=MAX_UPLOAD_BYTES)
        except Exception as exc:  # noqa: BLE001
            raise _http_error(exc)
        return to_jsonable(
            {
                "dataset": record.to_dict(),
                "max_upload_bytes": MAX_UPLOAD_BYTES,
            }
        )

    @app.get("/datasets")
    def list_datasets(limit: int = 100):
        if limit < 1 or limit > 500:
            raise HTTPException(400, "limit must be between 1 and 500")
        return {"datasets": [record.to_dict() for record in active_workspace.list_datasets(limit=limit)]}

    @app.get("/datasets/{dataset_id}")
    def get_dataset(dataset_id: str):
        return call(active_workspace.get_dataset, dataset_id)

    @app.get("/datasets/{dataset_id}/preview")
    def preview_dataset(dataset_id: str, stage: str = "auto", rows: int = 20):
        return call(
            services.preview_dataset,
            active_workspace,
            dataset_id,
            stage=stage,
            rows=rows,
        )

    @app.post("/datasets/{dataset_id}/ingest")
    def ingest_dataset(dataset_id: str, request: IngestRequest):
        return call(
            services.ingest_dataset,
            active_workspace,
            dataset_id,
            format=request.format,
            encoding=request.encoding,
            delimiter=request.delimiter,
            sheet_name=request.sheet_name,
            columns=request.columns,
            dtype=request.dtype,
            json_orient=request.json_orient,
        )

    @app.post("/datasets/{dataset_id}/clean")
    def clean_dataset(dataset_id: str, request: CleaningRequest):
        return call(
            services.clean_dataset,
            active_workspace,
            dataset_id,
            cleaning_config=request.cleaning,
            feature_config=request.features,
        )

    @app.post("/datasets/{dataset_id}/quality")
    def quality_dataset(dataset_id: str, request: QualityRequest):
        return call(
            services.quality_dataset,
            active_workspace,
            dataset_id,
            date_column=request.date_column,
            reference_date=request.reference_date,
        )

    @app.post("/datasets/{dataset_id}/profile")
    def profile_dataset(dataset_id: str):
        return call(services.profile_dataset, active_workspace, dataset_id)

    @app.post("/datasets/{dataset_id}/statistics")
    def statistics_dataset(dataset_id: str, request: StatisticsRequest):
        return call(
            services.statistics_dataset,
            active_workspace,
            dataset_id,
            columns=request.columns,
            group_column=request.group_column,
            value_column=request.value_column,
            correlation_method=request.correlation_method,
            sample_size=request.sample_size,
        )

    @app.post("/datasets/{dataset_id}/eda")
    def eda_dataset(dataset_id: str, request: EDARequest):
        return call(
            services.eda_dataset,
            active_workspace,
            dataset_id,
            eda_config=request.config,
            target=request.target,
            date_column=request.date_column,
        )

    @app.post("/datasets/{dataset_id}/reports")
    def report_dataset(dataset_id: str, request: ReportRequest):
        return call(
            services.report_dataset,
            active_workspace,
            dataset_id,
            eda_config=request.eda_config,
            target=request.target,
            date_column=request.date_column,
            include_interactive=request.include_interactive,
            include_optional_profilers=request.include_optional_profilers,
            profiler_sample_rows=request.profiler_sample_rows,
        )

    @app.get("/datasets/{dataset_id}/runs")
    def list_runs(dataset_id: str, limit: int = 50):
        if limit < 1 or limit > 200:
            raise HTTPException(400, "limit must be between 1 and 200")
        return call(
            lambda: [run.to_dict() for run in active_workspace.list_runs(dataset_id=dataset_id, limit=limit)]
        )

    @app.get("/runs/{run_id}")
    def get_run(run_id: str):
        return call(active_workspace.get_run, run_id)

    @app.get("/runs/{run_id}/reports/{format}")
    def download_report(run_id: str, format: str):
        if format not in _REPORT_MEDIA:
            raise HTTPException(400, "format must be html, json or markdown")
        try:
            run = active_workspace.get_run(run_id)
        except Exception as exc:  # noqa: BLE001
            raise _http_error(exc)
        if run.status != "succeeded":
            raise HTTPException(409, f"run is {run.status}, not succeeded")
        relative = run.artifacts.get(format)
        if not relative:
            raise HTTPException(404, f"run has no {format} report artifact")
        try:
            path = active_workspace.artifact_path(run_id, relative)
        except Exception as exc:  # noqa: BLE001
            raise _http_error(exc)
        if not path.is_file():
            raise HTTPException(404, "report artifact not found")
        extension = "md" if format == "markdown" else format
        return FileResponse(
            path,
            media_type=_REPORT_MEDIA[format],
            filename=f"report_{run.dataset_id[:8]}.{extension}",
        )

    return app


app = create_app()
