"""Server-controlled dataset and run workspace.

Dataset identifiers are UUIDs, uploads are written under generated paths, and
every filesystem access is resolved and checked to remain inside the workspace
root. Metadata is stored as strict JSON and updated atomically.
"""
from __future__ import annotations

import os
import re
import shutil
import tempfile
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, BinaryIO, Iterable, Mapping

import pandas as pd

from .config import MAX_UPLOAD_BYTES, WORKSPACE_DIR
from .ingestion import (
    IngestionError,
    read_binary_stream,
    read_dataset,
    write_dataframe,
)
from .serialization import read_json, to_jsonable, write_json

_ID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
_ALLOWED_SUFFIXES = {
    ".csv": ".csv",
    ".tsv": ".tsv",
    ".txt": ".txt",
    ".xlsx": ".xlsx",
    ".json": ".json",
    ".jsonl": ".jsonl",
    ".ndjson": ".ndjson",
    ".parquet": ".parquet",
}
_RUN_STATUSES = {"running", "succeeded", "failed"}


class WorkspaceError(Exception):
    """Base class for workspace errors."""


class DatasetNotFound(WorkspaceError):
    """The requested dataset does not exist."""


class RunNotFound(WorkspaceError):
    """The requested run does not exist."""


class UnsafePathError(WorkspaceError):
    """A path escapes the workspace root."""


class UnsupportedUploadError(WorkspaceError):
    """The uploaded file type is not supported."""


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _safe_id(value: str, *, kind: str) -> str:
    if not isinstance(value, str) or not _ID_RE.fullmatch(value):
        raise UnsafePathError(f"invalid {kind} identifier")
    return value


def _safe_filename(value: str) -> str:
    name = Path(str(value)).name
    if not name or name in {".", ".."} or "\x00" in name:
        raise UnsupportedUploadError("invalid upload filename")
    return name[:255]


@dataclass
class DatasetRecord:
    dataset_id: str
    original_filename: str
    source_path: str
    size_bytes: int
    created_at: str
    format: str | None = None
    prepared_path: str | None = None
    cleaned_path: str | None = None
    schema: dict[str, Any] | None = None
    ingestion: dict[str, Any] | None = None
    cleaning: dict[str, Any] | None = None
    status: str = "uploaded"
    runs: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "DatasetRecord":
        allowed = {
            "dataset_id",
            "original_filename",
            "source_path",
            "size_bytes",
            "created_at",
            "format",
            "prepared_path",
            "cleaned_path",
            "schema",
            "ingestion",
            "cleaning",
            "status",
            "runs",
        }
        unknown = set(payload) - allowed
        if unknown:
            raise WorkspaceError(f"dataset metadata has unknown keys: {sorted(unknown)}")
        return cls(**{key: payload[key] for key in allowed if key in payload})


@dataclass
class RunRecord:
    run_id: str
    dataset_id: str
    kind: str
    status: str
    created_at: str
    updated_at: str
    result: dict[str, Any] | None = None
    artifacts: dict[str, str] = field(default_factory=dict)
    error: str | None = None
    config: dict[str, Any] | None = None
    duration_ms: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)


class DatasetWorkspace:
    """Manages datasets and run metadata beneath a single root directory."""

    def __init__(self, root: str | Path | None = None) -> None:
        self.root = Path(root or WORKSPACE_DIR).resolve()
        self.datasets_dir = self.root / "datasets"
        self.runs_dir = self.root / "runs"
        # Directories are created lazily by writes so importing the API or a
        # module never creates filesystem state as a side effect.

    # ------------------------------------------------------------------
    # Path safety
    # ------------------------------------------------------------------
    def _resolve(self, *parts: str) -> Path:
        candidate = self.root.joinpath(*parts).resolve()
        if candidate != self.root and self.root not in candidate.parents:
            raise UnsafePathError("path escapes the workspace root")
        return candidate

    def dataset_dir(self, dataset_id: str) -> Path:
        return self._resolve("datasets", _safe_id(dataset_id, kind="dataset"))

    def run_dir(self, run_id: str) -> Path:
        return self._resolve("runs", _safe_id(run_id, kind="run"))

    def _metadata_path(self, dataset_id: str) -> Path:
        return self.dataset_dir(dataset_id) / "metadata.json"

    def _run_path(self, run_id: str) -> Path:
        return self.run_dir(run_id) / "metadata.json"

    # ------------------------------------------------------------------
    # Datasets
    # ------------------------------------------------------------------
    def create_dataset(
        self,
        content: bytes,
        original_filename: str,
        *,
        max_bytes: int = MAX_UPLOAD_BYTES,
    ) -> DatasetRecord:
        if not content:
            raise IngestionError("uploaded file is empty")
        if len(content) > max_bytes:
            raise IngestionError(f"upload exceeds the configured maximum of {max_bytes} bytes")
        filename = _safe_filename(original_filename)
        suffix = Path(filename).suffix.lower()
        if suffix not in _ALLOWED_SUFFIXES:
            raise UnsupportedUploadError(
                f"unsupported upload extension {suffix or '<none>'!r}; allowed: "
                + ", ".join(sorted(_ALLOWED_SUFFIXES))
            )
        dataset_id = str(uuid.uuid4())
        directory = self.dataset_dir(dataset_id)
        source_dir = directory / "source"
        source_dir.mkdir(parents=True, exist_ok=False)
        self.datasets_dir.mkdir(parents=True, exist_ok=True)
        stored_name = f"input{_ALLOWED_SUFFIXES[suffix]}"
        source_path = source_dir / stored_name
        fd, temporary = tempfile.mkstemp(prefix=".upload.", dir=str(source_dir))
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(content)
            os.replace(temporary, source_path)
        except BaseException:
            Path(temporary).unlink(missing_ok=True)
            raise
        record = DatasetRecord(
            dataset_id=dataset_id,
            original_filename=filename,
            source_path=str(source_path.relative_to(directory)),
            size_bytes=len(content),
            created_at=_utc_now(),
        )
        write_json(self._metadata_path(dataset_id), record.to_dict())
        return record

    def save_upload(
        self,
        stream: BinaryIO,
        original_filename: str,
        *,
        max_bytes: int = MAX_UPLOAD_BYTES,
    ) -> DatasetRecord:
        content = read_binary_stream(stream, max_bytes=max_bytes)
        return self.create_dataset(content, original_filename, max_bytes=max_bytes)

    def get_dataset(self, dataset_id: str) -> DatasetRecord:
        path = self._metadata_path(dataset_id)
        if not path.exists():
            raise DatasetNotFound(f"dataset {dataset_id!r} not found")
        return DatasetRecord.from_dict(read_json(path))

    def list_datasets(self, *, limit: int = 100) -> list[DatasetRecord]:
        if not self.datasets_dir.exists():
            return []
        records: list[DatasetRecord] = []
        for metadata in sorted(self.datasets_dir.glob("*/metadata.json"), key=lambda p: p.stat().st_mtime, reverse=True):
            try:
                records.append(DatasetRecord.from_dict(read_json(metadata)))
            except (OSError, ValueError, WorkspaceError):
                continue
            if len(records) >= limit:
                break
        return records

    def _update_dataset(self, dataset_id: str, **changes: Any) -> DatasetRecord:
        record = self.get_dataset(dataset_id)
        payload = record.to_dict()
        payload.update(changes)
        updated = DatasetRecord.from_dict(payload)
        write_json(self._metadata_path(dataset_id), updated.to_dict())
        return updated

    def source_file(self, dataset_id: str) -> Path:
        record = self.get_dataset(dataset_id)
        path = self.dataset_dir(dataset_id) / record.source_path
        return self._assert_within_dataset(path, dataset_id)

    def _assert_within_dataset(self, path: Path, dataset_id: str) -> Path:
        directory = self.dataset_dir(dataset_id)
        resolved = path.resolve()
        if directory not in resolved.parents and resolved != directory:
            raise UnsafePathError("artifact path escapes the dataset directory")
        return resolved

    def ingest(
        self,
        dataset_id: str,
        *,
        format: str | None = None,
        encoding: str = "utf-8",
        delimiter: str | None = None,
        sheet_name: str | int | None = 0,
        columns: Iterable[str] | None = None,
        dtype: dict[str, str] | None = None,
        json_orient: str | None = None,
    ) -> tuple[pd.DataFrame, dict[str, Any]]:
        """Ingest the uploaded source, persist a prepared Parquet copy."""
        source = self.source_file(dataset_id)
        result = read_dataset(
            source,
            format=format,
            encoding=encoding,
            delimiter=delimiter,
            sheet_name=sheet_name,
            columns=columns,
            dtype=dtype,
            json_orient=json_orient,
        )
        prepared_relative = self._store_frame(dataset_id, result.data, "prepared")
        metadata = result.metadata.to_dict()
        schema = metadata.get("schema")
        self._update_dataset(
            dataset_id,
            format=result.metadata.format,
            prepared_path=prepared_relative,
            schema=schema,
            ingestion=metadata,
            status="ingested",
        )
        return result.data, {
            "metadata": result.metadata.to_dict(include_schema=False),
            "schema": schema,
            "prepared_path": prepared_relative,
        }

    def save_cleaned(
        self, dataset_id: str, dataframe: pd.DataFrame, cleaning_report: Mapping[str, Any]
    ) -> tuple[pd.DataFrame, dict[str, Any]]:
        cleaned_relative = self._store_frame(dataset_id, dataframe, "cleaned")
        self._update_dataset(
            dataset_id,
            cleaned_path=cleaned_relative,
            cleaning=to_jsonable(cleaning_report),
            status="cleaned",
        )
        return dataframe, {"cleaned_path": cleaned_relative}

    def _store_frame(self, dataset_id: str, dataframe: pd.DataFrame, stage: str) -> str:
        directory = self.dataset_dir(dataset_id)
        target = directory / f"{stage}.parquet"
        temporary = directory / f".{stage}.parquet.tmp"
        write_dataframe(dataframe, temporary, format="parquet", compression="zstd")
        os.replace(temporary, target)
        return str(target.relative_to(directory))

    def load_frame(self, dataset_id: str, *, stage: str = "auto") -> tuple[pd.DataFrame, str]:
        """Load cleaned data (default), prepared data, or the raw source."""
        record = self.get_dataset(dataset_id)
        candidates: list[tuple[str, str | None]] = []
        if stage == "auto":
            candidates = [("cleaned", record.cleaned_path), ("prepared", record.prepared_path), ("source", record.source_path)]
        elif stage == "cleaned":
            candidates = [("cleaned", record.cleaned_path)]
        elif stage == "prepared":
            candidates = [("prepared", record.prepared_path)]
        elif stage == "source":
            candidates = [("source", record.source_path)]
        else:
            raise WorkspaceError("stage must be auto, cleaned, prepared or source")
        for name, relative in candidates:
            if relative:
                path = self._assert_within_dataset(self.dataset_dir(dataset_id) / relative, dataset_id)
                if path.exists():
                    result = read_dataset(path)
                    return result.data, name
        raise WorkspaceError(
            f"dataset {dataset_id!r} has no {stage} data; upload and ingest it first"
        )

    # ------------------------------------------------------------------
    # Runs
    # ------------------------------------------------------------------
    def create_run(
        self,
        dataset_id: str,
        kind: str,
        *,
        config: Mapping[str, Any] | None = None,
    ) -> RunRecord:
        _safe_id(dataset_id, kind="dataset")
        if not re.fullmatch(r"[a-z][a-z0-9_]{1,40}", kind):
            raise WorkspaceError("invalid run kind")
        run_id = str(uuid.uuid4())
        directory = self.run_dir(run_id)
        (directory / "artifacts").mkdir(parents=True, exist_ok=False)
        self.runs_dir.mkdir(parents=True, exist_ok=True)
        now = _utc_now()
        record = RunRecord(
            run_id=run_id,
            dataset_id=dataset_id,
            kind=kind,
            status="running",
            created_at=now,
            updated_at=now,
            config=to_jsonable(dict(config)) if config is not None else None,
        )
        write_json(self._run_path(run_id), record.to_dict())
        dataset = self.get_dataset(dataset_id)
        self._update_dataset(dataset_id, runs=[*dataset.runs, run_id][-200:])
        return record

    def finish_run(
        self,
        run_id: str,
        *,
        status: str,
        result: Mapping[str, Any] | None = None,
        artifacts: Mapping[str, str] | None = None,
        error: str | None = None,
        duration_ms: float | None = None,
    ) -> RunRecord:
        if status not in _RUN_STATUSES:
            raise WorkspaceError(f"invalid run status {status!r}")
        record = self.get_run(run_id)
        record.status = status
        record.updated_at = _utc_now()
        record.result = to_jsonable(dict(result)) if result is not None else None
        record.artifacts = dict(artifacts or {})
        record.error = error
        record.duration_ms = round(duration_ms, 2) if duration_ms is not None else None
        write_json(self._run_path(run_id), record.to_dict())
        return record

    def get_run(self, run_id: str) -> RunRecord:
        path = self._run_path(run_id)
        if not path.exists():
            raise RunNotFound(f"run {run_id!r} not found")
        payload = read_json(path)
        required = {"run_id", "dataset_id", "kind", "status", "created_at", "updated_at"}
        missing = required - set(payload)
        if missing:
            raise WorkspaceError(f"run metadata is missing keys: {sorted(missing)}")
        return RunRecord(
            run_id=str(payload["run_id"]),
            dataset_id=str(payload["dataset_id"]),
            kind=str(payload["kind"]),
            status=str(payload["status"]),
            created_at=str(payload["created_at"]),
            updated_at=str(payload["updated_at"]),
            result=payload.get("result"),
            artifacts=dict(payload.get("artifacts") or {}),
            error=payload.get("error"),
            config=payload.get("config"),
            duration_ms=payload.get("duration_ms"),
        )

    def list_runs(self, *, dataset_id: str | None = None, limit: int = 50) -> list[RunRecord]:
        if not self.runs_dir.exists():
            return []
        runs: list[RunRecord] = []
        for metadata in sorted(self.runs_dir.glob("*/metadata.json"), key=lambda p: p.stat().st_mtime, reverse=True):
            try:
                run = self.get_run(metadata.parent.name)
            except (OSError, ValueError, WorkspaceError):
                continue
            if dataset_id and run.dataset_id != dataset_id:
                continue
            runs.append(run)
            if len(runs) >= limit:
                break
        return runs

    def artifact_path(self, run_id: str, relative: str) -> Path:
        directory = self.run_dir(run_id)
        candidate = self._resolve("runs", run_id, relative)
        if directory not in candidate.parents and candidate != directory:
            raise UnsafePathError("artifact path escapes the run directory")
        return candidate


def remove_workspace(root: str | Path) -> None:
    """Remove a workspace; intended only for tests using temporary roots."""
    path = Path(root).resolve()
    if path in {Path("/"), Path.home()}:
        raise UnsafePathError("refusing to remove a broad filesystem path")
    shutil.rmtree(path, ignore_errors=True)
