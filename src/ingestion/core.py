"""Universal, format-detecting data ingestion.

Public entry point: :func:`read_dataset`, which returns a DataFrame plus
explainable metadata (format, shape, duration, schema warnings). The reader
never silently drops malformed records: CSV bad lines, broken JSON lines and
corrupt Parquet files raise :class:`MalformedFileError`.
"""
from __future__ import annotations

import io
import json
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, BinaryIO, Iterable, Literal

import pandas as pd

from ..schema import DatasetSchema, infer_schema
from ..serialization import dumps_json, to_jsonable
from .readers import (
    ReaderError,
    read_csv_file,
    read_excel_file,
    read_json_file,
    read_jsonl_file,
    read_parquet_file,
)

FormatName = Literal["csv", "excel", "json", "jsonl", "parquet"]

_FORMAT_ALIASES = {
    "csv": "csv",
    "tsv": "csv",
    "text/csv": "csv",
    "txt": "csv",
    "excel": "excel",
    "xlsx": "excel",
    "xls": "excel",
    "json": "json",
    "jsonl": "jsonl",
    "ndjson": "jsonl",
    "parquet": "parquet",
    "pq": "parquet",
}
_SUFFIX_FORMATS = {
    ".csv": "csv",
    ".tsv": "csv",
    ".txt": "csv",
    ".xlsx": "excel",
    ".xls": "excel",
    ".json": "json",
    ".jsonl": "jsonl",
    ".ndjson": "jsonl",
    ".parquet": "parquet",
    ".pq": "parquet",
}
_PARQUET_MAGIC = b"PAR1"


class IngestionError(Exception):
    """Base class for ingestion failures with actionable messages."""


class UnsupportedFormatError(IngestionError):
    """The file format is not supported or cannot be determined."""


class EmptyFileError(IngestionError):
    """The file exists but contains zero bytes."""


class MalformedFileError(IngestionError):
    """The file appears to be the declared format but cannot be parsed."""


@dataclass(frozen=True)
class IngestionMetadata:
    """Metadata describing one ingestion operation."""

    source_name: str
    format: str
    file_size_bytes: int
    duration_ms: float
    row_count: int
    column_count: int
    encoding: str | None = None
    delimiter: str | None = None
    sheet_name: str | int | None = None
    columns: tuple[str, ...] = ()
    schema: DatasetSchema | None = None
    warnings: tuple[str, ...] = ()
    read_options: dict[str, Any] = field(default_factory=dict)

    def to_dict(self, *, include_schema: bool = True) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "source_name": self.source_name,
            "format": self.format,
            "file_size_bytes": self.file_size_bytes,
            "file_size_mb": round(self.file_size_bytes / (1024 * 1024), 4),
            "duration_ms": round(self.duration_ms, 2),
            "row_count": self.row_count,
            "column_count": self.column_count,
            "encoding": self.encoding,
            "delimiter": self.delimiter,
            "sheet_name": self.sheet_name,
            "columns": list(self.columns),
            "warnings": list(self.warnings),
            "read_options": self.read_options,
        }
        if include_schema and self.schema is not None:
            payload["schema"] = self.schema.to_dict()
        return to_jsonable(payload)


@dataclass
class IngestionResult:
    """DataFrame plus metadata from :func:`read_dataset`."""

    data: pd.DataFrame
    metadata: IngestionMetadata

    def to_dict(self, *, preview_rows: int = 5) -> dict[str, Any]:
        from ..serialization import dataframe_preview

        return {
            "metadata": self.metadata.to_dict(include_schema=False),
            "schema": self.metadata.schema.to_dict() if self.metadata.schema else None,
            "preview": dataframe_preview(self.data, preview_rows),
        }


def normalize_format(value: str) -> FormatName:
    """Normalise a user-supplied format name."""
    key = value.strip().lower().lstrip(".")
    if key == "xls":
        raise UnsupportedFormatError(
            "legacy .xls files are not supported; convert the workbook to .xlsx"
        )
    try:
        return _FORMAT_ALIASES[key]  # type: ignore[return-value]
    except KeyError as exc:
        supported = ", ".join(sorted(set(_FORMAT_ALIASES) - {"xls"}))
        raise UnsupportedFormatError(
            f"unsupported format {value!r}; supported formats: {supported}"
        ) from exc


def _sniff_bytes(sample: bytes) -> FormatName | None:
    if sample.startswith(_PARQUET_MAGIC) or sample.endswith(_PARQUET_MAGIC):
        return "parquet"
    stripped = sample.lstrip()
    if not stripped:
        return None
    if stripped.startswith(b"["):
        return "json"
    if stripped.startswith(b"{"):
        non_empty = [line for line in stripped.splitlines() if line.strip()]
        if len(non_empty) > 1 and all(line.lstrip().startswith(b"{") for line in non_empty[:20]):
            return "jsonl"
        return "json"
    return None


def detect_format(
    path: str | Path,
    *,
    format: str | None = None,
    sample_bytes: int = 65_536,
) -> tuple[FormatName, list[str]]:
    """Detect a dataset format from an explicit hint, suffix, or content."""
    source = Path(path)
    warnings: list[str] = []
    if format:
        return normalize_format(format), warnings

    suffix_format = _SUFFIX_FORMATS.get(source.suffix.lower())
    with source.open("rb") as handle:
        sample = handle.read(sample_bytes)
    content_format = _sniff_bytes(sample)

    if content_format == "parquet":
        if suffix_format and suffix_format != "parquet":
            warnings.append(
                f"file suffix {source.suffix!r} disagrees with Parquet magic bytes; "
                "using Parquet"
            )
        return "parquet", warnings
    if suffix_format:
        if content_format in {"json", "jsonl"} and suffix_format not in {"json", "jsonl"}:
            warnings.append(
                f"file suffix {source.suffix!r} disagrees with JSON content; "
                f"using {content_format}"
            )
            return content_format, warnings
        return suffix_format, warnings
    if content_format:
        warnings.append(f"format auto-detected as {content_format} from file content")
        return content_format, warnings
    raise UnsupportedFormatError(
        f"cannot determine the format of {source.name!r}; pass format explicitly "
        "(csv, excel, json, jsonl, parquet)"
    )


def _validate_options(
    *,
    columns: Iterable[str] | None,
    dtype: dict[str, str] | None,
    nrows: int | None,
) -> tuple[list[str] | None, dict[str, str] | None]:
    selected = [str(column) for column in columns] if columns is not None else None
    if selected is not None and len(set(selected)) != len(selected):
        raise IngestionError("columns contains duplicate names")
    if dtype is not None and not all(isinstance(key, str) and isinstance(value, str) for key, value in dtype.items()):
        raise IngestionError("dtype must map column names to pandas dtype strings")
    if nrows is not None and nrows < 0:
        raise IngestionError("nrows must be non-negative")
    return selected, dict(dtype) if dtype else None


def _project_columns(
    dataframe: pd.DataFrame, columns: list[str] | None
) -> pd.DataFrame:
    if columns is None:
        return dataframe
    missing = [column for column in columns if column not in dataframe.columns]
    if missing:
        raise IngestionError(
            f"requested columns not found: {missing}; available: {list(map(str, dataframe.columns))}"
        )
    return dataframe.loc[:, columns]


def read_dataset(
    path: str | Path,
    *,
    format: str | None = None,
    encoding: str = "utf-8",
    delimiter: str | None = None,
    sheet_name: str | int | None = 0,
    columns: Iterable[str] | None = None,
    dtype: dict[str, str] | None = None,
    nrows: int | None = None,
    json_orient: str | None = None,
    infer_types: bool = True,
) -> IngestionResult:
    """Read CSV/Excel/JSON/JSONL/Parquet into a DataFrame with metadata.

    Empty files raise :class:`EmptyFileError`; structurally empty datasets
    (header-only CSV, empty JSON array) return an empty DataFrame with a
    warning. Malformed input raises :class:`MalformedFileError`.
    """
    source = Path(path)
    if not source.exists():
        raise IngestionError(f"file does not exist: {source}")
    if not source.is_file():
        raise IngestionError(f"not a regular file: {source}")
    size = source.stat().st_size
    if size == 0:
        raise EmptyFileError(f"file is empty: {source.name}")

    selected, dtype_overrides = _validate_options(
        columns=columns, dtype=dtype, nrows=nrows
    )
    detected, warnings = detect_format(source, format=format)
    started = time.perf_counter()

    try:
        if detected == "csv":
            if source.suffix.lower() == ".tsv" and delimiter is None:
                delimiter = "\t"
            dataframe, options, reader_warnings = read_csv_file(
                source,
                encoding=encoding,
                delimiter=delimiter,
                columns=selected,
                dtype=dtype_overrides,
                nrows=nrows,
            )
        elif detected == "excel":
            dataframe, options, reader_warnings = read_excel_file(
                source,
                sheet_name=sheet_name,
                columns=selected,
                dtype=dtype_overrides,
                nrows=nrows,
            )
        elif detected == "json":
            dataframe, options, reader_warnings = read_json_file(
                source, encoding=encoding, json_orient=json_orient
            )
        elif detected == "jsonl":
            dataframe, options, reader_warnings = read_jsonl_file(
                source, encoding=encoding
            )
        elif detected == "parquet":
            dataframe, options, reader_warnings = read_parquet_file(
                source, columns=selected
            )
        else:  # pragma: no cover - guarded by detect_format / Literal
            raise UnsupportedFormatError(f"unhandled format: {detected}")
    except ReaderError as exc:
        raise MalformedFileError(f"{source.name}: {exc}") from exc

    warnings.extend(reader_warnings)
    dataframe = _project_columns(dataframe, selected if detected not in {"csv", "parquet"} else None)

    if dtype_overrides:
        missing = [column for column in dtype_overrides if column not in dataframe.columns]
        if missing:
            raise IngestionError(f"dtype override references unknown columns: {missing}")
        for column, target in dtype_overrides.items():
            try:
                dataframe[column] = dataframe[column].astype(target)
            except (TypeError, ValueError) as exc:
                raise MalformedFileError(
                    f"cannot cast column {column!r} to {target!r}: {exc}"
                ) from exc

    if nrows is not None and detected not in {"csv", "excel"}:
        dataframe = dataframe.head(nrows)

    if dataframe.empty:
        warnings.append("file contains no data rows")

    duration_ms = (time.perf_counter() - started) * 1000
    schema = infer_schema(dataframe, sample_size=10_000) if infer_types else None
    metadata = IngestionMetadata(
        source_name=source.name,
        format=detected,
        file_size_bytes=size,
        duration_ms=duration_ms,
        row_count=int(len(dataframe)),
        column_count=int(len(dataframe.columns)),
        encoding=encoding if detected in {"csv", "json", "jsonl"} else None,
        delimiter=options.get("delimiter"),
        sheet_name=options.get("sheet_name"),
        columns=tuple(map(str, dataframe.columns)),
        schema=schema,
        warnings=tuple(warnings),
        read_options={key: value for key, value in options.items() if key != "dtype"},
    )
    return IngestionResult(data=dataframe, metadata=metadata)


def read_dataframe(path: str | Path, **kwargs: Any) -> pd.DataFrame:
    """Convenience wrapper returning only the ingested DataFrame."""
    return read_dataset(path, **kwargs).data


# ---------------------------------------------------------------------------
# Writing helpers used by the dataset workspace and examples
# ---------------------------------------------------------------------------
def write_dataframe(
    dataframe: pd.DataFrame,
    path: str | Path,
    *,
    format: str = "parquet",
    compression: str = "zstd",
) -> Path:
    """Write a DataFrame to CSV/JSON/JSONL/Parquet, creating directories."""
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    kind = normalize_format(format)
    if kind == "parquet":
        try:
            import pyarrow  # noqa: F401
        except ImportError as exc:  # pragma: no cover
            raise IngestionError(
                "writing Parquet requires pyarrow; install pyarrow==18.1.0"
            ) from exc
        dataframe.to_parquet(destination, engine="pyarrow", compression=compression, index=False)
    elif kind in {"csv"}:
        dataframe.to_csv(destination, index=False)
    elif kind == "excel":
        try:
            import openpyxl  # noqa: F401
        except ImportError as exc:  # pragma: no cover
            raise IngestionError(
                "writing Excel requires openpyxl; install openpyxl==3.1.5"
            ) from exc
        dataframe.to_excel(destination, index=False, engine="openpyxl")
    elif kind == "json":
        destination.write_text(
            dumps_json(dataframe.to_dict(orient="records"), indent=2) + "\n",
            encoding="utf-8",
        )
    elif kind == "jsonl":
        with destination.open("w", encoding="utf-8") as handle:
            for record in dataframe.to_dict(orient="records"):
                handle.write(dumps_json(record, indent=None) + "\n")
    else:
        raise UnsupportedFormatError(f"cannot write format {format!r}")
    return destination


def read_binary_stream(stream: BinaryIO, *, max_bytes: int) -> bytes:
    """Read at most ``max_bytes`` from a stream and reject oversized input."""
    buffer = io.BytesIO()
    total = 0
    while True:
        chunk = stream.read(min(1024 * 1024, max_bytes + 1 - total))
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            raise IngestionError(
                f"upload exceeds the configured maximum of {max_bytes} bytes"
            )
        buffer.write(chunk)
    if total == 0:
        raise EmptyFileError("uploaded file is empty")
    return buffer.getvalue()
