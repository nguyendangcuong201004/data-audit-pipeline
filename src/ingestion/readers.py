"""Format-specific DataFrame readers.

Each reader returns ``(dataframe, reader_options, warnings)`` and raises only
from the exception hierarchy in :mod:`src.ingestion.core`. Imports of
optional readers are lazy so the core package remains lightweight.
"""
from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

import pandas as pd


class ReaderError(Exception):
    """Internal reader failure; translated by the ingestion core."""


def sniff_delimiter(path: Path, encoding: str) -> str:
    """Best-effort CSV delimiter detection with a comma fallback."""
    try:
        sample = path.read_text(encoding=encoding, errors="strict")[:8192]
    except (UnicodeDecodeError, LookupError, OSError):
        sample = ""
    lines = [line for line in sample.splitlines() if line.strip()][:20]
    if not lines:
        return ","
    try:
        dialect = csv.Sniffer().sniff("\n".join(lines), delimiters=",;\t|")
        return str(dialect.delimiter)
    except csv.Error:
        return ","


def _validate_csv_structure(path: Path, *, encoding: str, delimiter: str) -> int:
    """Reject rows whose field count differs from the header.

    Pandas can silently treat an extra field as an index or drop it. Validating
    with the stdlib CSV parser avoids silently losing data; the line number is
    included in the error.
    """
    try:
        with path.open("r", encoding=encoding, newline="") as handle:
            reader = csv.reader(handle, delimiter=delimiter, strict=True)
            try:
                header = next(reader)
            except StopIteration:
                return 0
            expected = len(header)
            if expected == 0:
                return 0
            rows = 0
            for line_number, row in enumerate(reader, start=2):
                if not row:
                    continue
                if len(row) != expected:
                    raise ReaderError(
                        f"malformed CSV at line {line_number}: expected {expected} fields, "
                        f"found {len(row)}"
                    )
                rows += 1
            return rows
    except UnicodeDecodeError as exc:
        raise ReaderError(f"cannot decode file as {encoding}: {exc}") from exc
    except LookupError as exc:
        raise ReaderError(f"unknown encoding {encoding!r}") from exc
    except csv.Error as exc:
        raise ReaderError(f"malformed CSV: {exc}") from exc


def read_csv_file(
    path: Path,
    *,
    encoding: str,
    delimiter: str | None,
    columns: list[str] | None,
    dtype: dict[str, str] | None,
    nrows: int | None,
) -> tuple[pd.DataFrame, dict[str, Any], list[str]]:
    warnings: list[str] = []
    separator = delimiter or sniff_delimiter(path, encoding)
    _validate_csv_structure(path, encoding=encoding, delimiter=separator)
    options: dict[str, Any] = {
        "encoding": encoding,
        "sep": separator,
        "on_bad_lines": "error",
    }
    if columns:
        options["usecols"] = columns
    if dtype:
        options["dtype"] = dtype
    if nrows is not None:
        options["nrows"] = nrows
    try:
        dataframe = pd.read_csv(path, **options)
    except UnicodeDecodeError as exc:
        raise ReaderError(f"cannot decode file as {encoding}: {exc}") from exc
    except LookupError as exc:
        raise ReaderError(f"unknown encoding {encoding!r}") from exc
    except ValueError as exc:
        if "Usecols do not match" in str(exc):
            raise ReaderError(f"requested columns not found: {exc}") from exc
        raise ReaderError(f"malformed CSV: {exc}") from exc
    except pd.errors.ParserError as exc:
        raise ReaderError(f"malformed CSV: {exc}") from exc
    if delimiter is None:
        warnings.append(f"delimiter auto-detected as {separator!r}")
    return dataframe, {"delimiter": separator, "encoding": encoding}, warnings


def read_excel_file(
    path: Path,
    *,
    sheet_name: str | int | None,
    columns: list[str] | None,
    dtype: dict[str, str] | None,
    nrows: int | None,
) -> tuple[pd.DataFrame, dict[str, Any], list[str]]:
    try:
        import openpyxl  # noqa: F401  # dependency check / clear error
    except ImportError as exc:  # pragma: no cover - depends on environment
        raise ReaderError(
            "Excel support requires openpyxl; install it with "
            "`uv pip install openpyxl==3.1.5`"
        ) from exc
    try:
        dataframe = pd.read_excel(
            path,
            sheet_name=sheet_name if sheet_name is not None else 0,
            engine="openpyxl",
            nrows=nrows,
            dtype=dtype,
        )
    except ValueError as exc:
        raise ReaderError(f"cannot read Excel sheet {sheet_name!r}: {exc}") from exc
    if columns:
        missing = [column for column in columns if column not in dataframe.columns]
        if missing:
            raise ReaderError(f"requested columns not found: {missing}")
        dataframe = dataframe.loc[:, columns]
    if dtype:
        dataframe = _apply_dtype(dataframe, dtype)
    return dataframe, {"sheet_name": sheet_name if sheet_name is not None else 0}, []


def _json_to_frame(payload: Any, orient: str | None, warnings: list[str]) -> pd.DataFrame:
    if isinstance(payload, list):
        if payload and not all(isinstance(item, dict) for item in payload):
            raise ReaderError("JSON array must contain objects (records)")
        return pd.DataFrame(payload)
    if not isinstance(payload, dict):
        raise ReaderError(
            "JSON root must be an array of objects, an object of columns, "
            "or an object of records"
        )
    if orient == "columns" or (
        orient is None and payload and all(isinstance(value, list) for value in payload.values())
    ):
        if orient is None:
            warnings.append("JSON orientation auto-detected as columns")
        return pd.DataFrame(payload)
    if orient == "index" or (
        orient is None and payload and all(isinstance(value, dict) for value in payload.values())
    ):
        if orient is None:
            warnings.append("JSON orientation auto-detected as index")
        return pd.DataFrame.from_dict(payload, orient="index")
    if orient == "records":
        return pd.DataFrame(payload)
    if not payload:
        return pd.DataFrame()
    raise ReaderError(
        "cannot determine JSON orientation; pass json_orient as "
        "'records', 'columns' or 'index'"
    )


def read_json_file(
    path: Path,
    *,
    encoding: str,
    json_orient: str | None,
) -> tuple[pd.DataFrame, dict[str, Any], list[str]]:
    warnings: list[str] = []
    try:
        payload = json.loads(path.read_text(encoding=encoding))
    except UnicodeDecodeError as exc:
        raise ReaderError(f"cannot decode JSON as {encoding}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise ReaderError(f"malformed JSON at line {exc.lineno}, column {exc.colno}: {exc.msg}") from exc
    dataframe = _json_to_frame(payload, json_orient, warnings)
    return dataframe, {"json_orient": json_orient or "auto"}, warnings


def read_jsonl_file(
    path: Path,
    *,
    encoding: str,
) -> tuple[pd.DataFrame, dict[str, Any], list[str]]:
    rows: list[Any] = []
    warnings: list[str] = []
    blank_lines = 0
    with path.open("r", encoding=encoding) as handle:
        for line_number, line in enumerate(handle, start=1):
            stripped = line.strip()
            if not stripped:
                blank_lines += 1
                continue
            try:
                record = json.loads(stripped)
            except json.JSONDecodeError as exc:
                raise ReaderError(
                    f"malformed JSONL at line {line_number}: {exc.msg}"
                ) from exc
            if not isinstance(record, dict):
                raise ReaderError(
                    f"malformed JSONL at line {line_number}: each line must be a JSON object"
                )
            rows.append(record)
    if blank_lines:
        warnings.append(f"skipped {blank_lines} blank JSONL line(s)")
    return pd.DataFrame(rows), {"encoding": encoding}, warnings


def read_parquet_file(
    path: Path,
    *,
    columns: list[str] | None,
) -> tuple[pd.DataFrame, dict[str, Any], list[str]]:
    try:
        import pyarrow  # noqa: F401  # dependency check / clear error
    except ImportError as exc:  # pragma: no cover - depends on environment
        raise ReaderError(
            "Parquet support requires pyarrow; install it with "
            "`uv pip install pyarrow==18.1.0`"
        ) from exc
    try:
        dataframe = pd.read_parquet(path, columns=columns, engine="pyarrow")
    except (ValueError, OSError, KeyError) as exc:
        raise ReaderError(f"cannot read Parquet file: {exc}") from exc
    return dataframe, {"engine": "pyarrow"}, []


def _apply_dtype(dataframe: pd.DataFrame, dtype: dict[str, str]) -> pd.DataFrame:
    missing = [column for column in dtype if column not in dataframe.columns]
    if missing:
        raise ReaderError(f"dtype override references unknown columns: {missing}")
    result = dataframe.copy()
    for column, target in dtype.items():
        try:
            result[column] = result[column].astype(target)
        except (TypeError, ValueError) as exc:
            raise ReaderError(
                f"cannot cast column {column!r} to {target!r}: {exc}"
            ) from exc
    return result
