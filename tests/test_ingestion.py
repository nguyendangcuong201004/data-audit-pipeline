from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from src.ingestion import (
    EmptyFileError,
    IngestionError,
    MalformedFileError,
    UnsupportedFormatError,
    detect_format,
    read_binary_stream,
    read_dataset,
    write_dataframe,
)


def _small_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "id": [1, 2, 3],
            "name": ["a", "b", "c"],
            "amount": [1.5, 2.5, None],
            "active": [True, False, True],
        }
    )


@pytest.mark.parametrize("fmt,suffix", [("csv", ".csv"), ("json", ".json"), ("jsonl", ".jsonl"), ("parquet", ".parquet"), ("excel", ".xlsx")])
def test_roundtrip_all_formats(tmp_path: Path, fmt: str, suffix: str) -> None:
    path = write_dataframe(_small_df(), tmp_path / f"data{suffix}", format=fmt)
    result = read_dataset(path)
    assert result.data.shape == (3, 4)
    assert list(result.data.columns) == ["id", "name", "amount", "active"]
    assert result.metadata.row_count == 3
    assert result.metadata.column_count == 4
    assert result.metadata.format == fmt
    assert result.metadata.file_size_bytes > 0
    assert result.metadata.duration_ms >= 0
    assert result.metadata.schema is not None


def test_csv_delimiter_is_detected(tmp_path: Path) -> None:
    path = tmp_path / "semi.csv"
    path.write_text("a;b\n1;2\n3;4\n", encoding="utf-8")
    result = read_dataset(path)
    assert list(result.data.columns) == ["a", "b"]
    assert result.metadata.delimiter == ";"
    assert any("auto-detected" in warning for warning in result.metadata.warnings)


def test_explicit_encoding_and_projection(tmp_path: Path) -> None:
    path = tmp_path / "latin.csv"
    path.write_text("id,country\n1,España\n", encoding="latin-1")
    result = read_dataset(path, encoding="latin-1", columns=["country"])
    assert result.data.iloc[0, 0] == "España"
    assert result.metadata.columns == ("country",)


def test_dtype_override_preserves_leading_zeroes(tmp_path: Path) -> None:
    path = tmp_path / "ids.csv"
    path.write_text("id\n001\n002\n", encoding="utf-8")
    default = read_dataset(path)
    assert default.data["id"].tolist() == [1, 2]
    explicit = read_dataset(path, dtype={"id": "string"})
    assert explicit.data["id"].tolist() == ["001", "002"]


def test_excel_sheet_selection(tmp_path: Path) -> None:
    path = tmp_path / "book.xlsx"
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        pd.DataFrame({"a": [1]}).to_excel(writer, sheet_name="first", index=False)
        pd.DataFrame({"b": [2]}).to_excel(writer, sheet_name="second", index=False)
    result = read_dataset(path, sheet_name="second")
    assert list(result.data.columns) == ["b"]
    assert result.metadata.sheet_name == "second"


def test_malformed_csv_raises(tmp_path: Path) -> None:
    path = tmp_path / "bad.csv"
    path.write_text("a,b\n1,2,3\n", encoding="utf-8")
    with pytest.raises(MalformedFileError):
        read_dataset(path)


def test_malformed_json_reports_line(tmp_path: Path) -> None:
    path = tmp_path / "bad.json"
    path.write_text('{"a": [1, }\n', encoding="utf-8")
    with pytest.raises(MalformedFileError, match="line"):
        read_dataset(path)


def test_malformed_jsonl_reports_line(tmp_path: Path) -> None:
    path = tmp_path / "bad.jsonl"
    path.write_text('{"a": 1}\n{"a": }\n', encoding="utf-8")
    with pytest.raises(MalformedFileError, match="line 2"):
        read_dataset(path)


def test_empty_file_raises(tmp_path: Path) -> None:
    path = tmp_path / "empty.csv"
    path.touch()
    with pytest.raises(EmptyFileError):
        read_dataset(path)


def test_header_only_csv_is_empty_with_warning(tmp_path: Path) -> None:
    path = tmp_path / "header.csv"
    path.write_text("a,b\n", encoding="utf-8")
    result = read_dataset(path)
    assert result.data.empty
    assert result.data.columns.tolist() == ["a", "b"]
    assert any("no data rows" in warning for warning in result.metadata.warnings)


def test_missing_file_raises(tmp_path: Path) -> None:
    with pytest.raises(IngestionError):
        read_dataset(tmp_path / "missing.csv")


def test_unsupported_format_explicit(tmp_path: Path) -> None:
    path = tmp_path / "data.bin"
    path.write_bytes(b"unknown")
    with pytest.raises(UnsupportedFormatError):
        read_dataset(path, format="xml")


def test_content_format_detection(tmp_path: Path) -> None:
    path = tmp_path / "data.unknown"
    path.write_text('[{"a": 1}, {"a": 2}]', encoding="utf-8")
    detected, warnings = detect_format(path)
    assert detected == "json"
    assert warnings


def test_missing_requested_column_raises(tmp_path: Path) -> None:
    path = write_dataframe(_small_df(), tmp_path / "data.csv", format="csv")
    with pytest.raises(IngestionError, match="requested columns"):
        read_dataset(path, columns=["missing"])


def test_parquet_projection(tmp_path: Path) -> None:
    path = write_dataframe(_small_df(), tmp_path / "data.parquet", format="parquet")
    result = read_dataset(path, columns=["name"])
    assert list(result.data.columns) == ["name"]


def test_jsonl_orientation_and_blank_lines(tmp_path: Path) -> None:
    path = tmp_path / "data.jsonl"
    path.write_text('{"a": 1}\n\n{"a": 2}\n', encoding="utf-8")
    result = read_dataset(path)
    assert result.data["a"].tolist() == [1, 2]
    assert any("blank" in warning for warning in result.metadata.warnings)


def test_read_binary_stream_limit() -> None:
    import io

    with pytest.raises(IngestionError, match="maximum"):
        read_binary_stream(io.BytesIO(b"123456"), max_bytes=5)


def test_metadata_is_strict_json(tmp_path: Path) -> None:
    path = write_dataframe(_small_df(), tmp_path / "data.csv", format="csv")
    result = read_dataset(path)
    from src.serialization import dumps_json

    payload = json.loads(dumps_json(result.to_dict()))
    assert payload["metadata"]["format"] == "csv"
    assert "schema" in payload
