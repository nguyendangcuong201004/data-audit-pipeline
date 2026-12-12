from __future__ import annotations

import pandas as pd
import pytest

from src.cleaning import (
    CleaningConfigError,
    ConversionError,
    clean_dataframe,
)


def test_input_is_not_mutated(dirty_df: pd.DataFrame) -> None:
    original = dirty_df.copy(deep=True)
    clean_dataframe(dirty_df, {"missing": {"amount": "mean"}})
    pd.testing.assert_frame_equal(dirty_df, original)


def test_missing_strategies(dirty_df: pd.DataFrame) -> None:
    config = {
        "missing": {
            "amount": "median",
            "country": {"strategy": "constant", "value": "unknown"},
            "id": "mode",
        }
    }
    result = clean_dataframe(dirty_df, config)
    assert result.data["amount"].isna().sum() == 0
    assert result.data["country"].fillna("").str.contains("unknown").any()
    assert result.data["id"].isna().sum() == 0


def test_drop_rows_and_columns(dirty_df: pd.DataFrame) -> None:
    result = clean_dataframe(
        dirty_df,
        {
            "missing": {"amount": "drop_rows", "flag": "drop_column"},
        },
    )
    assert "flag" not in result.data.columns
    assert result.report.dropped_rows.get("missing_values") == 1


def test_drop_rows_missing_all() -> None:
    df = pd.DataFrame({"a": [1, None], "b": [2, None]})
    result = clean_dataframe(df, {"drop_rows_missing_all": True})
    assert len(result.data) == 1


def test_duplicate_detection_and_removal() -> None:
    df = pd.DataFrame({"id": [1, 2, 2], "value": ["a", "b", "b"]})
    result = clean_dataframe(df, {"duplicates": {"subset": ["id"], "keep": "first"}})
    assert len(result.data) == 2
    assert result.report.duplicates["removed"] == 1
    assert result.report.removed_row_ids == [2]


def test_duplicate_report_without_policy() -> None:
    df = pd.DataFrame({"a": [1, 1, 2]})
    result = clean_dataframe(df)
    assert result.report.duplicates["detected_full_rows"] == 1
    assert result.report.duplicates["removed"] == 0


def test_conversion_integer_and_coerce() -> None:
    df = pd.DataFrame({"value": ["1", "2", "bad", None]})
    result = clean_dataframe(df, {"conversions": {"value": {"target": "integer", "errors": "coerce"}}})
    assert str(result.data["value"].dtype) == "Int64"
    assert result.data["value"].isna().sum() == 2
    assert result.report.conversions["value"]["failed"] == 1


def test_conversion_raise_policy() -> None:
    df = pd.DataFrame({"value": ["1", "bad"]})
    with pytest.raises(ConversionError, match="cannot be converted"):
        clean_dataframe(df, {"conversions": {"value": {"target": "integer", "errors": "raise"}}})


def test_conversion_preserve_policy() -> None:
    df = pd.DataFrame({"value": ["1", "bad"]})
    result = clean_dataframe(df, {"conversions": {"value": {"target": "float", "errors": "preserve"}}})
    assert result.data.loc[1, "value"] == "bad"
    assert result.report.conversions["value"]["failed"] == 1


def test_boolean_and_datetime_conversion() -> None:
    df = pd.DataFrame({"flag": ["yes", "no", "maybe"], "when": ["2026-01-01", "bad", "2026-02-01"]})
    result = clean_dataframe(
        df,
        {
            "conversions": {
                "flag": {"target": "boolean", "errors": "coerce"},
                "when": {"target": "datetime", "errors": "coerce"},
            }
        },
    )
    assert result.data["flag"].tolist()[:2] == [True, False]
    assert pd.isna(result.data["flag"].iloc[2])
    assert result.data["when"].isna().sum() == 1


def test_validation_actions() -> None:
    df = pd.DataFrame({"amount": [10, 200, -5]})
    reported = clean_dataframe(
        df, {"validations": [{"column": "amount", "kind": "range", "min": 0, "max": 100, "action": "report"}]}
    )
    assert len(reported.data) == 3
    assert reported.report.validations[0]["invalid_count"] == 2
    dropped = clean_dataframe(
        df, {"validations": [{"column": "amount", "kind": "range", "min": 0, "max": 100, "action": "drop"}]}
    )
    assert len(dropped.data) == 1
    nulled = clean_dataframe(
        df, {"validations": [{"column": "amount", "kind": "range", "min": 0, "max": 100, "action": "null"}]}
    )
    assert nulled.data["amount"].isna().sum() == 2


def test_not_null_validation() -> None:
    df = pd.DataFrame({"a": [1, None]})
    result = clean_dataframe(df, {"validations": [{"column": "a", "kind": "not_null", "action": "report"}]})
    assert result.report.validations[0]["invalid_count"] == 1


def test_string_normalization() -> None:
    df = pd.DataFrame({"country": ["  Viet Nam ", "viet nam", "US"]})
    result = clean_dataframe(
        df,
        {"normalize_strings": {"country": {"strip": True, "case": "lower", "collapse_whitespace": True}}},
    )
    assert result.data["country"].tolist() == ["viet nam", "viet nam", "us"]
    assert result.report.string_normalization["country"]["changed_values"] == 2


def test_unknown_config_key_raises() -> None:
    with pytest.raises(CleaningConfigError):
        clean_dataframe(pd.DataFrame({"a": [1]}), {"unknown": {}})


def test_constant_requires_value() -> None:
    with pytest.raises(CleaningConfigError):
        clean_dataframe(pd.DataFrame({"a": [1]}), {"missing": {"a": "constant"}})


def test_missing_reference_column_raises() -> None:
    with pytest.raises(CleaningConfigError):
        clean_dataframe(pd.DataFrame({"a": [1]}), {"missing": {"b": "mean"}})


def test_audit_has_source_ids_and_config(dirty_df: pd.DataFrame) -> None:
    result = clean_dataframe(dirty_df, {"missing": {"id": "drop_rows"}})
    assert "_source_row_id" in result.data.columns
    payload = result.report.to_dict()
    assert payload["input_rows"] == len(dirty_df)
    assert payload["output_rows"] == len(result.data)
    assert payload["config"]["source_id_column"] == "_source_row_id"
    assert result.report.removed_records
