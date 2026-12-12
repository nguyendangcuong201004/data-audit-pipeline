from __future__ import annotations

from datetime import datetime

import pandas as pd
import pytest

from src import anomaly, profiling, quality


def test_invalid_calendar_date_is_invalid() -> None:
    result = quality.validity(pd.DataFrame({"posted_date": ["2026-99-99", "2026-01-01"]}))
    assert result["per_column"]["posted_date"]["valid"] == 1


def test_future_date_is_not_fresh() -> None:
    result = quality.timeliness(
        pd.DataFrame({"posted_date": ["2030-01-01"]}),
        reference_date=datetime(2026, 12, 12),
    )
    assert result["overall_pct"] == 0.0
    assert result["future_records"] == 1


def test_timezone_aware_dates_are_handled() -> None:
    result = quality.timeliness(
        pd.DataFrame({"posted_date": ["2026-12-01T00:00:00Z"]}),
        reference_date=datetime(2026, 12, 12),
    )
    assert result["overall_pct"] == 100.0


def test_boolean_profiling() -> None:
    profile = profiling.profile_column(pd.Series([True, False, True]))
    assert profile["inferred_type"] == "boolean"
    assert profile["stats"]["true"] == 2


def test_datetime_profiling() -> None:
    profile = profiling.profile_column(
        pd.Series(pd.to_datetime(["2026-01-01", "2026-01-02"]))
    )
    assert profile["inferred_type"] == "datetime"


def test_partially_numeric_strings_are_not_numeric() -> None:
    profile = profiling.profile_column(pd.Series(["1", "not-number"]))
    assert profile["inferred_type"] == "categorical/text"
    assert profile["warnings"]


def test_anomaly_string_index_is_json_safe() -> None:
    frame = pd.DataFrame({"salary": [1, 1, 1, 1, 1000]}, index=["a", "b", "c", "d", "e"])
    result = anomaly.detect_anomalies(frame, "salary")
    assert result["rows_flagged"] == 1
    assert result["records"][0]["row_index"] in {"e", 4}


def test_unknown_anomaly_method() -> None:
    with pytest.raises(ValueError):
        anomaly.detect_anomalies(pd.DataFrame({"x": [1, 2]}), "x", methods=["magic"])
