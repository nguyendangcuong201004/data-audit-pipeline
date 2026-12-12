from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pytest

from src.eda import EDAConfig, analyze_dataset
from src.serialization import dumps_json


@pytest.fixture
def eda_frame() -> pd.DataFrame:
    rng = np.random.default_rng(7)
    rows = 240
    frame = pd.DataFrame(
        {
            "signup_date": pd.date_range("2026-01-01", periods=rows, freq="D").astype(str),
            "amount": rng.lognormal(3, 1, rows),
            "age": rng.integers(18, 70, rows),
            "country": rng.choice(["VN", "US", "UK", None], rows, p=[0.5, 0.2, 0.2, 0.1]),
            "plan": rng.choice(["free", "plus", "premium"], rows),
            "active": rng.random(rows) > 0.4,
            "notes": [f"note {index}" for index in range(rows)],
        }
    )
    frame.loc[:20, "age"] = np.nan
    frame.loc[3:5, "amount"] = np.nan
    return frame


def test_semantic_type_detection(eda_frame: pd.DataFrame) -> None:
    result = analyze_dataset(eda_frame)
    assert result["overview"]["semantic_type_counts"] == {
        "datetime": 1,
        "numeric": 2,
        "categorical": 2,
        "boolean": 1,
        "text": 1,
    }


def test_univariate_and_bivariate_sections(eda_frame: pd.DataFrame) -> None:
    result = analyze_dataset(eda_frame, {"sample_size": 100})
    assert result["univariate"]["amount"]["stats"]["mean"] is not None
    assert result["univariate"]["active"]["stats"]["true"] > 0
    assert result["bivariate"]["strongest_correlations"]
    assert result["bivariate"]["numeric_categorical"]
    assert result["bivariate"]["time_trends"]
    assert result["multivariate"]["correlation"]["matrix"]


def test_sampling_is_recorded(eda_frame: pd.DataFrame) -> None:
    result = analyze_dataset(eda_frame, {"sample_size": 50})
    assert result["sampling"]["sampled"] is True
    assert result["sampling"]["analysis_rows"] == 50
    assert result["overview"]["row_count"] == len(eda_frame)


def test_charts_and_insights(eda_frame: pd.DataFrame) -> None:
    result = analyze_dataset(eda_frame, {"sample_size": 100})
    kinds = {chart["kind"] for chart in result["charts"]}
    assert {"histogram", "boxplot", "bar", "heatmap", "missingness"}.issubset(kinds)
    assert result["insights"]
    for insight in result["insights"]:
        assert {"id", "severity", "title", "evidence", "recommendation"} <= set(insight)


def test_high_missing_insight() -> None:
    df = pd.DataFrame({"a": [None] * 8 + [1, 2], "b": range(10)})
    result = analyze_dataset(df, {"sample_size": 100})
    titles = [insight["id"] for insight in result["insights"]]
    assert any(identifier.startswith("missing_a") for identifier in titles)


def test_max_columns_is_respected(eda_frame: pd.DataFrame) -> None:
    result = analyze_dataset(eda_frame, {"max_columns": 3, "sample_size": 50})
    assert len(result["schema"]["columns"]) == 7
    assert len(result["excluded_columns"]) == 4
    assert len(result["univariate"]) == 3


def test_invalid_config_key(eda_frame: pd.DataFrame) -> None:
    with pytest.raises(ValueError, match="unknown EDA configuration"):
        analyze_dataset(eda_frame, {"not_a_setting": True})


def test_strict_json_output(eda_frame: pd.DataFrame) -> None:
    result = analyze_dataset(eda_frame, {"sample_size": 80})
    payload = dumps_json(result)
    json.loads(payload)
    assert "NaN" not in payload and "Infinity" not in payload


def test_target_and_date_overrides(eda_frame: pd.DataFrame) -> None:
    result = analyze_dataset(eda_frame, target="amount", date_column="signup_date")
    assert result["config"]["target"] == "amount"
    assert result["config"]["date_column"] == "signup_date"


def test_target_must_exist(eda_frame: pd.DataFrame) -> None:
    with pytest.raises(ValueError, match="target"):
        analyze_dataset(eda_frame, target="missing")
