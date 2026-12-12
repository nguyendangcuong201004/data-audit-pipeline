from __future__ import annotations

import pandas as pd
import pytest

from src.features import (
    FeatureError,
    add_datetime_features,
    add_frequency_encoding,
    add_group_aggregate_feature,
    add_numeric_transform,
    apply_feature_config,
    encode_categorical,
)


def test_datetime_features(sample_df: pd.DataFrame) -> None:
    result = add_datetime_features(sample_df, "signup_date", ["year", "month", "is_weekend"])
    assert {"signup_date_year", "signup_date_month", "signup_date_is_weekend"}.issubset(result.columns)
    assert result["signup_date_year"].iloc[0] == 2026
    assert "signup_date" in result.columns


def test_datetime_features_reject_invalid_dates() -> None:
    with pytest.raises(FeatureError, match="cannot be parsed"):
        add_datetime_features(pd.DataFrame({"when": ["2026-01-01", "bad"]}), "when", ["year"])


def test_numeric_transforms(sample_df: pd.DataFrame) -> None:
    log_result, warning = add_numeric_transform(sample_df, "amount", "log1p")
    assert "amount_log1p" in log_result.columns
    assert warning == ""
    z_result, _ = add_numeric_transform(sample_df, "amount", "zscore")
    assert abs(float(z_result["amount_zscore"].mean())) < 1e-9
    binned, _ = add_numeric_transform(sample_df, "amount", "bin")
    assert "amount_bin" in binned.columns


def test_numeric_transform_negative_warns() -> None:
    df = pd.DataFrame({"x": [-1.0, 2.0]})
    result, warning = add_numeric_transform(df, "x", "sqrt")
    assert result["x_sqrt"].isna().sum() == 1
    assert "negative" in warning


def test_one_hot_cardinality_guard(sample_df: pd.DataFrame) -> None:
    encoded, cardinalities = encode_categorical(sample_df, ["country"])
    assert cardinalities["country"] == 3
    assert any(column.startswith("country_") for column in encoded.columns)
    with pytest.raises(FeatureError, match="above the limit"):
        encode_categorical(sample_df, ["country"], max_categories=1)


def test_frequency_and_group_features(sample_df: pd.DataFrame) -> None:
    freq = add_frequency_encoding(sample_df, "country")
    assert "country_frequency" in freq.columns
    grouped = add_group_aggregate_feature(
        sample_df, ["country"], "amount", "mean", output="country_mean_amount"
    )
    assert grouped["country_mean_amount"].notna().all()


def test_apply_feature_config(sample_df: pd.DataFrame) -> None:
    result, report = apply_feature_config(
        sample_df,
        {
            "datetime": {"signup_date": ["year"]},
            "numeric": {"amount": "log1p"},
            "one_hot": ["country"],
            "frequency": ["channel"],
            "group_aggregates": [
                {"keys": ["country"], "value": "amount", "aggregation": "mean", "output": "country_avg"}
            ],
            "drop_original": ["signup_date"],
        },
    )
    assert "signup_date" not in result.columns
    assert "country_avg" in result.columns
    assert report["datetime"]["signup_date"] == ["signup_date_year"]


def test_feature_config_unknown_key() -> None:
    with pytest.raises(FeatureError):
        apply_feature_config(pd.DataFrame({"a": [1]}), {"unknown": []})
