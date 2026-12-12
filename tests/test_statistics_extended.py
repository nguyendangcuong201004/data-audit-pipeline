from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pytest

from src import statistics as stats_mod
from src.serialization import dumps_json


def test_descriptive_stats_extended_keys() -> None:
    result = stats_mod.descriptive_stats(pd.Series([1, 2, 3, 4, 100]))
    for key in ("mode", "range", "kurtosis", "p01", "p95", "p99", "cv", "iqr"):
        assert key in result
    assert result["mean"] == 22.0


def test_confidence_interval_constant_sample() -> None:
    result = stats_mod.confidence_interval_mean(pd.Series([5, 5, 5]))
    assert result["zero_variance"] is True
    assert result["ci_low"] == result["ci_high"] == 5.0


def test_correlation_constant_is_undefined_not_crash() -> None:
    result = stats_mod.correlation(pd.Series([1, 2, 3]), pd.Series([5, 5, 5]))
    assert result["defined"] is False
    assert result["r"] is None


def test_one_sample_ttest() -> None:
    result = stats_mod.one_sample_ttest(pd.Series([1, 2, 3, 4, 5, 6]), popmean=3)
    assert result["defined"] is True
    assert result["effect_size"]["kind"] == "Cohen's d"
    assert "limitations" in result


def test_paired_ttest_and_alignment() -> None:
    result = stats_mod.paired_ttest(pd.Series([1, 2, 3]), pd.Series([2, 4, 6]))
    assert result["n_pairs"] == 3
    assert result["mean_difference"] == 2.0
    assert result["defined"] is True
    mismatch = stats_mod.paired_ttest(pd.Series([1, 2]), pd.Series([1, 2, 3]))
    assert "error" in mismatch


def test_anova_and_kruskal() -> None:
    groups = [pd.Series([1, 2, 3]), pd.Series([10, 11, 12]), pd.Series([20, 21, 22])]
    anova = stats_mod.one_way_anova(groups, ["a", "b", "c"])
    assert anova["significant_at_alpha"] is True
    assert anova["eta_squared"] > 0.5
    kruskal = stats_mod.kruskal_wallis_test(groups)
    assert kruskal["defined"] is True


def test_anova_requires_two_groups() -> None:
    assert "error" in stats_mod.one_way_anova([pd.Series([1, 2])])


def test_correlation_matrix_and_pairwise() -> None:
    df = pd.DataFrame({"a": [1, 2, 3, 4], "b": [2, 4, 6, 8], "c": [8, 6, 4, 2]})
    matrix = stats_mod.correlation_matrix(df)
    assert matrix["matrix"]["a"]["b"] == 1.0
    assert matrix["strongest_pairs"][0]["columns"] == ["a", "b"] or abs(matrix["strongest_pairs"][0]["r"]) == 1.0


def test_distribution_and_normality() -> None:
    summary = stats_mod.distribution_summary(pd.Series(range(20)))
    assert len(summary["histogram"]["counts"]) == 10
    assert summary["normality"]["method"] in {"Shapiro-Wilk", "D'Agostino K-squared"}


def test_effect_sizes() -> None:
    a, b = pd.Series([1, 2, 3]), pd.Series([4, 5, 6])
    d = stats_mod.effect_size_cohens_d(a, b)
    g = stats_mod.effect_size_hedges_g(a, b)
    assert d["defined"] is True and d["magnitude"] == "large"
    assert g["kind"] == "Hedges' g"


def test_cramers_v() -> None:
    value = stats_mod.cramers_v(pd.DataFrame([[50, 30], [20, 60]]))
    assert value is not None and 0 <= value <= 1


def test_adjust_pvalues() -> None:
    result = stats_mod.adjust_pvalues([0.01, 0.04, 0.03], method="holm")
    assert result["n_tests"] == 3
    assert all(adjusted >= raw for adjusted, raw in zip(result["adjusted"], result["raw"]))


def test_linear_regression() -> None:
    df = pd.DataFrame({"y": [1, 2, 3, 4, 5, 6], "x": [2, 3, 5, 7, 11, 13]})
    result = stats_mod.linear_regression(df, "y", ["x"])
    assert result["n"] == 6
    assert result["r_squared"] > 0.9
    assert "causality" in " ".join(result["limitations"])


def test_invalid_proportion_counts() -> None:
    assert "error" in stats_mod.two_proportion_ztest(15, 10, 2, 10)
    assert "error" in stats_mod.two_proportion_ztest(-1, 10, 2, 10)


def test_degenerate_proportion_is_undefined() -> None:
    result = stats_mod.two_proportion_ztest(0, 10, 0, 10)
    assert result["defined"] is False
    assert result["p_value"] is None


def test_all_results_strict_json() -> None:
    results = [
        stats_mod.descriptive_stats(pd.Series([1, 2, 3])),
        stats_mod.confidence_interval_mean(pd.Series([1, 2, 3])),
        stats_mod.two_sample_ttest(pd.Series([1, 2]), pd.Series([1, 2])),
        stats_mod.one_way_anova([pd.Series([1, 2]), pd.Series([3, 4])]),
    ]
    for result in results:
        payload = dumps_json(result)
        json.loads(payload)
        assert "NaN" not in payload and "Infinity" not in payload
