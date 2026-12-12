"""Statistical analysis.

Every function validates its inputs, uses SciPy/Statsmodels rather than
hand-rolled approximations, and returns a JSON-safe dictionary containing the
estimate, uncertainty, effect size where appropriate, an interpretation and
the limitations of the test. Correlational results are explicitly described
as associations, never as causal effects.
"""
from __future__ import annotations

import math
from typing import Any, Iterable, Sequence

import numpy as np
import pandas as pd
from scipy import stats

from .config import ALPHA


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------
def _clean_numeric(series: Iterable[Any] | pd.Series) -> np.ndarray:
    """Coerce to float, remove NaN and ±Infinity."""
    values = pd.to_numeric(pd.Series(series), errors="coerce").to_numpy(dtype="float64")
    return values[np.isfinite(values)]


def _finite(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _round(value: Any, digits: int = 2) -> float | None:
    number = _finite(value)
    return round(number, digits) if number is not None else None


def _p_value(value: Any) -> float | None:
    return _round(value, 4)


def _interpret_p(p: float | None, alpha: float = ALPHA) -> str:
    if p is None:
        return "The test statistic is undefined for this sample."
    return (
        f"Statistically significant at alpha={alpha} (p={p:.4f})."
        if p < alpha
        else f"Not statistically significant at alpha={alpha} (p={p:.4f})."
    )


def _limitations(*items: str) -> list[str]:
    return list(items)


def _group_arrays(
    groups: Sequence[Sequence[Any] | pd.Series], names: Sequence[str] | None = None
) -> tuple[list[np.ndarray], list[str]]:
    cleaned = [_clean_numeric(group) for group in groups]
    labels = list(names) if names is not None else [f"group_{index + 1}" for index in range(len(cleaned))]
    if len(labels) != len(cleaned):
        raise ValueError("group names and groups must have equal length")
    return cleaned, labels


# ---------------------------------------------------------------------------
# Descriptive statistics and distributions
# ---------------------------------------------------------------------------
def descriptive_stats(series: pd.Series) -> dict[str, Any]:
    """Central tendency, spread, shape and percentiles of a numeric column."""
    original = pd.to_numeric(pd.Series(series), errors="coerce")
    values = _clean_numeric(original)
    if values.size == 0:
        return {}
    data = pd.Series(values)
    n = int(values.size)
    std = float(data.std(ddof=1)) if n > 1 else 0.0
    variance = float(data.var(ddof=1)) if n > 1 else 0.0
    mean = float(data.mean())
    mode_values = data.mode()
    return {
        "n": n,
        "missing_or_invalid": int(original.isna().sum()),
        "mean": round(mean, 2),
        "median": float(data.median()),
        "mode": _round(mode_values.iloc[0]) if not mode_values.empty else None,
        "min": float(data.min()),
        "max": float(data.max()),
        "range": float(data.max() - data.min()),
        "variance": round(variance, 2),
        "std": round(std, 2),
        "cv": _round(std / mean) if mean != 0 else None,
        "iqr": float(data.quantile(0.75) - data.quantile(0.25)),
        "p01": float(data.quantile(0.01)),
        "p05": float(data.quantile(0.05)),
        "p10": float(data.quantile(0.10)),
        "p25": float(data.quantile(0.25)),
        "p75": float(data.quantile(0.75)),
        "p90": float(data.quantile(0.90)),
        "p95": float(data.quantile(0.95)),
        "p99": float(data.quantile(0.99)),
        "skew": _round(data.skew(), 3) if n > 2 and std > 0 else None,
        "kurtosis": _round(data.kurtosis(), 3) if n > 3 and std > 0 else None,
        "skew_interpretation": _skew_interpretation(data, n, std),
    }


def _skew_interpretation(data: pd.Series, n: int, std: float) -> str:
    if n <= 2 or std == 0:
        return "Shape statistics are undefined for a constant or very small sample."
    skew = float(data.skew())
    if abs(skew) < 0.5:
        return "Approximately symmetric distribution."
    return "Right-skewed distribution." if skew > 0 else "Left-skewed distribution."


def confidence_interval_mean(series: pd.Series, confidence: float = 0.95) -> dict[str, Any]:
    """T-distribution confidence interval for a population mean."""
    if not 0 < confidence < 1:
        raise ValueError("confidence must be between 0 and 1")
    values = _clean_numeric(series)
    n = int(values.size)
    if n < 2:
        return {"error": "need at least 2 observations"}
    mean = float(values.mean())
    sem = float(stats.sem(values))
    if sem == 0 or not math.isfinite(sem):
        return {
            "n": n,
            "mean": round(mean, 2),
            "confidence": confidence,
            "ci_low": round(mean, 2),
            "ci_high": round(mean, 2),
            "zero_variance": True,
            "interpretation": (
                "Every observation is identical, so the interval collapses to the "
                "observed value; it does not represent population uncertainty."
            ),
            "limitations": _limitations("Degenerate sample with zero variance."),
        }
    low, high = stats.t.interval(confidence, df=n - 1, loc=mean, scale=sem)
    return {
        "n": n,
        "mean": round(mean, 2),
        "confidence": confidence,
        "ci_low": round(float(low), 2),
        "ci_high": round(float(high), 2),
        "zero_variance": False,
        "interpretation": (
            f"Under repeated sampling, a {int(confidence * 100)}% interval would "
            f"contain the true mean approximately {int(confidence * 100)}% of the time; "
            f"this interval is [{low:.2f}, {high:.2f}]."
        ),
        "limitations": _limitations(
            "Assumes independent observations; the t interval is sensitive to severe skew in small samples."
        ),
    }


def confidence_interval_proportion(
    successes: int, n: int, confidence: float = 0.95
) -> dict[str, Any]:
    """Wilson score interval for a binomial proportion."""
    if not 0 < confidence < 1:
        raise ValueError("confidence must be between 0 and 1")
    if n <= 0:
        return {"error": "n must be greater than zero"}
    if successes < 0 or successes > n:
        return {"error": "successes must be between 0 and n"}
    z = float(stats.norm.ppf(1 - (1 - confidence) / 2))
    p = successes / n
    denominator = 1 + z * z / n
    centre = (p + z * z / (2 * n)) / denominator
    margin = z * math.sqrt((p * (1 - p) + z * z / (4 * n)) / n) / denominator
    return {
        "successes": successes,
        "n": n,
        "proportion": round(p, 4),
        "confidence": confidence,
        "ci_low": round(max(0.0, centre - margin), 4),
        "ci_high": round(min(1.0, centre + margin), 4),
        "method": "Wilson score interval",
        "limitations": _limitations("Assumes independent Bernoulli trials."),
    }


def distribution_summary(series: pd.Series, bins: int = 10) -> dict[str, Any]:
    """Histogram, quantiles, shape and normality evidence for one column."""
    if bins < 2:
        raise ValueError("bins must be at least 2")
    values = _clean_numeric(series)
    if values.size == 0:
        return {"error": "column has no finite numeric values"}
    counts, edges = np.histogram(values, bins=int(bins))
    if np.all(values == values[0]):
        lower, upper = float(values[0] - 0.5), float(values[0] + 0.5)
    else:
        lower, upper = float(values.min()), float(values.max())
    result = {
        "n": int(values.size),
        "histogram": {
            "bin_edges": [float(edge) for edge in edges],
            "counts": [int(count) for count in counts],
            "range": [lower, upper],
            "bins": int(bins),
        },
        "quantiles": {
            label: float(np.quantile(values, quantile))
            for label, quantile in (("p01", 0.01), ("p25", 0.25), ("p50", 0.50), ("p75", 0.75), ("p99", 0.99))
        },
        "descriptive": descriptive_stats(pd.Series(values)),
        "normality": normality_test(pd.Series(values)),
        "limitations": _limitations(
            "The histogram depends on bin choice; use the quantiles for a bin-independent summary."
        ),
    }
    if values.size >= 200:
        result["comparison"] = {
            "note": "With large samples, formal normality tests can reject trivial deviations from normality."
        }
    return result


def normality_test(series: pd.Series) -> dict[str, Any]:
    """Shapiro-Wilk (3-5000 rows) or D'Agostino K² otherwise."""
    values = _clean_numeric(series)
    n = int(values.size)
    if n < 3:
        return {"error": "need at least 3 observations", "n": n}
    if np.all(values == values[0]):
        return {
            "n": n,
            "defined": False,
            "reason": "constant sample",
            "interpretation": "Normality is undefined for a constant sample.",
        }
    try:
        if n <= 5000:
            statistic, p = stats.shapiro(values)
            method = "Shapiro-Wilk"
        elif n >= 8:
            statistic, p = stats.normaltest(values)
            method = "D'Agostino K-squared"
        else:  # pragma: no cover - n between 5001 and 7 is impossible
            return {"error": "sample size not supported", "n": n}
    except (ValueError, TypeError) as exc:
        return {"error": f"normality test failed: {exc}", "n": n}
    p_value = _p_value(p)
    return {
        "n": n,
        "method": method,
        "statistic": _round(statistic, 4),
        "p_value": p_value,
        "defined": p_value is not None,
        "interpretation": (
            "Evidence against normality at alpha={:.2f}.".format(ALPHA)
            if p_value is not None and p_value < ALPHA
            else "No statistically significant departure from normality was detected."
        ),
        "limitations": _limitations(
            "Failure to reject normality is not proof of normality; small samples have low power."
        ),
    }


# ---------------------------------------------------------------------------
# Correlation
# ---------------------------------------------------------------------------
def _interpret_correlation(r: float, p: float) -> str:
    strength = (
        "negligible" if abs(r) < 0.1 else
        "weak" if abs(r) < 0.3 else
        "moderate" if abs(r) < 0.5 else
        "strong"
    )
    direction = "positive" if r > 0 else "negative"
    significant = "statistically significant" if p < ALPHA else "not statistically significant"
    return (
        f"{strength} {direction} association (r={r:.2f}), {significant} at alpha={ALPHA}. "
        "Correlation does not establish causation."
    )


def correlation(x: pd.Series, y: pd.Series, method: str = "pearson") -> dict[str, Any]:
    """Linear or monotonic association between two numeric columns."""
    if method not in {"pearson", "spearman"}:
        raise ValueError("method must be 'pearson' or 'spearman'")
    paired = pd.concat(
        [
            pd.to_numeric(pd.Series(x).reset_index(drop=True), errors="coerce"),
            pd.to_numeric(pd.Series(y).reset_index(drop=True), errors="coerce"),
        ],
        axis=1,
    ).replace([np.inf, -np.inf], np.nan).dropna()
    n = int(len(paired))
    if n < 3:
        return {"error": "need at least 3 paired finite observations", "n": n}
    a, b = paired.iloc[:, 0].to_numpy(dtype="float64"), paired.iloc[:, 1].to_numpy(dtype="float64")
    if np.all(a == a[0]) or np.all(b == b[0]):
        return {
            "method": method,
            "n": n,
            "r": None,
            "p_value": None,
            "defined": False,
            "significant_at_alpha": False,
            "interpretation": "Correlation is undefined because at least one variable is constant.",
            "limitations": _limitations("Zero-variance input."),
        }
    try:
        if method == "pearson":
            r, p = stats.pearsonr(a, b)
        else:
            r, p = stats.spearmanr(a, b)
    except (ValueError, TypeError) as exc:
        return {"error": f"correlation failed: {exc}", "n": n}
    r_float, p_float = float(r), float(p)
    return {
        "method": method,
        "n": n,
        "r": _round(r_float, 3),
        "p_value": _p_value(p_float),
        "defined": True,
        "significant_at_alpha": bool(p_float < ALPHA),
        "interpretation": _interpret_correlation(r_float, p_float),
        "limitations": _limitations(
            "Pearson correlation measures linear association only."
            if method == "pearson"
            else "Spearman correlation measures monotonic association only.",
            "Observational association does not imply causation.",
            "Outliers and restricted ranges can distort correlation estimates.",
        ),
    }


def pairwise_correlations(
    df: pd.DataFrame,
    columns: Sequence[str] | None = None,
    method: str = "pearson",
    *,
    max_pairs: int = 200,
) -> list[dict[str, Any]]:
    """Pairwise correlations with n, p-values and explicit definition status."""
    numeric = _numeric_frame(df, columns)
    results: list[dict[str, Any]] = []
    names = list(numeric.columns)
    for left_index, left in enumerate(names):
        for right in names[left_index + 1 :]:
            result = correlation(numeric[left], numeric[right], method=method)
            result["columns"] = [left, right]
            results.append(result)
    defined = [item for item in results if item.get("r") is not None]
    defined.sort(key=lambda item: abs(item["r"]), reverse=True)
    undefined = [item for item in results if item.get("r") is None]
    return (defined + undefined)[:max_pairs]


def correlation_matrix(
    df: pd.DataFrame,
    columns: Sequence[str] | None = None,
    method: str = "pearson",
    *,
    min_periods: int = 3,
) -> dict[str, Any]:
    """Correlation matrix plus the strongest pairwise associations."""
    if method not in {"pearson", "spearman"}:
        raise ValueError("method must be 'pearson' or 'spearman'")
    numeric = _numeric_frame(df, columns)
    matrix = numeric.corr(method=method, min_periods=min_periods)
    json_matrix = {
        str(row): {str(column): _round(value, 3) for column, value in values.items()}
        for row, values in matrix.to_dict(orient="index").items()
    }
    pairs = pairwise_correlations(numeric, method=method)
    return {
        "method": method,
        "columns": [str(column) for column in numeric.columns],
        "matrix": json_matrix,
        "strongest_pairs": pairs,
        "n_columns": int(len(numeric.columns)),
        "min_periods": min_periods,
        "limitations": _limitations(
            "Correlation matrices expose pairwise association only; they do not adjust for confounders.",
            "Pairs with insufficient overlapping observations are reported as undefined.",
        ),
    }


def _numeric_frame(df: pd.DataFrame, columns: Sequence[str] | None = None) -> pd.DataFrame:
    if columns is not None:
        missing = [column for column in columns if column not in df.columns]
        if missing:
            raise KeyError(f"unknown columns: {missing}")
        frame = df.loc[:, list(columns)]
    else:
        frame = df
    numeric = frame.apply(pd.to_numeric, errors="coerce")
    numeric = numeric.replace([np.inf, -np.inf], np.nan)
    keep = [column for column in numeric.columns if numeric[column].notna().any()]
    return numeric.loc[:, keep]


# ---------------------------------------------------------------------------
# Effect sizes
# ---------------------------------------------------------------------------
def effect_size_cohens_d(a: pd.Series, b: pd.Series, *, paired: bool = False) -> dict[str, Any]:
    """Cohen's d (independent) or dz (paired), with a plain-language scale."""
    left = _clean_numeric(a)
    right = _clean_numeric(b)
    if paired:
        if len(pd.Series(a)) != len(pd.Series(b)):
            return {"error": "paired effect size requires equal-length series"}
        paired_values = pd.concat(
            [pd.Series(a).reset_index(drop=True), pd.Series(b).reset_index(drop=True)], axis=1
        ).apply(pd.to_numeric, errors="coerce").replace([np.inf, -np.inf], np.nan).dropna()
        if len(paired_values) < 2:
            return {"error": "need at least 2 complete pairs"}
        differences = paired_values.iloc[:, 1].to_numpy() - paired_values.iloc[:, 0].to_numpy()
        std = float(np.std(differences, ddof=1))
        d = float(np.mean(differences) / std) if std > 0 else None
        kind = "Cohen's dz (paired)"
    else:
        if left.size < 2 or right.size < 2:
            return {"error": "each group needs at least 2 observations"}
        n_a, n_b = len(left), len(right)
        pooled_variance = ((n_a - 1) * np.var(left, ddof=1) + (n_b - 1) * np.var(right, ddof=1)) / (n_a + n_b - 2)
        if pooled_variance <= 0:
            return {
                "effect_size": None,
                "kind": "Cohen's d",
                "defined": False,
                "reason": "pooled variance is zero",
            }
        d = float((np.mean(right) - np.mean(left)) / math.sqrt(pooled_variance))
        kind = "Cohen's d"
    return {
        "effect_size": _round(d, 3) if d is not None else None,
        "kind": kind,
        "magnitude": _effect_magnitude(d),
        "defined": d is not None,
        "interpretation": _effect_interpretation(d),
        "limitations": _limitations("Effect-size benchmarks are conventions, not universal thresholds."),
    }


def _effect_magnitude(d: float | None) -> str | None:
    if d is None:
        return None
    magnitude = abs(d)
    if magnitude < 0.2:
        return "negligible"
    if magnitude < 0.5:
        return "small"
    if magnitude < 0.8:
        return "medium"
    return "large"


def _effect_interpretation(d: float | None) -> str:
    if d is None:
        return "Effect size is undefined because the pooled variance is zero."
    magnitude = _effect_magnitude(d) or "unknown"
    direction = "higher" if d > 0 else "lower"
    return f"The second group is {direction} by a {magnitude} standardized effect (d={d:.2f})."


def effect_size_hedges_g(a: pd.Series, b: pd.Series) -> dict[str, Any]:
    """Hedges' g, the small-sample-corrected standardized mean difference."""
    left = _clean_numeric(a)
    right = _clean_numeric(b)
    if left.size < 2 or right.size < 2:
        return {"error": "each group needs at least 2 observations"}
    n_a, n_b = len(left), len(right)
    pooled_variance = ((n_a - 1) * np.var(left, ddof=1) + (n_b - 1) * np.var(right, ddof=1)) / (n_a + n_b - 2)
    if pooled_variance <= 0:
        return {"effect_size": None, "defined": False, "reason": "pooled variance is zero"}
    d = (np.mean(right) - np.mean(left)) / math.sqrt(pooled_variance)
    correction = 1 - (3 / (4 * (n_a + n_b) - 9))
    g = float(d * correction)
    return {
        "effect_size": _round(g, 3),
        "kind": "Hedges' g",
        "correction": _round(correction, 4),
        "magnitude": _effect_magnitude(g),
        "defined": True,
        "interpretation": _effect_interpretation(g),
    }


def eta_squared(groups: Sequence[Sequence[Any] | pd.Series]) -> float | None:
    """Eta-squared effect size for a one-way ANOVA."""
    cleaned = [_clean_numeric(group) for group in groups]
    cleaned = [group for group in cleaned if group.size]
    if len(cleaned) < 2:
        return None
    grand_mean = float(np.concatenate(cleaned).mean())
    total_ss = sum(float(((group - grand_mean) ** 2).sum()) for group in cleaned)
    if total_ss <= 0:
        return None
    between_ss = sum(len(group) * (float(group.mean()) - grand_mean) ** 2 for group in cleaned)
    return float(between_ss / total_ss)


def cramers_v(observed: pd.DataFrame | np.ndarray) -> float | None:
    """Bias-corrected Cramér's V for a contingency table."""
    table = np.asarray(observed, dtype="float64")
    if table.ndim != 2 or min(table.shape) < 2 or np.any(table < 0) or table.sum() <= 0:
        return None
    chi2, _, _, _ = stats.chi2_contingency(table)
    n = table.sum()
    phi2 = chi2 / n
    r, k = table.shape
    phi2corr = max(0.0, phi2 - ((k - 1) * (r - 1)) / (n - 1)) if n > 1 else 0.0
    r_corr = r - ((r - 1) ** 2) / (n - 1) if n > 1 else r
    k_corr = k - ((k - 1) ** 2) / (n - 1) if n > 1 else k
    denominator = min(k_corr - 1, r_corr - 1)
    if denominator <= 0:
        return None
    return float(math.sqrt(phi2corr / denominator))


# ---------------------------------------------------------------------------
# Hypothesis tests
# ---------------------------------------------------------------------------
def _mean_difference_ci(
    mean_a: float, mean_b: float, var_a: float, var_b: float, n_a: int, n_b: int, confidence: float
) -> tuple[float, float, float | None]:
    difference = mean_b - mean_a
    se = math.sqrt(var_a / n_a + var_b / n_b)
    if se == 0 or not math.isfinite(se):
        return difference, difference, None
    numerator = (var_a / n_a + var_b / n_b) ** 2
    denominator = (var_a / n_a) ** 2 / max(n_a - 1, 1) + (var_b / n_b) ** 2 / max(n_b - 1, 1)
    df = numerator / denominator if denominator > 0 else max(n_a + n_b - 2, 1)
    critical = float(stats.t.ppf(1 - (1 - confidence) / 2, df))
    return difference - critical * se, difference + critical * se, df


def two_sample_ttest(
    a: pd.Series, b: pd.Series, equal_var: bool = False, confidence: float = 0.95
) -> dict[str, Any]:
    """Independent two-sample t-test (Welch's by default)."""
    if not 0 < confidence < 1:
        raise ValueError("confidence must be between 0 and 1")
    left, right = _clean_numeric(a), _clean_numeric(b)
    n_a, n_b = len(left), len(right)
    if n_a < 2 or n_b < 2:
        return {"error": "each group needs at least 2 observations"}
    mean_a, mean_b = float(left.mean()), float(right.mean())
    var_a, var_b = float(np.var(left, ddof=1)), float(np.var(right, ddof=1))
    ci_low, ci_high, df_used = _mean_difference_ci(mean_a, mean_b, var_a, var_b, n_a, n_b, confidence)
    effect = effect_size_cohens_d(pd.Series(left), pd.Series(right))
    base = {
        "test": "Welch's t-test" if not equal_var else "Student's t-test",
        "n_a": n_a,
        "n_b": n_b,
        "mean_a": round(mean_a, 2),
        "mean_b": round(mean_b, 2),
        "mean_difference": round(mean_b - mean_a, 4),
        "confidence": confidence,
        "ci_low": _round(ci_low, 4),
        "ci_high": _round(ci_high, 4),
        "degrees_of_freedom": _round(df_used, 3),
        "effect_size": effect,
        "limitations": _limitations(
            "The test compares means; it is sensitive to outliers and assumes independent observations.",
            "Welch's test does not assume equal variances but still assumes approximately normal sampling distributions for small n.",
        ),
    }
    if var_a == 0 and var_b == 0:
        if mean_a == mean_b:
            return {
                **base,
                "t_statistic": None,
                "p_value": None,
                "defined": False,
                "significant_at_alpha": False,
                "interpretation": "Both groups are constant at the same value; the test is undefined.",
            }
        return {
            **base,
            "t_statistic": None,
            "p_value": 0.0,
            "defined": True,
            "significant_at_alpha": True,
            "interpretation": (
                "Both groups are constant with different means; the difference is deterministic "
                "in this sample, so the p-value is degenerate."
            ),
        }
    try:
        t_stat, p = stats.ttest_ind(left, right, equal_var=equal_var)
    except (ValueError, TypeError) as exc:
        return {"error": f"t-test failed: {exc}", **base}
    p_value = _p_value(p)
    return {
        **base,
        "t_statistic": _round(t_stat, 3),
        "p_value": p_value,
        "defined": p_value is not None,
        "significant_at_alpha": bool(p_value is not None and p_value < ALPHA),
        "interpretation": (
            f"The difference in means ({mean_a:.2f} vs {mean_b:.2f}) is "
            f"{'statistically significant' if p_value is not None and p_value < ALPHA else 'not statistically significant'} "
            f"at alpha={ALPHA} (p={p_value if p_value is not None else 'undefined'})."
        ),
    }


def one_sample_ttest(
    series: pd.Series, popmean: float = 0.0, alternative: str = "two-sided"
) -> dict[str, Any]:
    """One-sample t-test of a column mean against a hypothesised value."""
    if alternative not in {"two-sided", "greater", "less"}:
        raise ValueError("alternative must be 'two-sided', 'greater' or 'less'")
    if not math.isfinite(float(popmean)):
        raise ValueError("popmean must be finite")
    values = _clean_numeric(series)
    n = int(values.size)
    if n < 2:
        return {"error": "need at least 2 observations"}
    mean, std = float(values.mean()), float(np.std(values, ddof=1))
    if std == 0:
        return {
            "test": "one-sample t-test",
            "n": n,
            "mean": round(mean, 2),
            "population_mean": float(popmean),
            "defined": False,
            "p_value": None,
            "interpretation": "The sample is constant; the t statistic is undefined.",
        }
    t_stat, p = stats.ttest_1samp(values, popmean, alternative=alternative)
    effect = _round((mean - popmean) / std, 3)
    return {
        "test": "one-sample t-test",
        "alternative": alternative,
        "n": n,
        "mean": round(mean, 2),
        "population_mean": float(popmean),
        "t_statistic": _round(t_stat, 3),
        "p_value": _p_value(p),
        "effect_size": {
            "value": effect,
            "kind": "Cohen's d",
            "magnitude": _effect_magnitude(effect),
        },
        "defined": True,
        "significant_at_alpha": bool(p < ALPHA),
        "interpretation": f"Sample mean ({mean:.2f}) vs hypothesised mean ({popmean:.2f}): "
        + _interpret_p(float(p)),
        "limitations": _limitations("Assumes independent observations and approximate normality for small n."),
    }


def paired_ttest(a: pd.Series, b: pd.Series, confidence: float = 0.95) -> dict[str, Any]:
    """Paired t-test with row-aligned pairs and complete-case handling."""
    if not 0 < confidence < 1:
        raise ValueError("confidence must be between 0 and 1")
    if len(pd.Series(a)) != len(pd.Series(b)):
        return {"error": "paired t-test requires equal-length series"}
    paired = pd.concat(
        [
            pd.to_numeric(pd.Series(a).reset_index(drop=True), errors="coerce"),
            pd.to_numeric(pd.Series(b).reset_index(drop=True), errors="coerce"),
        ],
        axis=1,
    ).replace([np.inf, -np.inf], np.nan).dropna()
    n = int(len(paired))
    if n < 2:
        return {"error": "need at least 2 complete pairs"}
    left = paired.iloc[:, 0].to_numpy(dtype="float64")
    right = paired.iloc[:, 1].to_numpy(dtype="float64")
    differences = right - left
    if np.all(differences == differences[0]):
        return {
            "test": "paired t-test",
            "n_pairs": n,
            "defined": False,
            "mean_difference": round(float(differences.mean()), 4),
            "p_value": None,
            "interpretation": "All paired differences are identical; the test is undefined.",
        }
    t_stat, p = stats.ttest_rel(left, right)
    std_diff = float(np.std(differences, ddof=1))
    margin = float(stats.t.ppf(1 - (1 - confidence) / 2, n - 1)) * std_diff / math.sqrt(n)
    mean_diff = float(differences.mean())
    effect = effect_size_cohens_d(pd.Series(left), pd.Series(right), paired=True)
    return {
        "test": "paired t-test",
        "n_pairs": n,
        "mean_a": round(float(left.mean()), 2),
        "mean_b": round(float(right.mean()), 2),
        "mean_difference": round(mean_diff, 4),
        "ci_low": _round(mean_diff - margin, 4),
        "ci_high": _round(mean_diff + margin, 4),
        "confidence": confidence,
        "t_statistic": _round(t_stat, 3),
        "p_value": _p_value(p),
        "effect_size": effect,
        "defined": True,
        "significant_at_alpha": bool(p < ALPHA),
        "interpretation": f"Mean paired difference ({mean_diff:+.2f}) is "
        + ("statistically significant" if p < ALPHA else "not statistically significant")
        + f" at alpha={ALPHA} (p={float(p):.4f}).",
        "limitations": _limitations(
            "Requires paired observations and independent pairs; incomplete pairs are dropped."
        ),
    }


def one_way_anova(
    groups: Sequence[Sequence[Any] | pd.Series],
    group_names: Sequence[str] | None = None,
) -> dict[str, Any]:
    """One-way ANOVA for differences in group means."""
    cleaned, labels = _group_arrays(groups, group_names)
    if len(cleaned) < 2:
        return {"error": "ANOVA requires at least two groups"}
    if any(group.size < 2 for group in cleaned):
        return {"error": "every group needs at least 2 observations"}
    all_values = np.concatenate(cleaned)
    if np.var(all_values, ddof=1) == 0:
        return {
            "test": "one-way ANOVA",
            "defined": False,
            "p_value": None,
            "interpretation": "All observations are constant; ANOVA is undefined.",
        }
    f_stat, p = stats.f_oneway(*cleaned)
    eta = eta_squared(cleaned)
    return {
        "test": "one-way ANOVA",
        "groups": [
            {"name": name, "n": int(group.size), "mean": round(float(group.mean()), 2)}
            for name, group in zip(labels, cleaned)
        ],
        "f_statistic": _round(f_stat, 3),
        "p_value": _p_value(p),
        "eta_squared": _round(eta, 4) if eta is not None else None,
        "effect_size": {
            "kind": "eta-squared",
            "value": _round(eta, 4) if eta is not None else None,
            "magnitude": _eta_magnitude(eta),
        },
        "defined": True,
        "significant_at_alpha": bool(p < ALPHA),
        "interpretation": (
            "Group means differ statistically significantly at alpha={:.2f} (p={:.4f}); "
            "this does not identify which groups differ.".format(ALPHA, float(p))
            if p < ALPHA
            else f"No statistically significant difference in group means at alpha={ALPHA} (p={float(p):.4f})."
        ),
        "limitations": _limitations(
            "Assumes independent groups, approximately normal residuals and similar variances.",
            "A significant omnibus test does not locate pairwise differences.",
        ),
    }


def _eta_magnitude(eta: float | None) -> str | None:
    if eta is None:
        return None
    if eta < 0.01:
        return "negligible"
    if eta < 0.06:
        return "small"
    if eta < 0.14:
        return "medium"
    return "large"


def kruskal_wallis_test(
    groups: Sequence[Sequence[Any] | pd.Series],
    group_names: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Non-parametric alternative to one-way ANOVA."""
    cleaned, labels = _group_arrays(groups, group_names)
    cleaned = [group for group in cleaned if group.size]
    labels = [label for label, group in zip(labels, cleaned)]
    if len(cleaned) < 2 or any(group.size < 2 for group in cleaned):
        return {"error": "Kruskal-Wallis requires at least two groups with 2+ observations"}
    statistic, p = stats.kruskal(*cleaned)
    n = sum(len(group) for group in cleaned)
    epsilon_squared = (float(statistic) - len(cleaned) + 1) / (n - len(cleaned)) if n > len(cleaned) else None
    return {
        "test": "Kruskal-Wallis H",
        "groups": [
            {"name": name, "n": int(group.size), "median": float(np.median(group))}
            for name, group in zip(labels, cleaned)
        ],
        "h_statistic": _round(statistic, 3),
        "p_value": _p_value(p),
        "epsilon_squared": _round(epsilon_squared, 4) if epsilon_squared is not None else None,
        "defined": True,
        "significant_at_alpha": bool(p < ALPHA),
        "interpretation": (
            f"At least one group distribution differs at alpha={ALPHA} (p={float(p):.4f})."
            if p < ALPHA
            else f"No statistically significant distribution difference at alpha={ALPHA} (p={float(p):.4f})."
        ),
        "limitations": _limitations("Tests distribution differences, not specifically medians or means."),
    }


def anova_by_group(df: pd.DataFrame, value_column: str, group_column: str) -> dict[str, Any]:
    """Run one-way ANOVA for a numeric column across a categorical column."""
    for column in (value_column, group_column):
        if column not in df.columns:
            return {"error": f"column '{column}' not found"}
    working = df[[value_column, group_column]].copy()
    working[value_column] = pd.to_numeric(working[value_column], errors="coerce")
    working = working.replace([np.inf, -np.inf], np.nan).dropna()
    if working.empty:
        return {"error": "no complete observations"}
    groups = [group[value_column] for _, group in working.groupby(group_column, observed=True)]
    names = [str(name) for name, _ in working.groupby(group_column, observed=True)]
    result = one_way_anova(groups, names)
    result["value_column"] = value_column
    result["group_column"] = group_column
    return result


def compare_groups(
    df: pd.DataFrame,
    value_column: str,
    group_column: str,
    method: str = "anova",
) -> dict[str, Any]:
    """Group descriptive statistics plus an ANOVA or Kruskal-Wallis test."""
    if method not in {"anova", "kruskal"}:
        raise ValueError("method must be 'anova' or 'kruskal'")
    for column in (value_column, group_column):
        if column not in df.columns:
            return {"error": f"column '{column}' not found"}
    working = df[[value_column, group_column]].copy()
    working[value_column] = pd.to_numeric(working[value_column], errors="coerce")
    working = working.replace([np.inf, -np.inf], np.nan).dropna()
    if working.empty:
        return {"error": "no complete observations"}
    summaries: list[dict[str, Any]] = []
    groups: list[pd.Series] = []
    names: list[str] = []
    for name, group in working.groupby(group_column, observed=True):
        values = group[value_column]
        names.append(str(name))
        groups.append(values)
        summaries.append(
            {
                "group": str(name),
                "n": int(len(values)),
                "mean": round(float(values.mean()), 2),
                "median": float(values.median()),
                "std": round(float(values.std(ddof=1)), 2) if len(values) > 1 else 0.0,
            }
        )
    test = one_way_anova(groups, names) if method == "anova" else kruskal_wallis_test(groups, names)
    return {
        "value_column": value_column,
        "group_column": group_column,
        "groups": summaries,
        "test": test,
        "limitations": _limitations(
            "Group comparisons are observational; they do not identify causal effects."
        ),
    }


# ---------------------------------------------------------------------------
# Categorical tests
# ---------------------------------------------------------------------------
def chi_square_test(observed: pd.DataFrame | np.ndarray) -> dict[str, Any]:
    """Chi-square test of independence for a contingency table."""
    try:
        table = np.asarray(observed, dtype="float64")
    except (TypeError, ValueError):
        return {"error": "observed must be a numeric 2-D table"}
    if table.ndim != 2 or min(table.shape) < 2:
        return {"error": "observed must be a 2-D table with at least 2 rows and 2 columns"}
    if np.any(~np.isfinite(table)) or np.any(table < 0) or table.sum() <= 0:
        return {"error": "observed must contain finite, non-negative counts with a positive total"}
    if np.any(table.sum(axis=1) == 0) or np.any(table.sum(axis=0) == 0):
        return {"error": "observed contains an empty row or column"}
    try:
        chi2, p, dof, expected = stats.chi2_contingency(table)
    except ValueError as exc:
        return {"error": f"chi-square test failed: {exc}"}
    minimum_expected = float(expected.min())
    return {
        "test": "chi-square test of independence",
        "chi2_statistic": _round(chi2, 3),
        "degrees_of_freedom": int(dof),
        "p_value": _p_value(p),
        "effect_size": {
            "kind": "Cramer's V",
            "value": _round(cramers_v(table), 4),
        },
        "minimum_expected_count": round(minimum_expected, 3),
        "assumption_warnings": (
            ["Expected counts below 5 are present; the chi-square approximation may be unreliable."]
            if minimum_expected < 5
            else []
        ),
        "defined": True,
        "significant_at_alpha": bool(p < ALPHA),
        "interpretation": (
            f"The variables are {'associated' if p < ALPHA else 'not shown to be associated'} "
            f"at alpha={ALPHA} (p={float(p):.4f}). Association does not establish causation."
        ),
        "limitations": _limitations(
            "Requires independent observations and expected counts of roughly 5 or more.",
            "A significant result does not measure the strength or practical importance of association.",
        ),
    }


def chi_square_association(
    df: pd.DataFrame, column_a: str, column_b: str
) -> dict[str, Any]:
    """Build a crosstab from two categorical columns and test association."""
    for column in (column_a, column_b):
        if column not in df.columns:
            return {"error": f"column '{column}' not found"}
    crosstab = pd.crosstab(df[column_a], df[column_b], dropna=True)
    if crosstab.shape[0] < 2 or crosstab.shape[1] < 2:
        return {"error": "each variable needs at least two observed categories"}
    result = chi_square_test(crosstab)
    result["column_a"] = column_a
    result["column_b"] = column_b
    result["table_shape"] = list(crosstab.shape)
    return result


def two_proportion_ztest(
    successes_a: int, n_a: int, successes_b: int, n_b: int
) -> dict[str, Any]:
    """Two-proportion z-test with pooled variance under the null hypothesis."""
    for name, value in (("n_a", n_a), ("n_b", n_b), ("successes_a", successes_a), ("successes_b", successes_b)):
        if not isinstance(value, (int, np.integer)) or isinstance(value, bool):
            return {"error": f"{name} must be an integer"}
    if n_a <= 0 or n_b <= 0:
        return {"error": "group size must be > 0"}
    if not 0 <= successes_a <= n_a or not 0 <= successes_b <= n_b:
        return {"error": "successes must be between 0 and the group size"}
    p_a, p_b = successes_a / n_a, successes_b / n_b
    p_pool = (successes_a + successes_b) / (n_a + n_b)
    se = math.sqrt(p_pool * (1 - p_pool) * (1 / n_a + 1 / n_b))
    difference = p_b - p_a
    base = {
        "test": "two-proportion z-test",
        "successes_a": successes_a,
        "successes_b": successes_b,
        "n_a": n_a,
        "n_b": n_b,
        "rate_a": round(p_a, 4),
        "rate_b": round(p_b, 4),
        "absolute_difference": round(difference, 4),
    }
    if se == 0:
        return {
            **base,
            "defined": False,
            "p_value": None,
            "significant_at_alpha": False,
            "interpretation": "Both groups have degenerate identical proportions; the z-test is undefined.",
        }
    z = difference / se
    p_value = float(2 * (1 - stats.norm.cdf(abs(z))))
    se_diff = math.sqrt(p_a * (1 - p_a) / n_a + p_b * (1 - p_b) / n_b)
    critical = 1.96
    ci_low, ci_high = difference - critical * se_diff, difference + critical * se_diff
    relative_uplift = (difference / p_a) if p_a > 0 else None
    h = 2 * math.asin(math.sqrt(max(0.0, min(1.0, p_b)))) - 2 * math.asin(math.sqrt(max(0.0, min(1.0, p_a))))
    return {
        **base,
        "relative_uplift_pct": round(relative_uplift * 100, 2) if relative_uplift is not None else None,
        "ci_95_low": round(float(ci_low), 4),
        "ci_95_high": round(float(ci_high), 4),
        "z_statistic": round(float(z), 3),
        "p_value": _p_value(p_value),
        "effect_size": {
            "kind": "Cohen's h",
            "value": _round(h, 4),
            "magnitude": _effect_magnitude(h),
        },
        "defined": True,
        "significant_at_alpha": bool(p_value < ALPHA),
        "interpretation": (
            f"Rate B ({p_b:.2%}) vs rate A ({p_a:.2%}): absolute difference "
            f"{difference:+.2%} (95% CI [{ci_low:+.2%}, {ci_high:+.2%}]). This is "
            f"{'statistically significant' if p_value < ALPHA else 'not statistically significant'} "
            f"at alpha={ALPHA} (p={p_value:.4f})."
        ),
        "limitations": _limitations(
            "Requires independent observations and sufficiently large expected counts in both groups."
        ),
    }


# ---------------------------------------------------------------------------
# Multiple testing and regression
# ---------------------------------------------------------------------------
def adjust_pvalues(pvalues: Sequence[float], method: str = "holm") -> dict[str, Any]:
    """Adjust p-values for multiple comparisons using Statsmodels."""
    values = np.asarray(list(pvalues), dtype="float64")
    if values.size == 0:
        return {"error": "pvalues cannot be empty"}
    if np.any(~np.isfinite(values)) or np.any(values < 0) or np.any(values > 1):
        return {"error": "p-values must be finite and between 0 and 1"}
    allowed = {"holm", "bonferroni", "fdr_bh", "fdr_by", "sidak", "holm-sidak"}
    if method not in allowed:
        raise ValueError(f"method must be one of {sorted(allowed)}")
    from statsmodels.stats.multitest import multipletests

    rejected, adjusted, _, _ = multipletests(values, alpha=ALPHA, method=method)
    return {
        "method": method,
        "alpha": ALPHA,
        "raw": [round(float(value), 6) for value in values],
        "adjusted": [round(float(value), 6) for value in adjusted],
        "rejected": [bool(value) for value in rejected],
        "n_tests": int(values.size),
        "limitations": _limitations(
            "Correction methods control different error rates; the choice must be stated before analysis."
        ),
    }


def linear_regression(
    df: pd.DataFrame,
    target: str,
    predictors: Sequence[str],
    *,
    add_constant: bool = True,
) -> dict[str, Any]:
    """OLS regression via Statsmodels, with explicit observational caveats."""
    columns = [target, *predictors]
    missing = [column for column in columns if column not in df.columns]
    if missing:
        return {"error": f"unknown columns: {missing}"}
    if not predictors:
        return {"error": "at least one predictor is required"}
    working = df.loc[:, columns].apply(pd.to_numeric, errors="coerce")
    working = working.replace([np.inf, -np.inf], np.nan).dropna()
    if len(working) <= len(predictors) + 1:
        return {"error": "insufficient complete observations for the requested model"}
    from statsmodels.api import OLS, add_constant as sm_add_constant

    features = working.loc[:, list(predictors)]
    if add_constant:
        features = sm_add_constant(features, has_constant="add")
    try:
        model = OLS(working[target], features).fit()
    except (ValueError, TypeError, np.linalg.LinAlgError) as exc:
        return {"error": f"regression failed: {exc}"}
    coefficients = []
    for name, value in model.params.items():
        coefficients.append(
            {
                "term": str(name),
                "coefficient": _round(value, 6),
                "std_error": _round(model.bse.get(name), 6),
                "t_statistic": _round(model.tvalues.get(name), 3),
                "p_value": _p_value(model.pvalues.get(name)),
                "ci_low": _round(model.conf_int().loc[name].iloc[0], 6),
                "ci_high": _round(model.conf_int().loc[name].iloc[1], 6),
            }
        )
    return {
        "n": int(model.nobs),
        "target": target,
        "predictors": list(predictors),
        "coefficients": coefficients,
        "r_squared": _round(model.rsquared, 4),
        "adjusted_r_squared": _round(model.rsquared_adj, 4),
        "f_statistic": _round(model.fvalue, 3),
        "f_p_value": _p_value(model.f_pvalue),
        "aic": _round(model.aic, 3),
        "bic": _round(model.bic, 3),
        "limitations": _limitations(
            "OLS estimates association under model assumptions; it does not establish causality.",
            "Multicollinearity, omitted variables, outliers and non-constant variance can bias interpretation.",
        ),
    }
