"""Deterministic, rule-based insights generated from EDA evidence.

No LLM is involved. Every insight carries the metric, threshold and columns
that triggered it, so a reviewer can reproduce the rule.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

from .config import ALPHA


@dataclass(frozen=True)
class InsightConfig:
    high_missing_pct: float = 20.0
    severe_missing_pct: float = 50.0
    dominant_category_share_pct: float = 80.0
    strong_correlation: float = 0.7
    high_skew_abs: float = 1.0
    outlier_pct: float = 5.0
    group_effect_eta_squared: float = 0.06
    high_cardinality_ratio: float = 0.9

    def to_dict(self) -> dict[str, Any]:
        return {
            "high_missing_pct": self.high_missing_pct,
            "severe_missing_pct": self.severe_missing_pct,
            "dominant_category_share_pct": self.dominant_category_share_pct,
            "strong_correlation": self.strong_correlation,
            "high_skew_abs": self.high_skew_abs,
            "outlier_pct": self.outlier_pct,
            "group_effect_eta_squared": self.group_effect_eta_squared,
            "high_cardinality_ratio": self.high_cardinality_ratio,
        }


_SEVERITY_ORDER = {"high": 0, "medium": 1, "low": 2, "info": 3}


def _insight(
    identifier: str,
    severity: str,
    category: str,
    title: str,
    detail: str,
    evidence: Mapping[str, Any],
    columns: list[str],
    recommendation: str,
) -> dict[str, Any]:
    return {
        "id": identifier,
        "severity": severity,
        "category": category,
        "title": title,
        "detail": detail,
        "evidence": dict(evidence),
        "columns": columns,
        "recommendation": recommendation,
        "limitations": "Rule-based observation from this dataset; validate before acting on it.",
    }


def generate_insights(
    eda_result: Mapping[str, Any], config: InsightConfig | None = None
) -> list[dict[str, Any]]:
    """Derive deterministic insights from an EDA result dictionary."""
    cfg = config or InsightConfig()
    insights: list[dict[str, Any]] = []

    overview = eda_result.get("overview", {})
    duplicate_pct = float(overview.get("duplicate_pct") or 0.0)
    if duplicate_pct > 0:
        insights.append(
            _insight(
                "duplicate_rows",
                "medium" if duplicate_pct >= 1 else "low",
                "quality",
                "Duplicate rows detected",
                f"{overview.get('duplicate_rows', 0)} row(s) are exact duplicates "
                f"({duplicate_pct:.2f}% of the dataset).",
                {"duplicate_rows": overview.get("duplicate_rows"), "duplicate_pct": duplicate_pct},
                [],
                "Decide whether duplicates are legitimate repeated events or data-entry errors before aggregating.",
            )
        )

    missing = eda_result.get("missing_values", {})
    for column, payload in missing.get("columns", {}).items():
        pct = float(payload.get("missing_pct") or 0.0)
        if pct < cfg.high_missing_pct:
            continue
        severity = "high" if pct >= cfg.severe_missing_pct else "medium"
        insights.append(
            _insight(
                f"missing_{column}",
                severity,
                "quality",
                f"High missingness in {column}",
                f"{payload.get('missing_count', 0)} value(s) are missing ({pct:.2f}% of rows).",
                {"missing_count": payload.get("missing_count"), "missing_pct": pct},
                [column],
                "Understand why values are missing before choosing imputation, exclusion or a separate category.",
            )
        )

    univariate = eda_result.get("univariate", {})
    for column, profile in univariate.items():
        semantic = profile.get("semantic_type")
        if semantic == "numeric":
            stats = profile.get("stats") or {}
            skew = stats.get("skew")
            if skew is not None and abs(float(skew)) >= cfg.high_skew_abs:
                insights.append(
                    _insight(
                        f"skew_{column}",
                        "info",
                        "distribution",
                        f"Skewed distribution in {column}",
                        f"Skewness is {float(skew):.2f}; the mean may not represent a typical value.",
                        {"skew": skew, "mean": stats.get("mean"), "median": stats.get("median")},
                        [column],
                        "Consider median-based summaries, a log transform, or analysing subgroups separately.",
                    )
                )
            outliers = profile.get("outliers") or {}
            outlier_pct = float(outliers.get("flagged_pct") or 0.0)
            if outlier_pct >= cfg.outlier_pct:
                insights.append(
                    _insight(
                        f"outliers_{column}",
                        "medium" if outlier_pct >= 10 else "info",
                        "outliers",
                        f"Outliers in {column}",
                        f"{outliers.get('rows_flagged', 0)} row(s) ({outlier_pct:.2f}%) are flagged by "
                        "the configured IQR/z-score rules.",
                        {
                            "rows_flagged": outliers.get("rows_flagged"),
                            "flagged_pct": outlier_pct,
                            "methods": outliers.get("methods_used"),
                        },
                        [column],
                        "Inspect flagged records for data-entry errors or genuine rare events; do not delete automatically.",
                    )
                )
        if semantic in {"categorical", "text"}:
            top_share = (profile.get("stats") or {}).get("top_share_pct") or {}
            if top_share:
                top_value, share = max(top_share.items(), key=lambda item: item[1])
                if float(share) >= cfg.dominant_category_share_pct:
                    insights.append(
                        _insight(
                            f"dominant_category_{column}",
                            "info",
                            "distribution",
                            f"Dominant category in {column}",
                            f"Category {top_value!r} accounts for {float(share):.2f}% of non-null rows.",
                            {"category": top_value, "share_pct": share},
                            [column],
                            "Check whether the category definition or collection process is biased toward one value.",
                        )
                    )
            unique = profile.get("unique_count") or 0
            present = profile.get("present_count") or 0
            if present and unique / present >= cfg.high_cardinality_ratio and unique > 20:
                insights.append(
                    _insight(
                        f"high_cardinality_{column}",
                        "info",
                        "features",
                        f"High cardinality in {column}",
                        f"{unique} distinct values across {present} non-null rows; one-hot encoding may be inappropriate.",
                        {"unique_count": unique, "present_count": present},
                        [column],
                        "Use frequency/target encoding, grouping rare categories, or treat the column as an identifier.",
                    )
                )

    bivariate = eda_result.get("bivariate", {})
    for pair in bivariate.get("strongest_correlations", []):
        if pair.get("r") is None:
            continue
        r = float(pair["r"])
        if abs(r) < cfg.strong_correlation:
            continue
        columns = pair.get("columns", [])
        insights.append(
            _insight(
                "correlation_" + "_".join(columns),
                "info",
                "relationship",
                "Strong association detected",
                f"{columns[0]} and {columns[1]} have a {pair.get('method', 'pearson')} "
                f"correlation of {r:.2f} across {pair.get('n')} observations.",
                {"r": r, "p_value": pair.get("p_value"), "n": pair.get("n")},
                list(columns),
                "Investigate confounders and temporal ordering; correlation does not establish causation.",
            )
        )
    for group in bivariate.get("group_comparisons", []):
        test = group.get("test") or {}
        p_value = test.get("p_value")
        eta = (test.get("effect_size") or {}).get("value")
        if p_value is None or float(p_value) >= ALPHA:
            continue
        if eta is None or float(eta) < cfg.group_effect_eta_squared:
            continue
        insights.append(
            _insight(
                f"group_difference_{group.get('value_column')}_{group.get('group_column')}",
                "info",
                "relationship",
                "Group differences detected",
                f"{group.get('value_column')} differs across {group.get('group_column')} "
                f"(ANOVA p={float(p_value):.4f}, eta-squared={float(eta):.3f}).",
                {"p_value": p_value, "eta_squared": eta},
                [str(group.get("value_column")), str(group.get("group_column"))],
                "Inspect group sample sizes and distributions; the omnibus test does not identify which pairs differ.",
            )
        )
    for trend in bivariate.get("time_trends", []):
        correlation = trend.get("correlation") or {}
        r = correlation.get("r")
        if r is None or abs(float(r)) < cfg.strong_correlation:
            continue
        insights.append(
            _insight(
                f"trend_{trend.get('date_column')}_{trend.get('value_column')}",
                "info",
                "trend",
                "Time trend detected",
                f"{trend.get('value_column')} has a {trend.get('direction')} trend over "
                f"{trend.get('date_column')} (r={float(r):.2f} across {len(trend.get('points', []))} periods).",
                {"r": float(r), "direction": trend.get("direction"), "slope": trend.get("slope_per_period")},
                [str(trend.get("date_column")), str(trend.get("value_column"))],
                "Check seasonality, changing data collection and a longer time window before extrapolating.",
            )
        )

    insights.sort(key=lambda item: (_SEVERITY_ORDER.get(str(item["severity"]), 9), str(item["id"])))
    return insights
