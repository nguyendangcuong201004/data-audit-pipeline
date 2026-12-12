"""Data quality framework.

Implements five measurable data-quality dimensions on a per-column and
per-dataset basis. Each metric is a plain function that takes a DataFrame
and returns a JSON-serialisable dict, so results can be printed, stored in
Postgres, or served over the API without conversion.

Dimensions implemented:
    completeness  -- share of non-null values
    validity      -- share of values that satisfy a declared type/format rule
    uniqueness    -- share of distinct values (and duplicate-row rate)
    consistency   -- share of values conforming to a cross-field / domain rule
    timeliness    -- how recent the data is relative to a reference date
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Optional

import numpy as np
import pandas as pd

DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


# ---------------------------------------------------------------------------
# Completeness
# ---------------------------------------------------------------------------
def completeness(df: pd.DataFrame) -> dict:
    """Completeness = non-null values / expected values, per column."""
    n = len(df)
    per_column = {}
    for col in df.columns:
        non_null = int(df[col].notna().sum())
        per_column[col] = {
            "non_null": non_null,
            "expected": n,
            "completeness_pct": round(100 * non_null / n, 2) if n else 0.0,
        }
    overall = round(
        100 * sum(v["non_null"] for v in per_column.values()) / (n * len(df.columns)),
        2,
    ) if n and len(df.columns) else 0.0
    return {"overall_pct": overall, "per_column": per_column}


# ---------------------------------------------------------------------------
# Validity
# ---------------------------------------------------------------------------
Validator = Callable[[pd.Series], pd.Series]


def _numeric_non_negative(s: pd.Series) -> pd.Series:
    numeric = pd.to_numeric(s, errors="coerce")
    return numeric.notna() & (numeric >= 0)


def _valid_iso_dates(s: pd.Series) -> pd.Series:
    """ISO-looking *and* real calendar dates (rejects e.g. 2026-99-99)."""
    strings = s.astype(str).str.strip()
    looks_iso = strings.str.fullmatch(DATE_RE).fillna(False)
    parsed = pd.to_datetime(strings.where(looks_iso), errors="coerce", format="%Y-%m-%d")
    return (looks_iso & parsed.notna()).astype(bool)


def _non_empty_string(s: pd.Series) -> pd.Series:
    return s.astype(str).str.strip().str.len() > 0


_NUMERIC_NON_NEGATIVE: Validator = _numeric_non_negative
_DATE_ISO: Validator = _valid_iso_dates
_NON_EMPTY_STRING: Validator = _non_empty_string

JOB_POSTINGS_RULES: dict[str, Validator] = {
    "job_title": _NON_EMPTY_STRING,
    "company": _NON_EMPTY_STRING,
    "location": _NON_EMPTY_STRING,
    "salary": _NUMERIC_NON_NEGATIVE,
    "posted_date": _DATE_ISO,
}


def validity(
    df: pd.DataFrame,
    rules: Optional[dict[str, Validator]] = None,
) -> dict:
    """Validity = values that satisfy their column's format/type rule.

    Nulls are excluded from the denominator: validity measures whether the
    values that *are present* are well-formed, a distinct question from
    completeness. Passing an empty dictionary means "no declared rules" and
    therefore returns a vacuously valid result (100).
    """
    effective_rules = JOB_POSTINGS_RULES if rules is None else rules
    per_column = {}
    for col, rule in effective_rules.items():
        if col not in df.columns:
            continue
        present = df[col].dropna()
        if len(present) == 0:
            per_column[col] = {"checked": 0, "valid": 0, "validity_pct": 100.0}
            continue
        valid_mask = rule(present)
        if not isinstance(valid_mask, pd.Series):
            raise TypeError(
                f"validator for column {col!r} must return a pandas Series"
            )
        valid_mask = valid_mask.reindex(present.index, fill_value=False).astype(bool)
        valid_count = int(valid_mask.sum())
        per_column[col] = {
            "checked": int(len(present)),
            "valid": valid_count,
            "validity_pct": round(100 * valid_count / len(present), 2),
        }
    checked_total = sum(v["checked"] for v in per_column.values())
    valid_total = sum(v["valid"] for v in per_column.values())
    overall = round(100 * valid_total / checked_total, 2) if checked_total else 100.0
    return {"overall_pct": overall, "per_column": per_column}


# ---------------------------------------------------------------------------
# Uniqueness
# ---------------------------------------------------------------------------
def uniqueness(df: pd.DataFrame, key_columns: Optional[list[str]] = None) -> dict:
    """Uniqueness = distinct values / non-null values, per column, plus the
    duplicate-row rate over the full row (or over a declared key)."""
    n = len(df)
    per_column = {}
    for col in df.columns:
        present = df[col].dropna()
        distinct = int(present.nunique())
        per_column[col] = {
            "distinct": distinct,
            "non_null": int(len(present)),
            "uniqueness_pct": round(100 * distinct / len(present), 2) if len(present) else 100.0,
        }
    subset = key_columns if key_columns else None
    if subset:
        missing = [column for column in subset if column not in df.columns]
        if missing:
            raise KeyError(f"key_columns not found: {missing}")
    duplicate_rows = int(df.duplicated(subset=subset).sum())
    return {
        "per_column": per_column,
        "duplicate_rows": duplicate_rows,
        "duplicate_row_pct": round(100 * duplicate_rows / n, 2) if n else 0.0,
        "key_columns": key_columns or "all_columns",
    }


# ---------------------------------------------------------------------------
# Consistency
# ---------------------------------------------------------------------------
def consistency(df: pd.DataFrame) -> dict:
    """Consistency = values that don't contradict a cross-field / domain rule.

    Implemented rules for the job-postings dataset:
      - salary, if present, should fall in a plausible market range
        (10,000 - 10,000,000) rather than being a data-entry artefact.
      - required_skills, if present, should not be an empty string
        pretending to be a value (i.e. "" is *invalid emptiness*, distinct
        from a true null, which completeness already counts).
    """
    checks = {}
    if "salary" in df.columns:
        salary = pd.to_numeric(df["salary"], errors="coerce").replace([np.inf, -np.inf], np.nan)
        present = salary.dropna()
        in_range = present.between(10_000, 10_000_000)
        checks["salary_in_plausible_range"] = {
            "checked": int(len(present)),
            "consistent": int(in_range.sum()),
            "consistency_pct": round(100 * in_range.sum() / len(present), 2) if len(present) else 100.0,
        }

    if "required_skills" in df.columns:
        col = df["required_skills"]
        present = col.notna()
        empty_string = present & (col.astype(str).str.strip() == "")
        checks["required_skills_not_blank_string"] = {
            "checked": int(present.sum()),
            "consistent": int(present.sum() - empty_string.sum()),
            "consistency_pct": round(
                100 * (present.sum() - empty_string.sum()) / present.sum(), 2
            ) if present.sum() else 100.0,
        }

    if checks:
        overall = round(
            sum(c["consistency_pct"] for c in checks.values()) / len(checks), 2
        )
    else:
        overall = 100.0
    return {"overall_pct": overall, "checks": checks}


# ---------------------------------------------------------------------------
# Timeliness
# ---------------------------------------------------------------------------
def _naive_utc(values: pd.Series) -> pd.Series:
    """Return a timezone-naive datetime Series in UTC."""
    if isinstance(values.dtype, pd.DatetimeTZDtype):
        return values.dt.tz_convert("UTC").dt.tz_localize(None)
    return values


def timeliness(
    df: pd.DataFrame,
    date_column: str = "posted_date",
    reference_date: Optional[datetime] = None,
    freshness_window_days: int = 90,
) -> dict:
    """Timeliness = share of dated records inside a declared freshness window.

    Future-dated records are *not* counted as fresh, and timezone-aware values
    are compared with the reference in UTC. ``reference_date`` defaults to
    "now" but is a parameter so the metric is testable and reproducible.
    """
    if date_column not in df.columns:
        return {"overall_pct": None, "note": f"no '{date_column}' column"}
    if freshness_window_days < 0:
        raise ValueError("freshness_window_days must be non-negative")

    reference = reference_date or datetime.now(timezone.utc)
    if reference.tzinfo is not None:
        reference = reference.astimezone(timezone.utc).replace(tzinfo=None)

    try:
        dates = pd.to_datetime(df[date_column], errors="coerce")
    except (TypeError, ValueError):
        dates = pd.Series(pd.NaT, index=df.index)
    if isinstance(dates.dtype, pd.DatetimeTZDtype):
        dates = _naive_utc(dates)
    elif dates.dtype == object:
        # Mixed or timezone-aware strings: parse in UTC, then compare naively.
        dates = pd.to_datetime(df[date_column], errors="coerce", utc=True)
        dates = _naive_utc(dates)
    present = dates.dropna()
    if len(present) == 0:
        return {"overall_pct": None, "note": "no parseable dates"}

    age_days = (reference - present).dt.days
    fresh = age_days.between(0, freshness_window_days)
    future = age_days < 0
    return {
        "overall_pct": round(100 * fresh.sum() / len(present), 2),
        "checked": int(len(present)),
        "fresh": int(fresh.sum()),
        "future_records": int(future.sum()),
        "future_records_not_counted_fresh": int(future.sum()),
        "freshness_window_days": freshness_window_days,
        "oldest_record_age_days": int(age_days.max()),
        "newest_record_age_days": int(age_days.min()),
        "reference_date": reference.isoformat(),
        "note": (
            "Future-dated records are excluded from the fresh count."
            if future.any()
            else None
        ),
    }


@dataclass
class QualityReport:
    completeness: dict = field(default_factory=dict)
    validity: dict = field(default_factory=dict)
    uniqueness: dict = field(default_factory=dict)
    consistency: dict = field(default_factory=dict)
    timeliness: dict = field(default_factory=dict)
    quality_score: float = 0.0

    def to_dict(self) -> dict:
        return {
            "completeness": self.completeness,
            "validity": self.validity,
            "uniqueness": self.uniqueness,
            "consistency": self.consistency,
            "timeliness": self.timeliness,
            "quality_score": self.quality_score,
        }


def run_quality_checks(
    df: pd.DataFrame,
    rules: Optional[dict[str, Validator]] = None,
    key_columns: Optional[list[str]] = None,
    date_column: str = "posted_date",
    reference_date: Optional[datetime] = None,
) -> QualityReport:
    """Run all five dimensions and roll them into a single 0-100 score.

    The overall score is an unweighted mean of the dimensions that produced
    a numeric result. Weighting dimensions by business importance is a
    reasonable next step but would require a policy input this project does
    not have, so it is left uniform and documented as such.
    """
    comp = completeness(df)
    val = validity(df, rules)
    uniq = uniqueness(df, key_columns)
    cons = consistency(df)
    time_ = timeliness(df, date_column, reference_date)

    scores = [comp["overall_pct"], val["overall_pct"], cons["overall_pct"]]
    scores.append(round(100 - uniq["duplicate_row_pct"], 2))
    if time_.get("overall_pct") is not None:
        scores.append(time_["overall_pct"])

    quality_score = round(float(np.mean(scores)), 2) if scores else 0.0

    return QualityReport(
        completeness=comp,
        validity=val,
        uniqueness=uniq,
        consistency=cons,
        timeliness=time_,
        quality_score=quality_score,
    )
