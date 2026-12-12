"""Configurable data cleaning engine with a complete audit trail.

Every operation works on a copy of the input. Nothing is dropped, imputed or
converted without being recorded in :class:`CleaningReport`. Conversion
failures follow an explicit policy (``raise``, ``coerce`` or ``preserve``).

Configuration is JSON-friendly and validated strictly; unknown keys raise
:class:`CleaningConfigError` rather than being silently ignored.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Iterable, Literal, Mapping, Sequence

import numpy as np
import pandas as pd
from pandas.api import types as ptypes

from .serialization import to_jsonable

MISSING_STRATEGIES = {
    "drop_rows",
    "drop_column",
    "mean",
    "median",
    "mode",
    "constant",
    "none",
}
CONVERSION_TARGETS = {"integer", "float", "string", "boolean", "datetime", "category"}
ERROR_POLICIES = {"raise", "coerce", "preserve"}
VALIDATION_KINDS = {"numeric", "datetime", "category", "range", "regex", "not_null"}
VALIDATION_ACTIONS = {"report", "drop", "null"}

_DEFAULT_TRUE = {"true", "yes", "y", "t", "1"}
_DEFAULT_FALSE = {"false", "no", "n", "f", "0"}


class CleaningError(ValueError):
    """Base class for cleaning failures."""


class CleaningConfigError(CleaningError):
    """The cleaning configuration is invalid."""


class ConversionError(CleaningError):
    """A value could not be converted under the ``raise`` policy."""


@dataclass(frozen=True)
class MissingPolicy:
    strategy: str
    value: Any = None

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable({"strategy": self.strategy, "value": self.value})


@dataclass(frozen=True)
class DuplicatePolicy:
    subset: tuple[str, ...] | None = None
    keep: Literal["first", "last"] | Literal[False] = "first"

    def to_dict(self) -> dict[str, Any]:
        return {
            "subset": list(self.subset) if self.subset else None,
            "keep": self.keep,
        }


@dataclass(frozen=True)
class ConversionPolicy:
    target: str
    errors: str = "coerce"
    date_format: str | None = None
    true_values: tuple[str, ...] = tuple(sorted(_DEFAULT_TRUE))
    false_values: tuple[str, ...] = tuple(sorted(_DEFAULT_FALSE))

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(
            {
                "target": self.target,
                "errors": self.errors,
                "date_format": self.date_format,
                "true_values": list(self.true_values),
                "false_values": list(self.false_values),
            }
        )


@dataclass(frozen=True)
class ValidationRule:
    column: str
    kind: str
    action: str = "report"
    allowed: tuple[Any, ...] | None = None
    minimum: float | None = None
    maximum: float | None = None
    pattern: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)


@dataclass(frozen=True)
class StringRule:
    strip: bool = True
    case: Literal["lower", "upper"] | None = None
    collapse_whitespace: bool = True
    replacements: tuple[tuple[str, str], ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "strip": self.strip,
            "case": self.case,
            "collapse_whitespace": self.collapse_whitespace,
            "replacements": [list(pair) for pair in self.replacements],
        }


def _parse_missing(column: str, spec: Any) -> MissingPolicy:
    if isinstance(spec, str):
        strategy, value = spec, None
    elif isinstance(spec, Mapping):
        unknown = set(spec) - {"strategy", "value"}
        if unknown:
            raise CleaningConfigError(f"missing.{column}: unknown keys {sorted(unknown)}")
        strategy = spec.get("strategy")
        value = spec.get("value")
    else:
        raise CleaningConfigError(
            f"missing.{column}: expected a strategy string or an object"
        )
    if strategy not in MISSING_STRATEGIES:
        raise CleaningConfigError(
            f"missing.{column}: strategy must be one of {sorted(MISSING_STRATEGIES)}"
        )
    if strategy == "constant" and value is None:
        raise CleaningConfigError(
            f"missing.{column}: constant strategy requires a non-null value"
        )
    return MissingPolicy(strategy=str(strategy), value=value)


def _parse_duplicates(spec: Any) -> DuplicatePolicy:
    if not isinstance(spec, Mapping):
        raise CleaningConfigError("duplicates must be an object")
    unknown = set(spec) - {"subset", "keep"}
    if unknown:
        raise CleaningConfigError(f"duplicates: unknown keys {sorted(unknown)}")
    subset = spec.get("subset")
    if subset is not None:
        if not isinstance(subset, (list, tuple)) or not subset or not all(isinstance(c, str) for c in subset):
            raise CleaningConfigError("duplicates.subset must be a non-empty list of column names")
        subset = tuple(subset)
    keep = spec.get("keep", "first")
    if keep not in ("first", "last", False):
        raise CleaningConfigError("duplicates.keep must be 'first', 'last' or false")
    return DuplicatePolicy(subset=subset, keep=keep)  # type: ignore[arg-type]


def _parse_conversion(column: str, spec: Any) -> ConversionPolicy:
    if isinstance(spec, str):
        spec = {"target": spec}
    if not isinstance(spec, Mapping):
        raise CleaningConfigError(f"conversions.{column} must be a target or an object")
    unknown = set(spec) - {"target", "errors", "date_format", "true_values", "false_values"}
    if unknown:
        raise CleaningConfigError(f"conversions.{column}: unknown keys {sorted(unknown)}")
    target = str(spec.get("target", "")).lower()
    if target not in CONVERSION_TARGETS:
        raise CleaningConfigError(
            f"conversions.{column}: target must be one of {sorted(CONVERSION_TARGETS)}"
        )
    errors = spec.get("errors", "coerce")
    if errors not in ERROR_POLICIES:
        raise CleaningConfigError(
            f"conversions.{column}: errors must be one of {sorted(ERROR_POLICIES)}"
        )
    true_values = spec.get("true_values")
    false_values = spec.get("false_values")
    true_tuple = tuple(str(v).strip().lower() for v in true_values) if true_values else tuple(sorted(_DEFAULT_TRUE))
    false_tuple = tuple(str(v).strip().lower() for v in false_values) if false_values else tuple(sorted(_DEFAULT_FALSE))
    if not true_tuple or not false_tuple:
        raise CleaningConfigError(f"conversions.{column}: boolean token lists cannot be empty")
    return ConversionPolicy(
        target=target,
        errors=str(errors),
        date_format=spec.get("date_format"),
        true_values=true_tuple,
        false_values=false_tuple,
    )


def _parse_validation(index: int, spec: Any) -> ValidationRule:
    if not isinstance(spec, Mapping):
        raise CleaningConfigError(f"validations[{index}] must be an object")
    unknown = set(spec) - {"column", "kind", "action", "allowed", "min", "max", "pattern"}
    if unknown:
        raise CleaningConfigError(f"validations[{index}]: unknown keys {sorted(unknown)}")
    column = spec.get("column")
    kind = spec.get("kind")
    action = spec.get("action", "report")
    if not isinstance(column, str) or not column:
        raise CleaningConfigError(f"validations[{index}].column is required")
    if kind not in VALIDATION_KINDS:
        raise CleaningConfigError(
            f"validations[{index}].kind must be one of {sorted(VALIDATION_KINDS)}"
        )
    if action not in VALIDATION_ACTIONS:
        raise CleaningConfigError(
            f"validations[{index}].action must be one of {sorted(VALIDATION_ACTIONS)}"
        )
    allowed = spec.get("allowed")
    if allowed is not None:
        if not isinstance(allowed, (list, tuple)):
            raise CleaningConfigError(f"validations[{index}].allowed must be a list")
        allowed = tuple(allowed)
    minimum = spec.get("min")
    maximum = spec.get("max")
    if (minimum is not None or maximum is not None) and kind not in {"range", "numeric"}:
        raise CleaningConfigError(f"validations[{index}]: min/max require a numeric or range rule")
    if minimum is not None:
        try:
            minimum = float(minimum)
        except (TypeError, ValueError) as exc:
            raise CleaningConfigError(f"validations[{index}].min must be numeric") from exc
    if maximum is not None:
        try:
            maximum = float(maximum)
        except (TypeError, ValueError) as exc:
            raise CleaningConfigError(f"validations[{index}].max must be numeric") from exc
    if minimum is not None and maximum is not None and minimum > maximum:
        raise CleaningConfigError(f"validations[{index}]: min cannot exceed max")
    pattern = spec.get("pattern")
    if kind == "regex":
        if not isinstance(pattern, str) or not pattern:
            raise CleaningConfigError(f"validations[{index}].pattern is required for regex")
        try:
            re.compile(pattern)
        except re.error as exc:
            raise CleaningConfigError(f"validations[{index}].pattern is invalid: {exc}") from exc
    if kind == "category" and not allowed:
        raise CleaningConfigError(f"validations[{index}]: allowed values are required for category")
    return ValidationRule(
        column=column,
        kind=str(kind),
        action=str(action),
        allowed=allowed,
        minimum=float(minimum) if minimum is not None else None,
        maximum=float(maximum) if maximum is not None else None,
        pattern=pattern,
    )


def _parse_string_rule(column: str, spec: Any) -> StringRule:
    if isinstance(spec, bool):
        spec = {"strip": spec}
    if not isinstance(spec, Mapping):
        raise CleaningConfigError(f"normalize_strings.{column} must be an object")
    unknown = set(spec) - {"strip", "case", "collapse_whitespace", "replacements"}
    if unknown:
        raise CleaningConfigError(f"normalize_strings.{column}: unknown keys {sorted(unknown)}")
    case = spec.get("case")
    if case not in (None, "lower", "upper"):
        raise CleaningConfigError(f"normalize_strings.{column}.case must be 'lower', 'upper' or null")
    replacements = spec.get("replacements", [])
    if not isinstance(replacements, (list, tuple)):
        raise CleaningConfigError(f"normalize_strings.{column}.replacements must be a list")
    pairs: list[tuple[str, str]] = []
    for index, pair in enumerate(replacements):
        if not isinstance(pair, Mapping) or set(pair) != {"pattern", "replacement"}:
            raise CleaningConfigError(
                f"normalize_strings.{column}.replacements[{index}] needs pattern and replacement"
            )
        try:
            re.compile(str(pair["pattern"]))
        except re.error as exc:
            raise CleaningConfigError(
                f"normalize_strings.{column}.replacements[{index}]: invalid regex: {exc}"
            ) from exc
        pairs.append((str(pair["pattern"]), str(pair["replacement"])))
    return StringRule(
        strip=bool(spec.get("strip", True)),
        case=case,
        collapse_whitespace=bool(spec.get("collapse_whitespace", True)),
        replacements=tuple(pairs),
    )


@dataclass(frozen=True)
class CleaningConfig:
    """Validated, JSON-serialisable cleaning configuration."""

    missing: Mapping[str, MissingPolicy] = field(default_factory=dict)
    duplicates: DuplicatePolicy | None = None
    conversions: Mapping[str, ConversionPolicy] = field(default_factory=dict)
    validations: tuple[ValidationRule, ...] = ()
    normalize_strings: Mapping[str, StringRule] = field(default_factory=dict)
    drop_columns_missing_above: float | None = None
    drop_rows_missing_any: tuple[str, ...] = ()
    drop_rows_missing_all: bool = False
    source_id_column: str = "_source_row_id"
    audit_sample_limit: int = 50
    max_removed_ids: int = 10_000

    @classmethod
    def from_dict(cls, spec: Mapping[str, Any] | None) -> "CleaningConfig":
        if spec is None:
            return cls()
        if not isinstance(spec, Mapping):
            raise CleaningConfigError("cleaning configuration must be an object")
        allowed = {
            "missing",
            "duplicates",
            "conversions",
            "validations",
            "normalize_strings",
            "drop_columns_missing_above",
            "drop_rows_missing_any",
            "drop_rows_missing_all",
            "source_id_column",
            "audit_sample_limit",
            "max_removed_ids",
        }
        unknown = set(spec) - allowed
        if unknown:
            raise CleaningConfigError(f"unknown cleaning configuration keys: {sorted(unknown)}")

        missing_spec = spec.get("missing", {})
        if not isinstance(missing_spec, Mapping):
            raise CleaningConfigError("missing must be an object keyed by column")
        conversions_spec = spec.get("conversions", {})
        if not isinstance(conversions_spec, Mapping):
            raise CleaningConfigError("conversions must be an object keyed by column")
        strings_spec = spec.get("normalize_strings", {})
        if not isinstance(strings_spec, Mapping):
            raise CleaningConfigError("normalize_strings must be an object keyed by column")

        threshold = spec.get("drop_columns_missing_above")
        if threshold is not None and not (0 <= float(threshold) <= 1):
            raise CleaningConfigError("drop_columns_missing_above must be between 0 and 1")
        audit_limit = int(spec.get("audit_sample_limit", 50))
        max_removed = int(spec.get("max_removed_ids", 10_000))
        if audit_limit < 0 or max_removed < 0:
            raise CleaningConfigError("audit limits must be non-negative")
        source_id = str(spec.get("source_id_column", "_source_row_id"))
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", source_id):
            raise CleaningConfigError("source_id_column must be a valid column identifier")

        any_columns = spec.get("drop_rows_missing_any", [])
        if isinstance(any_columns, str):
            any_columns = [any_columns]
        if not isinstance(any_columns, (list, tuple)):
            raise CleaningConfigError("drop_rows_missing_any must be a list of columns")

        validations = spec.get("validations", [])
        if not isinstance(validations, (list, tuple)):
            raise CleaningConfigError("validations must be a list")

        return cls(
            missing={str(column): _parse_missing(str(column), rule) for column, rule in missing_spec.items()},
            duplicates=_parse_duplicates(spec["duplicates"]) if "duplicates" in spec else None,
            conversions={
                str(column): _parse_conversion(str(column), rule)
                for column, rule in conversions_spec.items()
            },
            validations=tuple(_parse_validation(index, rule) for index, rule in enumerate(validations)),
            normalize_strings={
                str(column): _parse_string_rule(str(column), rule)
                for column, rule in strings_spec.items()
            },
            drop_columns_missing_above=float(threshold) if threshold is not None else None,
            drop_rows_missing_any=tuple(str(column) for column in any_columns),
            drop_rows_missing_all=bool(spec.get("drop_rows_missing_all", False)),
            source_id_column=source_id,
            audit_sample_limit=audit_limit,
            max_removed_ids=max_removed,
        )

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(
            {
                "missing": {column: policy.to_dict() for column, policy in self.missing.items()},
                "duplicates": self.duplicates.to_dict() if self.duplicates else None,
                "conversions": {column: policy.to_dict() for column, policy in self.conversions.items()},
                "validations": [rule.to_dict() for rule in self.validations],
                "normalize_strings": {
                    column: rule.to_dict() for column, rule in self.normalize_strings.items()
                },
                "drop_columns_missing_above": self.drop_columns_missing_above,
                "drop_rows_missing_any": list(self.drop_rows_missing_any),
                "drop_rows_missing_all": self.drop_rows_missing_all,
                "source_id_column": self.source_id_column,
                "audit_sample_limit": self.audit_sample_limit,
                "max_removed_ids": self.max_removed_ids,
            }
        )


@dataclass
class CleaningReport:
    """Auditable description of everything the cleaning run did."""

    input_rows: int
    output_rows: int
    input_columns: int
    output_columns: int
    missing_before: dict[str, int]
    missing_after: dict[str, int]
    duplicates: dict[str, Any]
    conversions: dict[str, Any]
    validations: list[dict[str, Any]]
    string_normalization: dict[str, Any]
    missing_policy: dict[str, Any]
    dropped_columns: list[dict[str, Any]]
    dropped_rows: dict[str, int]
    removed_records: list[dict[str, Any]]
    removed_row_ids: list[Any]
    removed_row_ids_truncated: bool
    config: dict[str, Any]
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return to_jsonable(self)


@dataclass
class CleaningResult:
    data: pd.DataFrame
    report: CleaningReport

    def to_dict(self, *, preview_rows: int = 20) -> dict[str, Any]:
        from .serialization import dataframe_preview

        return {
            "report": self.report.to_dict(),
            "preview": dataframe_preview(self.data, preview_rows),
        }


def _data_columns(df: pd.DataFrame, source_id: str) -> list[str]:
    return [column for column in df.columns if column != source_id]


def _missing_counts(df: pd.DataFrame) -> dict[str, int]:
    return {str(column): int(df[column].isna().sum()) for column in df.columns}


def _json_scalar(value: Any) -> Any:
    return to_jsonable(value)


class _Audit:
    def __init__(self, config: CleaningConfig, source_id: str) -> None:
        self.config = config
        self.source_id = source_id
        self.removed_ids: list[Any] = []
        self.removed_samples: list[dict[str, Any]] = []
        self.removed_truncated = False
        self.dropped_rows: dict[str, int] = {}
        self.warnings: list[str] = []

    def remove_rows(self, df: pd.DataFrame, mask: pd.Series, stage: str, reason: str, column: str | None = None) -> pd.DataFrame:
        """Remove rows where ``mask`` is true and record them."""
        if not bool(mask.any()):
            return df
        removed = df.loc[mask]
        per_row_cap = self.config.audit_sample_limit
        remaining_sample = max(0, per_row_cap - len(self.removed_samples))
        for _, row in removed.head(remaining_sample).iterrows():
            record = {
                "source_row_id": _json_scalar(row[self.source_id]),
                "stage": stage,
                "reason": reason,
            }
            if column is not None:
                record["column"] = column
                record["value"] = _json_scalar(row.get(column))
            record["record"] = {
                str(key): _json_scalar(value)
                for key, value in row.items()
                if key != self.source_id
            }
            self.removed_samples.append(record)
        capacity = self.config.max_removed_ids - len(self.removed_ids)
        if capacity > 0:
            ids = [_json_scalar(value) for value in removed[self.source_id].head(capacity).tolist()]
            self.removed_ids.extend(ids)
        if len(removed) > capacity:
            self.removed_truncated = True
        self.dropped_rows[stage] = self.dropped_rows.get(stage, 0) + int(len(removed))
        return df.loc[~mask].copy()


def _attach_source_ids(df: pd.DataFrame, source_id: str) -> pd.DataFrame:
    result = df.copy()
    if source_id in result.columns:
        if result[source_id].isna().any() or result[source_id].duplicated().any():
            raise CleaningConfigError(
                f"source id column {source_id!r} must be unique and non-null"
            )
        return result
    result[source_id] = np.arange(len(result), dtype=np.int64)
    return result


def _normalize_strings(df: pd.DataFrame, config: CleaningConfig, audit: _Audit) -> dict[str, Any]:
    report: dict[str, Any] = {}
    for column, rule in config.normalize_strings.items():
        if column not in df.columns:
            raise CleaningConfigError(f"normalize_strings references unknown column {column!r}")
        series = df[column]
        if not (ptypes.is_object_dtype(series.dtype) or ptypes.is_string_dtype(series.dtype) or ptypes.is_categorical_dtype(series.dtype)):
            raise CleaningConfigError(f"cannot normalise non-string column {column!r}")
        original = series.astype("string")
        normalized = original
        if rule.strip:
            normalized = normalized.str.strip()
        if rule.collapse_whitespace:
            normalized = normalized.str.replace(r"\s+", " ", regex=True).str.strip()
        for pattern, replacement in rule.replacements:
            normalized = normalized.str.replace(pattern, replacement, regex=True)
        if rule.case == "lower":
            normalized = normalized.str.lower()
        elif rule.case == "upper":
            normalized = normalized.str.upper()
        changed = int(((original.fillna("") != normalized.fillna("")) & series.notna()).sum())
        df[column] = normalized
        report[column] = {
            "changed_values": changed,
            "rows": int(series.notna().sum()),
            "rule": rule.to_dict(),
        }
    return report


def _conversion_mask(
    original: pd.Series, policy: ConversionPolicy
) -> tuple[pd.Series, pd.Series, list[str]]:
    """Return ``(converted, failure_mask, warnings)``."""
    warnings: list[str] = []
    present = original.notna()
    if policy.target in {"integer", "float"}:
        converted = pd.to_numeric(original, errors="coerce")
        failure = present & converted.isna()
        if policy.target == "integer":
            numeric = converted.astype("float64")
            non_integral = numeric.notna() & (numeric % 1 != 0)
            non_finite = numeric.notna() & ~np.isfinite(numeric)
            int64 = np.iinfo(np.int64)
            overflow = numeric.notna() & ((numeric < int64.min) | (numeric > int64.max))
            failure = failure | non_integral | non_finite | overflow
            converted = converted.where(~failure).astype("Int64")
        else:
            converted = converted.astype("float64").replace([np.inf, -np.inf], np.nan)
            failure = present & converted.isna()
        return converted, failure, warnings
    if policy.target == "string":
        return original.astype("string"), pd.Series(False, index=original.index), warnings
    if policy.target == "boolean":
        tokens = original.astype("string").str.strip().str.lower()
        converted = pd.Series(pd.NA, index=original.index, dtype="boolean")
        converted = converted.mask(tokens.isin(policy.true_values), True)
        converted = converted.mask(tokens.isin(policy.false_values), False)
        failure = present & converted.isna()
        return converted, failure, warnings
    if policy.target == "datetime":
        try:
            converted = pd.to_datetime(original, errors="coerce", format=policy.date_format)
        except (ValueError, TypeError) as exc:
            warnings.append(f"datetime parsing failed: {exc}")
            converted = pd.Series(pd.NaT, index=original.index)
        if isinstance(converted.dtype, pd.DatetimeTZDtype):
            warnings.append("datetime values are timezone-aware")
        failure = present & converted.isna()
        return converted, failure, warnings
    if policy.target == "category":
        converted = original.astype("category")
        return converted, pd.Series(False, index=original.index), warnings
    raise CleaningConfigError(f"unsupported conversion target {policy.target!r}")  # pragma: no cover


def _convert_columns(
    df: pd.DataFrame, config: CleaningConfig, audit: _Audit
) -> dict[str, Any]:
    report: dict[str, Any] = {}
    for column, policy in config.conversions.items():
        if column not in df.columns:
            raise CleaningConfigError(f"conversions references unknown column {column!r}")
        original = df[column]
        converted, failure, warnings = _conversion_mask(original, policy)
        failed_count = int(failure.sum())
        attempted = int(original.notna().sum())
        if failed_count and policy.errors == "raise":
            sample = [
                {
                    "source_row_id": _json_scalar(df.loc[index, config.source_id_column]),
                    "value": _json_scalar(original.loc[index]),
                }
                for index in original.index[failure][: config.audit_sample_limit]
            ]
            raise ConversionError(
                f"column {column!r}: {failed_count} value(s) cannot be converted to "
                f"{policy.target}; first failures: {sample}"
            )
        if failed_count and policy.errors == "coerce":
            converted = converted.mask(failure)
            warnings.append(
                f"{failed_count} value(s) converted to null under the 'coerce' policy"
            )
            if policy.target in {"integer", "float"} and converted.dtype == object:
                converted = pd.to_numeric(converted, errors="coerce")
        if failed_count and policy.errors == "preserve":
            preserved = converted.astype(object)
            preserved = preserved.where(~failure, original)
            converted = preserved
            warnings.append(
                f"{failed_count} value(s) preserved unchanged; column remains object dtype"
            )
        df[column] = converted
        for warning in warnings:
            audit.warnings.append(f"{column}: {warning}")
        report[column] = {
            "target": policy.target,
            "errors_policy": policy.errors,
            "attempted": attempted,
            "succeeded": attempted - failed_count,
            "failed": failed_count,
            "result_dtype": str(df[column].dtype),
            "failed_sample": [
                {
                    "source_row_id": _json_scalar(df.loc[index, config.source_id_column]),
                    "value": _json_scalar(original.loc[index]),
                }
                for index in original.index[failure][: config.audit_sample_limit]
            ],
            "warnings": warnings,
        }
    return report


def _fill_series(series: pd.Series, policy: MissingPolicy, column: str) -> tuple[pd.Series, str | None]:
    if policy.strategy in {"mean", "median"}:
        numeric = pd.to_numeric(series, errors="coerce")
        derived = numeric.mean() if policy.strategy == "mean" else numeric.median()
        if pd.isna(derived):
            raise CleaningConfigError(
                f"missing.{column}: cannot compute {policy.strategy} without numeric values"
            )
        fill_value: Any = derived
    elif policy.strategy == "mode":
        modes = series.dropna().mode()
        if modes.empty:
            raise CleaningConfigError(f"missing.{column}: cannot compute mode from all-null column")
        fill_value = modes.iloc[0]
    elif policy.strategy == "constant":
        fill_value = policy.value
    else:  # pragma: no cover - guarded by parser
        return series, None

    warning = None
    result = series
    if policy.strategy in {"mean", "median"}:
        if ptypes.is_integer_dtype(series.dtype) and float(fill_value).is_integer():
            result = series.astype("Int64").fillna(int(fill_value))
        else:
            result = pd.to_numeric(series, errors="coerce").astype("float64").fillna(float(fill_value))
    else:
        try:
            result = series.fillna(fill_value)
        except (TypeError, ValueError):
            result = series.astype("object").fillna(fill_value)
            warning = "column promoted to object dtype to hold the imputation value"
    return result, warning


def _apply_missing(
    df: pd.DataFrame, config: CleaningConfig, audit: _Audit
) -> tuple[pd.DataFrame, dict[str, Any], list[dict[str, Any]]]:
    details: dict[str, Any] = {}
    dropped_columns: list[dict[str, Any]] = []
    for column, policy in config.missing.items():
        if column not in df.columns:
            raise CleaningConfigError(f"missing references unknown column {column!r}")
        if policy.strategy == "none":
            continue
        if policy.strategy == "drop_column":
            dropped_columns.append(
                {"column": column, "reason": "missing value policy: drop_column"}
            )
            df = df.drop(columns=[column])
            continue
        if policy.strategy == "drop_rows":
            mask = df[column].isna()
            df = audit.remove_rows(
                df, mask, stage="missing_values", reason="missing value in drop_rows column", column=column
            )
            details[column] = {"strategy": "drop_rows", "rows_removed": int(mask.sum())}
            continue
        before = int(df[column].isna().sum())
        df[column], warning = _fill_series(df[column], policy, column)
        after = int(df[column].isna().sum())
        if warning:
            audit.warnings.append(f"{column}: {warning}")
        details[column] = {
            "strategy": policy.strategy,
            "imputed_values": before - after,
            "remaining_missing": after,
            "warning": warning,
        }

    if config.drop_columns_missing_above is not None:
        threshold = config.drop_columns_missing_above
        for column in list(df.columns):
            if column == config.source_id_column:
                continue
            if len(df) == 0:
                continue
            ratio = float(df[column].isna().mean())
            if ratio > threshold:
                dropped_columns.append(
                    {
                        "column": column,
                        "reason": f"missing ratio {ratio:.4f} exceeded threshold {threshold:.4f}",
                    }
                )
                df = df.drop(columns=[column])

    for column in config.drop_rows_missing_any:
        if column not in df.columns:
            raise CleaningConfigError(f"drop_rows_missing_any references unknown column {column!r}")
        mask = df[column].isna()
        df = audit.remove_rows(
            df, mask, stage="missing_values", reason="missing value in required column", column=column
        )

    if config.drop_rows_missing_all:
        value_columns = _data_columns(df, config.source_id_column)
        if value_columns:
            mask = df[value_columns].isna().all(axis=1)
            df = audit.remove_rows(
                df, mask, stage="missing_values", reason="all values missing in row"
            )
    return df, details, dropped_columns


def _validation_mask(df: pd.DataFrame, rule: ValidationRule) -> tuple[pd.Series, list[str]]:
    warnings: list[str] = []
    series = df[rule.column]
    present = series.notna()
    if rule.kind == "numeric":
        converted = pd.to_numeric(series, errors="coerce")
        valid = converted.notna() & np.isfinite(converted.astype("float64"))
    elif rule.kind == "datetime":
        converted = pd.to_datetime(series, errors="coerce")
        valid = converted.notna()
    elif rule.kind == "category":
        valid = present & series.isin(list(rule.allowed or ()))
    elif rule.kind == "range":
        converted = pd.to_numeric(series, errors="coerce")
        valid = converted.notna() & np.isfinite(converted.astype("float64"))
        if rule.minimum is not None:
            valid &= converted >= rule.minimum
        if rule.maximum is not None:
            valid &= converted <= rule.maximum
    elif rule.kind == "regex":
        valid = present & series.astype("string").str.fullmatch(str(rule.pattern), na=False)
    elif rule.kind == "not_null":
        return ~present, warnings
    else:  # pragma: no cover - guarded by parser
        raise CleaningConfigError(f"unsupported validation kind {rule.kind!r}")
    invalid = present & ~valid.fillna(False)
    return invalid, warnings


def _apply_validations(
    df: pd.DataFrame, config: CleaningConfig, audit: _Audit
) -> tuple[pd.DataFrame, list[dict[str, Any]]]:
    results: list[dict[str, Any]] = []
    for rule in config.validations:
        if rule.column not in df.columns:
            raise CleaningConfigError(f"validation references unknown column {rule.column!r}")
        invalid, warnings = _validation_mask(df, rule)
        invalid_count = int(invalid.sum())
        result = {
            "column": rule.column,
            "kind": rule.kind,
            "action": rule.action,
            "invalid_count": invalid_count,
            "checked": int(df[rule.column].notna().sum()),
            "invalid_sample": [
                {
                    "source_row_id": _json_scalar(df.loc[index, config.source_id_column]),
                    "value": _json_scalar(df.loc[index, rule.column]),
                }
                for index in df.index[invalid][: config.audit_sample_limit]
            ],
            "warnings": warnings,
        }
        if invalid_count and rule.action == "drop":
            df = audit.remove_rows(
                df,
                invalid,
                stage="validation",
                reason=f"invalid {rule.kind} value",
                column=rule.column,
            )
        elif invalid_count and rule.action == "null":
            if ptypes.is_integer_dtype(df[rule.column].dtype) or ptypes.is_bool_dtype(df[rule.column].dtype):
                df[rule.column] = df[rule.column].astype("Float64")
            try:
                df.loc[invalid, rule.column] = pd.NA
            except (TypeError, ValueError):
                df[rule.column] = df[rule.column].astype("object")
                df.loc[invalid, rule.column] = pd.NA
        results.append(result)
    return df, results


def _apply_duplicates(
    df: pd.DataFrame, config: CleaningConfig, audit: _Audit
) -> tuple[pd.DataFrame, dict[str, Any]]:
    policy = config.duplicates
    source_id = config.source_id_column
    value_columns = _data_columns(df, source_id)
    full_mask = df.duplicated(subset=value_columns, keep="first")
    if policy is None:
        return df, {
            "detected_full_rows": int(full_mask.sum()),
            "removed": 0,
            "subset": None,
            "keep": None,
            "note": "duplicates reported only; no duplicate policy configured",
        }
    subset = list(policy.subset) if policy.subset else value_columns
    missing = [column for column in subset if column not in df.columns]
    if missing:
        raise CleaningConfigError(f"duplicates.subset references unknown columns: {missing}")
    duplicate_mask = df.duplicated(subset=subset, keep=policy.keep)
    detected = int(duplicate_mask.sum())
    removed_before = len(df)
    df = audit.remove_rows(
        df,
        duplicate_mask,
        stage="duplicates",
        reason=f"duplicate key (keep={policy.keep})",
    )
    return df, {
        "detected_full_rows": int(full_mask.sum()),
        "detected_by_key": detected,
        "removed": removed_before - len(df),
        "subset": subset,
        "keep": policy.keep,
        "note": "duplicate detection excludes the synthetic source id column",
    }


def clean_dataframe(
    df: pd.DataFrame, config: CleaningConfig | Mapping[str, Any] | None = None
) -> CleaningResult:
    """Apply a validated cleaning configuration and return an audit report.

    The input DataFrame is never modified.
    """
    if not isinstance(df, pd.DataFrame):
        raise TypeError("df must be a pandas DataFrame")
    parsed = config if isinstance(config, CleaningConfig) else CleaningConfig.from_dict(config)
    source_id = parsed.source_id_column
    working = _attach_source_ids(df, source_id)
    input_rows = int(len(working))
    input_columns = int(len(working.columns))
    value_columns_before = _data_columns(working, source_id)
    missing_before = _missing_counts(working[value_columns_before])
    audit = _Audit(parsed, source_id)

    string_report = _normalize_strings(working, parsed, audit)
    conversion_report = _convert_columns(working, parsed, audit)
    working, missing_report, dropped_columns = _apply_missing(working, parsed, audit)
    working, validation_report = _apply_validations(working, parsed, audit)
    working, duplicate_report = _apply_duplicates(working, parsed, audit)

    value_columns_after = _data_columns(working, source_id)
    missing_after = _missing_counts(working[value_columns_after])
    working = working.reset_index(drop=True)
    duplicate_report["reported_only"] = parsed.duplicates is None

    report = CleaningReport(
        input_rows=input_rows,
        output_rows=int(len(working)),
        input_columns=input_columns,
        output_columns=int(len(working.columns)),
        missing_before=missing_before,
        missing_after=missing_after,
        duplicates=duplicate_report,
        conversions=conversion_report,
        validations=validation_report,
        string_normalization=string_report,
        missing_policy=missing_report,
        dropped_columns=dropped_columns,
        dropped_rows=audit.dropped_rows,
        removed_records=audit.removed_samples,
        removed_row_ids=audit.removed_ids,
        removed_row_ids_truncated=audit.removed_truncated,
        config=parsed.to_dict(),
        warnings=audit.warnings,
    )
    return CleaningResult(data=working, report=report)
