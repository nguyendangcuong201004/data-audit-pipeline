"""JSON-safe conversion helpers.

Pandas/NumPy produce values (``numpy.int64``, ``pandas.NA``, ``NaN``,
``Timestamp``, ...) that the standard library's ``json`` module cannot
serialise, or that produce invalid JSON (``NaN``/``Infinity``). Every public
result in this project is passed through :func:`to_jsonable` before it is
written to disk or returned by the API, so reports are always strict JSON.
"""
from __future__ import annotations

import json
import math
import os
import tempfile
from dataclasses import asdict, is_dataclass
from datetime import date, datetime, time
from decimal import Decimal
from enum import Enum
from pathlib import Path
from typing import Any, Iterable, Mapping

import numpy as np
import pandas as pd

_MAX_DEPTH = 100


def _finite_float(value: float) -> float | None:
    """Return a JSON-safe float, mapping NaN/Infinity to ``None``."""
    return float(value) if math.isfinite(value) else None


def to_jsonable(value: Any, *, _depth: int = 0) -> Any:
    """Recursively convert ``value`` into strict-JSON-compatible primitives.

    Non-finite floats become ``None``; this is intentional and callers that
    need to distinguish "missing" from "infinity" should report a count
    alongside the converted payload.
    """
    if _depth > _MAX_DEPTH:
        raise ValueError("object nesting is too deep to serialise")
    if value is None:
        return None
    if isinstance(value, (bool, str)):
        return value
    if isinstance(value, (np.bool_,)):
        return bool(value)
    if isinstance(value, (int, np.integer)):
        return int(value)
    if isinstance(value, (float, np.floating)):
        return _finite_float(float(value))
    if isinstance(value, Decimal):
        return _finite_float(float(value))
    if isinstance(value, Enum):
        return to_jsonable(value.value, _depth=_depth + 1)
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, (pd.Timestamp,)):
        if pd.isna(value):
            return None
        return value.isoformat()
    if isinstance(value, pd.Timedelta):
        if pd.isna(value):
            return None
        return value.isoformat()
    if isinstance(value, pd.Period):
        return str(value)
    if value is pd.NA or value is pd.NaT:
        return None
    if isinstance(value, Path):
        return str(value)
    if is_dataclass(value) and not isinstance(value, type):
        return to_jsonable(asdict(value), _depth=_depth + 1)
    if isinstance(value, np.ndarray):
        return [to_jsonable(item, _depth=_depth + 1) for item in value.tolist()]
    if isinstance(value, pd.Series):
        return [to_jsonable(item, _depth=_depth + 1) for item in value.tolist()]
    if isinstance(value, pd.DataFrame):
        return [
            {str(k): to_jsonable(v, _depth=_depth + 1) for k, v in row.items()}
            for row in value.to_dict(orient="records")
        ]
    if isinstance(value, Mapping):
        return {
            str(key): to_jsonable(item, _depth=_depth + 1)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple, set, frozenset)):
        return [to_jsonable(item, _depth=_depth + 1) for item in value]
    # Pandas extension scalars (e.g. numpy-backed string values).
    if hasattr(value, "item") and callable(value.item):
        try:
            return to_jsonable(value.item(), _depth=_depth + 1)
        except (ValueError, TypeError):
            pass
    return str(value)


def dumps_json(value: Any, *, indent: int | None = 2) -> str:
    """Serialise ``value`` as strict JSON (never emits NaN/Infinity)."""
    return json.dumps(
        to_jsonable(value),
        indent=indent,
        ensure_ascii=False,
        allow_nan=False,
    )


def write_json(path: str | Path, value: Any, *, indent: int | None = 2) -> Path:
    """Atomically write strict JSON to ``path``."""
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    payload = dumps_json(value, indent=indent) + "\n"
    fd, temporary = tempfile.mkstemp(
        prefix=f".{destination.name}.", dir=str(destination.parent)
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(payload)
        os.replace(temporary, destination)
    except BaseException:
        Path(temporary).unlink(missing_ok=True)
        raise
    return destination


def read_json(path: str | Path) -> Any:
    """Read a UTF-8 JSON document."""
    return json.loads(Path(path).read_text(encoding="utf-8"))


def records(rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Convert mapping rows into strict-JSON records."""
    return [to_jsonable(dict(row)) for row in rows]


def dataframe_preview(df: pd.DataFrame, limit: int = 20) -> list[dict[str, Any]]:
    """Return at most ``limit`` rows as strict-JSON records."""
    if limit < 0:
        raise ValueError("limit must be non-negative")
    return records(df.head(limit).to_dict(orient="records"))
