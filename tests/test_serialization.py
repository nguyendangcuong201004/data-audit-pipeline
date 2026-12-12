from __future__ import annotations

import json
import math
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.serialization import (
    dataframe_preview,
    dumps_json,
    read_json,
    to_jsonable,
    write_json,
)


def test_nan_and_infinity_become_null() -> None:
    payload = to_jsonable({"nan": float("nan"), "inf": float("inf"), "neg": -np.inf})
    assert payload == {"nan": None, "inf": None, "neg": None}
    assert json.loads(dumps_json(payload)) == {"nan": None, "inf": None, "neg": None}


def test_numpy_and_pandas_scalars() -> None:
    payload = to_jsonable(
        {
            "numpy_int": np.int64(3),
            "numpy_float": np.float64(1.5),
            "boolean": np.bool_(True),
            "timestamp": pd.Timestamp("2026-01-01"),
            "date": datetime(2026, 1, 1),
            "series": pd.Series([1, 2]),
        }
    )
    assert payload["numpy_int"] == 3
    assert payload["numpy_float"] == 1.5
    assert payload["boolean"] is True
    assert payload["timestamp"].startswith("2026-01-01")
    assert payload["series"] == [1, 2]


def test_dataclass_and_dataframe() -> None:
    @dataclass
    class Example:
        value: float

    assert to_jsonable(Example(float("nan"))) == {"value": None}
    frame = pd.DataFrame({"a": [1, np.nan], "b": ["x", "y"]})
    preview = dataframe_preview(frame, 5)
    assert preview[1]["a"] is None


def test_atomic_json_roundtrip(tmp_path: Path) -> None:
    path = write_json(tmp_path / "nested" / "data.json", {"value": np.int64(1)})
    assert read_json(path) == {"value": 1}
    assert not list(path.parent.glob(".data.json.*"))


def test_strict_dumps_rejects_unknown_nested_nan() -> None:
    text = dumps_json({"value": float("nan")})
    assert "NaN" not in text
    assert json.loads(text)["value"] is None


def test_depth_guard() -> None:
    payload: dict = {}
    current = payload
    for _ in range(110):
        current["child"] = {}
        current = current["child"]
    with pytest.raises(ValueError, match="nesting"):
        to_jsonable(payload)
