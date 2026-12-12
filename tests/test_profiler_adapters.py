from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from src.profiler_adapters import (
    ProfilerUnavailable,
    available_profilers,
    generate_optional_reports,
    generate_sweetviz_report,
    generate_ydata_report,
)


@pytest.fixture
def frame() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "amount": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
            "country": ["VN", "US", "VN", "UK", "US", "VN"],
            "active": [True, False, True, True, False, True],
        }
    )


@pytest.mark.profiling
def test_ydata_adapter(frame: pd.DataFrame, tmp_path: Path) -> None:
    pytest.importorskip("ydata_profiling")
    path = generate_ydata_report(frame, tmp_path / "ydata.html", title="Test profile")
    assert path.exists() and path.stat().st_size > 1000


@pytest.mark.profiling
def test_sweetviz_adapter(frame: pd.DataFrame, tmp_path: Path) -> None:
    pytest.importorskip("sweetviz")
    path = generate_sweetviz_report(frame, tmp_path / "sweetviz.html")
    assert path.exists() and path.stat().st_size > 1000


@pytest.mark.profiling
def test_optional_reports_do_not_raise(frame: pd.DataFrame, tmp_path: Path) -> None:
    result = generate_optional_reports(frame, tmp_path, sample_rows=5)
    assert set(result) == {"available", "reports", "errors", "sampling", "note"}
    assert result["sampling"]["sampled"] is True
    for path in result["reports"].values():
        assert Path(path).exists()


def test_available_profilers_shape() -> None:
    result = available_profilers()
    assert set(result) == {"ydata_profiling", "sweetviz"}
    assert all(isinstance(value, bool) for value in result.values())
