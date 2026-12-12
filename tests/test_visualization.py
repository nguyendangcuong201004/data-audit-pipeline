from __future__ import annotations

from pathlib import Path

import pandas as pd

from src.visualization import (
    generate_interactive_chart,
    generate_standard_charts,
    save_bar,
    save_count,
    save_histogram,
    save_violin,
)


def test_static_individual_charts(tmp_path: Path) -> None:
    df = pd.DataFrame({"amount": [1.0, 2.0, 3.0], "country": ["VN", "US", "VN"]})
    assert save_histogram(df, "amount", tmp_path / "hist.png").exists()
    assert save_violin(df, "amount", tmp_path / "violin.png").exists()
    assert save_bar(df, "country", tmp_path / "bar.png").exists()
    assert save_count(df, "country", tmp_path / "count.png").exists()


def test_standard_charts_all_kinds(tmp_path: Path) -> None:
    df = pd.DataFrame(
        {
            "date": pd.date_range("2026-01-01", periods=6, freq="D").astype(str),
            "amount": [1.0, 2.0, 3.0, 4.0, None, 6.0],
            "quantity": [1, 2, 3, 4, 5, 6],
            "country": ["VN", "US", "VN", "UK", "US", None],
        }
    )
    specs = [
        {"id": "c1", "kind": "histogram", "columns": ["amount"], "title": "Histogram"},
        {"id": "c2", "kind": "boxplot", "columns": ["amount"], "title": "Box"},
        {"id": "c3", "kind": "bar", "columns": ["country"], "title": "Bar"},
        {"id": "c4", "kind": "scatter", "columns": ["amount", "quantity"], "title": "Scatter"},
        {"id": "c5", "kind": "heatmap", "columns": ["amount", "quantity"], "title": "Heatmap"},
        {"id": "c6", "kind": "line", "columns": ["date", "amount"], "title": "Line"},
        {"id": "c7", "kind": "missingness", "columns": ["amount", "country"], "title": "Missing"},
    ]
    result = generate_standard_charts(df, tmp_path / "charts", specs=specs, interactive=True)
    assert len(result["static"]) == 7
    assert len(result["interactive"]) == 7
    assert not result["failures"]
    for item in result["static"] + result["interactive"]:
        assert Path(item["path"]).exists()
        assert item["size_bytes"] > 0


def test_interactive_html_written(tmp_path: Path) -> None:
    df = pd.DataFrame({"amount": [1, 2, 3], "quantity": [2, 4, 6]})
    artifact = generate_interactive_chart(
        df,
        {"id": "scatter", "kind": "scatter", "columns": ["amount", "quantity"], "title": "Scatter"},
        tmp_path,
    )
    text = Path(artifact.path).read_text(encoding="utf-8")
    assert "Scatter" in text
    assert "plotly" in text.lower()


def test_chart_failure_is_isolated(tmp_path: Path) -> None:
    df = pd.DataFrame({"amount": [1, 2, 3]})
    result = generate_standard_charts(
        df,
        tmp_path,
        specs=[{"id": "bad", "kind": "bar", "columns": ["missing"], "title": "Bad"}],
        interactive=False,
    )
    assert result["static"] == []
    assert result["failures"]
