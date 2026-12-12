from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

from src.eda import analyze_dataset
from src.report import build_eda_report, build_full_eda_report
from src.visualization import generate_standard_charts


def _frame() -> pd.DataFrame:
    rng = np.random.default_rng(3)
    return pd.DataFrame(
        {
            "date": pd.date_range("2026-01-01", periods=80, freq="D").astype(str),
            "amount": rng.random(80) * 100,
            "country": rng.choice(["VN", "US", "UK"], 80),
            "segment": rng.choice(["a", "b"], 80),
        }
    )


def test_full_report_artifacts(tmp_path: Path) -> None:
    result = build_full_eda_report(
        _frame(),
        tmp_path,
        dataset_name="demo <script>alert(1)</script>",
        include_optional_profilers=False,
        include_interactive=True,
    )
    artifacts = result["artifacts"]
    for path in artifacts.values():
        assert Path(path).exists()
    html = Path(artifacts["html"]).read_text(encoding="utf-8")
    assert "<script>alert(1)</script>" not in html
    assert "&lt;script&gt;" in html
    assert "charts/static" in html
    json_text = Path(artifacts["json"]).read_text(encoding="utf-8")
    payload = json.loads(json_text)
    assert "eda" in payload and "charts" in payload
    assert "NaN" not in json_text and "Infinity" not in json_text
    markdown = Path(artifacts["markdown"]).read_text(encoding="utf-8")
    assert "# Auto-EDA report" in markdown
    assert "## Generated insights" in markdown


def test_build_eda_report_without_charts(tmp_path: Path) -> None:
    eda = analyze_dataset(_frame(), {"sample_size": 40})
    artifacts = build_eda_report(eda, output_dir=tmp_path, dataset_name="no-charts")
    html = Path(artifacts.html).read_text(encoding="utf-8")
    assert "No static charts were generated" in html


def test_chart_manifest_paths_are_relative(tmp_path: Path) -> None:
    df = _frame()
    eda = analyze_dataset(df, {"sample_size": 50})
    charts = generate_standard_charts(df, tmp_path / "charts", specs=eda["charts"], interactive=False)
    artifacts = build_eda_report(eda, output_dir=tmp_path, dataset_name="demo", charts=charts)
    payload = json.loads(Path(artifacts.json).read_text(encoding="utf-8"))
    for chart in payload["charts"]["static"]:
        assert not Path(chart["relative_path"]).is_absolute()
