from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pandas as pd


def _run(*args: str, cwd: Path | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "src.cli", *args],
        cwd=cwd or Path(__file__).resolve().parent.parent,
        capture_output=True,
        text=True,
        timeout=120,
    )


def test_cli_help() -> None:
    result = _run("--help")
    assert result.returncode == 0
    assert "ingest" in result.stdout
    assert "spark" in result.stdout


def test_cli_quality_and_profile(tmp_path: Path) -> None:
    csv = tmp_path / "data.csv"
    pd.DataFrame({"a": [1, 2], "b": ["x", "y"]}).to_csv(csv, index=False)
    quality = _run("quality", "--input", str(csv))
    assert quality.returncode == 0, quality.stderr
    assert "quality_score" in json.loads(quality.stdout)
    profile = _run("profile", "--input", str(csv))
    assert profile.returncode == 0, profile.stderr
    assert json.loads(profile.stdout)["row_count"] == 2


def test_cli_ingest_and_clean(tmp_path: Path) -> None:
    csv = tmp_path / "data.csv"
    pd.DataFrame({"id": [1, 2], "amount": [10.0, None]}).to_csv(csv, index=False)
    output = tmp_path / "out.parquet"
    ingest = _run("ingest", "--input", str(csv), "--output", str(output), "--output-format", "parquet")
    assert ingest.returncode == 0, ingest.stderr
    assert output.exists()
    config = tmp_path / "config.json"
    config.write_text(json.dumps({"missing": {"amount": "median"}}), encoding="utf-8")
    clean = _run("clean", "--input", str(csv), "--config", str(config))
    assert clean.returncode == 0, clean.stderr
    payload = json.loads(clean.stdout)
    assert payload["report"]["output_rows"] == 2


def test_cli_eda_and_report(tmp_path: Path) -> None:
    csv = tmp_path / "data.csv"
    pd.DataFrame(
        {
            "date": pd.date_range("2026-01-01", periods=10).astype(str),
            "amount": range(10),
            "country": ["VN", "US"] * 5,
        }
    ).to_csv(csv, index=False)
    eda_output = tmp_path / "eda.json"
    eda = _run("eda", "--input", str(csv), "--output", str(eda_output))
    assert eda.returncode == 0, eda.stderr
    assert eda_output.exists()
    assert "overview" in json.loads(eda.stdout)

    report_dir = tmp_path / "report"
    report = _run(
        "report",
        "--input",
        str(csv),
        "--output-dir",
        str(report_dir),
        "--no-interactive",
        "--no-optional-profilers",
    )
    assert report.returncode == 0, report.stderr
    payload = json.loads(report.stdout)
    for path in payload["artifacts"].values():
        assert Path(path).exists()
