"""Optional third-party profiler adapters.

The core Auto-EDA engine never imports these packages. Adapters are isolated
so a missing or failing optional dependency cannot break the main application.
"""
from __future__ import annotations

import importlib.util
import logging
from pathlib import Path
from typing import Any

import pandas as pd

log = logging.getLogger("profiler_adapters")


class ProfilerUnavailable(RuntimeError):
    """The optional profiler is not installed or failed to run."""


def available_profilers() -> dict[str, bool]:
    """Report whether each optional profiler is importable."""
    return {
        "ydata_profiling": importlib.util.find_spec("ydata_profiling") is not None,
        "sweetviz": importlib.util.find_spec("sweetviz") is not None,
    }


def generate_ydata_report(
    df: pd.DataFrame,
    path: str | Path,
    *,
    title: str = "Dataset profile",
) -> Path:
    """Generate a ydata-profiling HTML report."""
    try:
        from ydata_profiling import ProfileReport
    except ImportError as exc:  # pragma: no cover - optional dependency
        raise ProfilerUnavailable(
            "ydata-profiling is not installed; install requirements-profiling.txt"
        ) from exc
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    try:
        profile = ProfileReport(
            df,
            title=title,
            minimal=True,
            progress_bar=False,
        )
        profile.to_file(destination)
    except Exception as exc:  # noqa: BLE001 - adapter boundary
        raise ProfilerUnavailable(f"ydata-profiling failed: {exc}") from exc
    if not destination.exists():
        raise ProfilerUnavailable("ydata-profiling did not produce an output file")
    return destination


def generate_sweetviz_report(
    df: pd.DataFrame,
    path: str | Path,
    *,
    target: str | None = None,
) -> Path:
    """Generate a Sweetviz HTML report."""
    try:
        import sweetviz as sv
    except ImportError as exc:  # pragma: no cover - optional dependency
        raise ProfilerUnavailable(
            "sweetviz is not installed; install requirements-profiling.txt"
        ) from exc
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    try:
        report = sv.analyze(df, target_feat=target) if target else sv.analyze(df)
        report.show_html(filepath=str(destination), open_browser=False)
    except Exception as exc:  # noqa: BLE001 - adapter boundary
        raise ProfilerUnavailable(f"sweetviz failed: {exc}") from exc
    if not destination.exists():
        raise ProfilerUnavailable("sweetviz did not produce an output file")
    return destination


def generate_optional_reports(
    df: pd.DataFrame,
    output_dir: str | Path,
    *,
    target: str | None = None,
    sample_rows: int | None = None,
) -> dict[str, Any]:
    """Attempt each installed profiler and return paths/errors separately."""
    directory = Path(output_dir)
    directory.mkdir(parents=True, exist_ok=True)
    data = df
    sampling: dict[str, Any] = {"sampled": False, "rows": int(len(df))}
    if sample_rows is not None and len(df) > sample_rows:
        data = df.sample(sample_rows, random_state=42)
        sampling = {
            "sampled": True,
            "rows": int(len(data)),
            "source_rows": int(len(df)),
            "random_seed": 42,
        }
    availability = available_profilers()
    reports: dict[str, str] = {}
    errors: dict[str, str] = {}
    if availability["ydata_profiling"]:
        try:
            reports["ydata_profiling"] = str(
                generate_ydata_report(data, directory / "ydata_profile.html")
            )
        except ProfilerUnavailable as exc:
            errors["ydata_profiling"] = str(exc)
            log.warning("ydata-profiling adapter failed: %s", exc)
    if availability["sweetviz"]:
        try:
            reports["sweetviz"] = str(
                generate_sweetviz_report(
                    data, directory / "sweetviz_report.html", target=target
                )
            )
        except ProfilerUnavailable as exc:
            errors["sweetviz"] = str(exc)
            log.warning("sweetviz adapter failed: %s", exc)
    return {
        "available": availability,
        "reports": reports,
        "errors": errors,
        "sampling": sampling,
        "note": "Third-party profiler output is optional and not used by the core Auto-EDA engine.",
    }
