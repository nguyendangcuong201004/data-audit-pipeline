"""Static (Matplotlib/Seaborn) and interactive (Plotly) chart generation.

Charts are selected from Auto-EDA chart specifications or from a safe default
set. Every function writes an artifact and returns metadata; failures for an
individual chart are reported by :func:`generate_standard_charts` instead of
aborting a whole report.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns

from .schema import infer_schema


class VisualizationError(ValueError):
    """A chart cannot be produced for the requested data."""


@dataclass(frozen=True)
class ChartArtifact:
    id: str
    kind: str
    columns: tuple[str, ...]
    title: str
    path: str
    format: str
    size_bytes: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "kind": self.kind,
            "columns": list(self.columns),
            "title": self.title,
            "path": self.path,
            "format": self.format,
            "size_bytes": self.size_bytes,
        }


def _output_dir(path: str | Path) -> Path:
    directory = Path(path)
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def _require_columns(df: pd.DataFrame, columns: Sequence[str]) -> None:
    missing = [column for column in columns if column not in df.columns]
    if missing:
        raise VisualizationError(f"chart columns not found: {missing}")


def _numeric(df: pd.DataFrame, column: str) -> pd.Series:
    _require_columns(df, [column])
    return pd.to_numeric(df[column], errors="coerce").replace([np.inf, -np.inf], np.nan).dropna()


def _save_figure(fig: plt.Figure, path: Path) -> Path:
    fig.tight_layout()
    fig.savefig(path, dpi=120, bbox_inches="tight")
    plt.close(fig)
    return path


def save_histogram(df: pd.DataFrame, column: str, path: str | Path, *, bins: int = 20) -> Path:
    values = _numeric(df, column)
    if values.empty:
        raise VisualizationError(f"column {column!r} has no numeric values")
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    fig, ax = plt.subplots(figsize=(7, 4))
    sns.histplot(values, bins=bins, kde=len(values) > 2, ax=ax, color="#2c6e91")
    ax.set_title(f"Distribution of {column}")
    ax.set_xlabel(column)
    ax.set_ylabel("Count")
    return _save_figure(fig, destination)


def save_boxplot(df: pd.DataFrame, column: str, path: str | Path) -> Path:
    values = _numeric(df, column)
    if values.empty:
        raise VisualizationError(f"column {column!r} has no numeric values")
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    fig, ax = plt.subplots(figsize=(7, 4))
    sns.boxplot(x=values, ax=ax, color="#8a4baf")
    ax.set_title(f"Boxplot of {column}")
    ax.set_xlabel(column)
    return _save_figure(fig, destination)


def save_violin(df: pd.DataFrame, column: str, path: str | Path) -> Path:
    values = _numeric(df, column)
    if values.empty:
        raise VisualizationError(f"column {column!r} has no numeric values")
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    fig, ax = plt.subplots(figsize=(7, 4))
    sns.violinplot(x=values, ax=ax, color="#4b8f8a")
    ax.set_title(f"Violin plot of {column}")
    ax.set_xlabel(column)
    return _save_figure(fig, destination)


def save_bar(df: pd.DataFrame, column: str, path: str | Path, *, top_n: int = 15) -> Path:
    _require_columns(df, [column])
    counts = df[column].dropna().astype(str).value_counts().head(top_n)
    if counts.empty:
        raise VisualizationError(f"column {column!r} has no non-null values")
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    fig, ax = plt.subplots(figsize=(8, 4.5))
    sns.barplot(x=counts.values, y=counts.index, ax=ax, color="#2c6e91")
    ax.set_title(f"Top {len(counts)} categories in {column}")
    ax.set_xlabel("Count")
    ax.set_ylabel(column)
    return _save_figure(fig, destination)


def save_count(df: pd.DataFrame, column: str, path: str | Path) -> Path:
    _require_columns(df, [column])
    values = df[column].dropna().astype(str)
    if values.empty:
        raise VisualizationError(f"column {column!r} has no non-null values")
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    fig, ax = plt.subplots(figsize=(8, 4.5))
    order = values.value_counts().head(15).index
    sns.countplot(y=values, order=order, ax=ax, color="#2c6e91")
    ax.set_title(f"Count plot of {column}")
    return _save_figure(fig, destination)


def save_scatter(
    df: pd.DataFrame, x: str, y: str, path: str | Path, *, max_points: int = 5000
) -> Path:
    paired = df[[x, y]].apply(pd.to_numeric, errors="coerce").replace([np.inf, -np.inf], np.nan).dropna()
    if len(paired) < 2:
        raise VisualizationError("scatter requires at least 2 complete numeric pairs")
    if len(paired) > max_points:
        paired = paired.sample(max_points, random_state=42)
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    fig, ax = plt.subplots(figsize=(6.5, 5))
    sns.scatterplot(data=paired, x=x, y=y, ax=ax, alpha=0.6, color="#2c6e91")
    ax.set_title(f"{y} vs {x}")
    return _save_figure(fig, destination)


def _period_series(dates: pd.Series) -> tuple[pd.Series, str]:
    parsed = pd.to_datetime(dates, errors="coerce")
    if isinstance(parsed.dtype, pd.DatetimeTZDtype):
        parsed = parsed.dt.tz_convert("UTC").dt.tz_localize(None)
    parsed = parsed.dropna()
    if parsed.empty:
        raise VisualizationError("no parseable dates for line chart")
    span = max((parsed.max() - parsed.min()).days, 1)
    frequency = "D" if span <= 60 else "W" if span <= 365 else "MS"
    return parsed, frequency


def save_line(
    df: pd.DataFrame,
    date_column: str,
    value_column: str | None,
    path: str | Path,
) -> Path:
    _require_columns(df, [date_column])
    dates, frequency = _period_series(df[date_column])
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    working = pd.DataFrame({"date": pd.to_datetime(df[date_column], errors="coerce")})
    working = working.loc[working["date"].notna()]
    if isinstance(working["date"].dtype, pd.DatetimeTZDtype):
        working["date"] = working["date"].dt.tz_convert("UTC").dt.tz_localize(None)
    if value_column is None:
        series = working.set_index("date").resample(frequency).size()
        label = "Row count"
        title = f"Record count over {date_column}"
    else:
        _require_columns(df, [value_column])
        working[value_column] = pd.to_numeric(df[value_column], errors="coerce")
        working[value_column] = working[value_column].replace([np.inf, -np.inf], np.nan)
        series = working.set_index("date").resample(frequency)[value_column].mean()
        label = f"Mean {value_column}"
        title = f"Mean {value_column} over {date_column}"
    series = series.dropna()
    if series.empty:
        raise VisualizationError("no data points for line chart")
    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.plot(series.index, series.values, marker="o", color="#2c6e91")
    ax.set_title(title)
    ax.set_ylabel(label)
    ax.tick_params(axis="x", rotation=20)
    return _save_figure(fig, destination)


def save_heatmap(
    df: pd.DataFrame,
    columns: Sequence[str],
    path: str | Path,
    *,
    method: str = "pearson",
) -> Path:
    numeric = df.loc[:, list(columns)].apply(pd.to_numeric, errors="coerce")
    numeric = numeric.replace([np.inf, -np.inf], np.nan)
    if numeric.shape[1] < 2 or numeric.dropna(how="all").empty:
        raise VisualizationError("heatmap requires at least 2 numeric columns")
    correlation = numeric.corr(method=method)
    if correlation.dropna(how="all").empty:
        raise VisualizationError("correlation matrix is empty")
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    fig, ax = plt.subplots(figsize=(max(6, len(columns) * 0.8), max(5, len(columns) * 0.7)))
    sns.heatmap(
        correlation,
        annot=True,
        fmt=".2f",
        cmap="vlag",
        center=0,
        vmin=-1,
        vmax=1,
        ax=ax,
        square=True,
        cbar_kws={"shrink": 0.8},
    )
    ax.set_title("Correlation heatmap")
    return _save_figure(fig, destination)


def save_missingness(df: pd.DataFrame, columns: Sequence[str], path: str | Path) -> Path:
    selected = [column for column in columns if column in df.columns]
    if not selected:
        raise VisualizationError("no columns available for missingness chart")
    missing = (df[selected].isna().mean() * 100).sort_values(ascending=False)
    missing = missing[missing > 0]
    if missing.empty:
        raise VisualizationError("dataset has no missing values")
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    fig, ax = plt.subplots(figsize=(8, max(3.5, len(missing) * 0.35)))
    sns.barplot(x=missing.values, y=missing.index, ax=ax, color="#c0504d")
    ax.set_xlabel("Missing (%)")
    ax.set_title("Missing values by column")
    ax.set_xlim(0, 100)
    return _save_figure(fig, destination)


def generate_chart(
    df: pd.DataFrame,
    spec: Mapping[str, Any],
    output_dir: str | Path,
    *,
    index: int = 0,
) -> ChartArtifact:
    """Generate one static chart from an EDA chart specification."""
    kind = str(spec.get("kind", ""))
    columns = [str(column) for column in spec.get("columns", [])]
    chart_id = str(spec.get("id") or f"chart_{index + 1:03d}")
    title = str(spec.get("title") or f"{kind} chart")
    directory = _output_dir(output_dir)
    destination = directory / f"{chart_id}.png"
    if kind == "histogram":
        _require_columns(df, columns[:1])
        save_histogram(df, columns[0], destination)
    elif kind == "boxplot":
        _require_columns(df, columns[:1])
        save_boxplot(df, columns[0], destination)
    elif kind == "violin":
        _require_columns(df, columns[:1])
        save_violin(df, columns[0], destination)
    elif kind == "bar":
        _require_columns(df, columns[:1])
        save_bar(df, columns[0], destination)
    elif kind == "count":
        _require_columns(df, columns[:1])
        save_count(df, columns[0], destination)
    elif kind == "scatter":
        _require_columns(df, columns[:2])
        save_scatter(df, columns[0], columns[1], destination)
    elif kind == "line":
        _require_columns(df, columns[:1])
        save_line(df, columns[0], columns[1] if len(columns) > 1 else None, destination)
    elif kind == "heatmap":
        save_heatmap(df, columns, destination)
    elif kind == "missingness":
        save_missingness(df, columns, destination)
    else:
        raise VisualizationError(f"unsupported chart kind {kind!r}")
    if not destination.exists():
        raise VisualizationError(f"chart was not written: {destination}")
    return ChartArtifact(
        id=chart_id,
        kind=kind,
        columns=tuple(columns),
        title=title,
        path=str(destination),
        format="png",
        size_bytes=destination.stat().st_size,
    )


def default_chart_specs(df: pd.DataFrame, *, limit: int = 20) -> list[dict[str, Any]]:
    """Choose a safe default chart set from the inferred schema."""
    schema = infer_schema(df)
    specs: list[dict[str, Any]] = []

    def add(kind: str, columns: list[str], title: str) -> None:
        if len(specs) >= limit:
            return
        specs.append(
            {
                "id": f"chart_{len(specs) + 1:03d}",
                "kind": kind,
                "columns": columns,
                "title": title,
            }
        )

    numeric = schema.names("numeric")
    categorical = [column for column in schema.names() if schema.column(column).semantic_type in {"categorical", "text"}]
    datetimes = schema.names("datetime")
    for column in numeric[:6]:
        add("histogram", [column], f"Distribution of {column}")
    for column in categorical[:6]:
        add("bar", [column], f"Top categories in {column}")
    if len(numeric) >= 2:
        add("heatmap", numeric[:10], "Correlation heatmap")
    if datetimes and numeric:
        add("line", [datetimes[0], numeric[0]], f"Trend of {numeric[0]}")
    missing = [column for column in df.columns if df[column].isna().any()]
    if missing:
        add("missingness", missing[:20], "Missing values by column")
    for left, right in [(numeric[0], numeric[1])] if len(numeric) >= 2 else []:
        add("scatter", [left, right], f"{right} vs {left}")
    return specs


def generate_standard_charts(
    df: pd.DataFrame,
    output_dir: str | Path,
    specs: Sequence[Mapping[str, Any]] | None = None,
    *,
    interactive: bool = True,
) -> dict[str, Any]:
    """Generate a set of charts, isolating per-chart failures."""
    chart_specs = list(specs) if specs is not None else default_chart_specs(df)
    static_artifacts: list[ChartArtifact] = []
    interactive_artifacts: list[ChartArtifact] = []
    failures: list[dict[str, Any]] = []
    static_dir = _output_dir(Path(output_dir) / "static")
    for index, spec in enumerate(chart_specs):
        try:
            static_artifacts.append(generate_chart(df, spec, static_dir, index=index))
        except (VisualizationError, ValueError, TypeError, KeyError) as exc:
            failures.append({"spec": dict(spec), "error": str(exc)})
    if interactive:
        interactive_dir = _output_dir(Path(output_dir) / "interactive")
        for index, spec in enumerate(chart_specs):
            if spec.get("kind") not in {"histogram", "bar", "scatter", "heatmap", "line", "boxplot", "missingness"}:
                continue
            try:
                artifact = generate_interactive_chart(df, spec, interactive_dir, index=index)
                interactive_artifacts.append(artifact)
            except (VisualizationError, ValueError, TypeError, KeyError) as exc:
                failures.append({"spec": dict(spec), "error": f"interactive: {exc}"})
    return {
        "static": [artifact.to_dict() for artifact in static_artifacts],
        "interactive": [artifact.to_dict() for artifact in interactive_artifacts],
        "failures": failures,
        "requested": len(chart_specs),
    }


# ---------------------------------------------------------------------------
# Plotly interactive charts
# ---------------------------------------------------------------------------
def generate_interactive_chart(
    df: pd.DataFrame,
    spec: Mapping[str, Any],
    output_dir: str | Path,
    *,
    index: int = 0,
) -> ChartArtifact:
    """Generate a Plotly HTML artifact from a chart specification."""
    import plotly.express as px

    kind = str(spec.get("kind", ""))
    columns = [str(column) for column in spec.get("columns", [])]
    chart_id = str(spec.get("id") or f"chart_{index + 1:03d}")
    title = str(spec.get("title") or f"{kind} chart")
    destination = Path(output_dir) / f"{chart_id}.html"
    destination.parent.mkdir(parents=True, exist_ok=True)
    _require_columns(df, columns)
    try:
        if kind == "histogram":
            values = _numeric(df, columns[0])
            if values.empty:
                raise VisualizationError("no numeric values")
            fig = px.histogram(pd.DataFrame({columns[0]: values}), x=columns[0], title=title)
        elif kind == "bar":
            counts = df[columns[0]].dropna().astype(str).value_counts().head(15).reset_index()
            counts.columns = [columns[0], "count"]
            if counts.empty:
                raise VisualizationError("no categorical values")
            fig = px.bar(counts, x="count", y=columns[0], orientation="h", title=title)
        elif kind == "scatter":
            paired = df[[columns[0], columns[1]]].apply(pd.to_numeric, errors="coerce").dropna()
            if len(paired) < 2:
                raise VisualizationError("need at least 2 pairs")
            if len(paired) > 5000:
                paired = paired.sample(5000, random_state=42)
            fig = px.scatter(paired, x=columns[0], y=columns[1], title=title, opacity=0.6)
        elif kind == "heatmap":
            numeric = df.loc[:, columns].apply(pd.to_numeric, errors="coerce")
            correlation = numeric.corr()
            if correlation.empty:
                raise VisualizationError("empty correlation matrix")
            fig = px.imshow(
                correlation,
                text_auto=".2f",
                color_continuous_scale="RdBu_r",
                zmin=-1,
                zmax=1,
                title=title,
            )
        elif kind == "line":
            dates, frequency = _period_series(df[columns[0]])
            frame = pd.DataFrame({"date": pd.to_datetime(df[columns[0]], errors="coerce")})
            frame = frame.loc[frame["date"].notna()]
            if isinstance(frame["date"].dtype, pd.DatetimeTZDtype):
                frame["date"] = frame["date"].dt.tz_convert("UTC").dt.tz_localize(None)
            if len(columns) > 1:
                frame["value"] = pd.to_numeric(df[columns[1]], errors="coerce")
                series = frame.set_index("date").resample(frequency)["value"].mean()
                label = f"Mean {columns[1]}"
            else:
                series = frame.set_index("date").resample(frequency).size()
                label = "Row count"
            series = series.dropna().reset_index()
            series.columns = ["date", label]
            fig = px.line(series, x="date", y=label, markers=True, title=title)
        elif kind == "boxplot":
            values = _numeric(df, columns[0])
            if values.empty:
                raise VisualizationError("no numeric values")
            fig = px.box(pd.DataFrame({columns[0]: values}), y=columns[0], title=title)
        elif kind == "missingness":
            selected = [column for column in columns if column in df.columns]
            missing = (df[selected].isna().mean() * 100).sort_values(ascending=False)
            missing = missing[missing > 0].reset_index()
            missing.columns = ["column", "missing_pct"]
            if missing.empty:
                raise VisualizationError("dataset has no missing values")
            fig = px.bar(
                missing,
                x="missing_pct",
                y="column",
                orientation="h",
                title=title,
                range_x=[0, 100],
            )
        else:
            raise VisualizationError(f"unsupported interactive chart kind {kind!r}")
    except (ValueError, TypeError, KeyError) as exc:
        if isinstance(exc, VisualizationError):
            raise
        raise VisualizationError(f"interactive chart failed: {exc}") from exc
    fig.write_html(destination, include_plotlyjs="cdn", full_html=True)
    plt.close("all")
    if not destination.exists():
        raise VisualizationError(f"interactive chart was not written: {destination}")
    return ChartArtifact(
        id=chart_id,
        kind=kind,
        columns=tuple(columns),
        title=title,
        path=str(destination),
        format="html",
        size_bytes=destination.stat().st_size,
    )


def relative_chart_path(chart: Mapping[str, Any], output_dir: str | Path) -> str:
    """Return a safe relative path for embedding a chart in an HTML report."""
    path = Path(str(chart.get("path", ""))).resolve()
    root = Path(output_dir).resolve()
    try:
        return os.path.relpath(path, root)
    except ValueError:  # pragma: no cover - different Windows drives
        return path.name
