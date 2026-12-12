"""Generates a reproducible Markdown analytical report plus supporting
charts, from the outputs of quality/profiling/anomaly/product analysis.

Answers, in order: what the data contains, whether it is reliable, what
problems exist, what patterns/statistics exist, what product/business
insight follows, and what action the analysis suggests.
"""
from __future__ import annotations

import html
import json
import os
import tempfile
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping, Sequence

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

from .config import OUTPUTS_DIR
from .quality import QualityReport
from .serialization import write_json


def _save_funnel_chart(funnel_table: pd.DataFrame, path: Path) -> None:
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.bar(funnel_table["stage"].astype(str), funnel_table["users"], color="#2c6e91")
    for i, row in funnel_table.iterrows():
        ax.text(i, row["users"], f"{row['pct_of_top']:.0f}%", ha="center", va="bottom", fontsize=9)
    ax.set_title("Sign-up funnel (synthetic data): users reaching each stage")
    ax.set_ylabel("Users")
    plt.xticks(rotation=20, ha="right")
    fig.tight_layout()
    fig.savefig(path, dpi=120)
    plt.close(fig)


def _save_quality_chart(quality_report: QualityReport, path: Path) -> None:
    dims = {
        "Completeness": quality_report.completeness["overall_pct"],
        "Validity": quality_report.validity["overall_pct"],
        "Uniqueness": round(100 - quality_report.uniqueness["duplicate_row_pct"], 2),
        "Consistency": quality_report.consistency["overall_pct"],
    }
    if quality_report.timeliness.get("overall_pct") is not None:
        dims["Timeliness"] = quality_report.timeliness["overall_pct"]

    fig, ax = plt.subplots(figsize=(6, 4))
    ax.bar(dims.keys(), dims.values(), color="#8a4baf")
    ax.set_ylim(0, 100)
    ax.set_ylabel("Score (%)")
    ax.set_title("Data quality by dimension: job_postings.csv")
    plt.xticks(rotation=20, ha="right")
    fig.tight_layout()
    fig.savefig(path, dpi=120)
    plt.close(fig)


def build_report(quality_report: QualityReport, profile: dict, anomalies: dict, product: dict) -> Path:
    OUTPUTS_DIR.mkdir(parents=True, exist_ok=True)
    quality_chart_path = OUTPUTS_DIR / "quality_by_dimension.png"
    funnel_chart_path = OUTPUTS_DIR / "funnel_chart.png"
    _save_quality_chart(quality_report, quality_chart_path)
    _save_funnel_chart(product["funnel_overall"], funnel_chart_path)

    funnel_table = product["funnel_overall"]
    exp_lines = []
    for res in product["experiment_results"]:
        if "error" in res:
            continue
        if res.get("p_value") is None or res.get("relative_uplift_pct") is None:
            continue
        exp_lines.append(
            f"- **{res['outcome_metric']}**: control {res['rate_a']:.2%} vs treatment "
            f"{res['rate_b']:.2%} ({res['absolute_difference']:+.2%} abs, "
            f"{res['relative_uplift_pct']:+.1f}% relative), p={res['p_value']:.4f} "
            f"({'significant' if res['significant_at_alpha'] else 'not significant'} at alpha=0.05)"
        )

    seg_value = product["segment_value"]
    top_segment = seg_value["revenue_per_user"].idxmax()
    incentive = product["incentive_profitability"]

    lines = [
        f"# Analytical Report — Data Audit & Analytics Pipeline",
        f"_Generated {datetime.now().isoformat(timespec='seconds')}_",
        "",
        "## 1. What does the data contain?",
        f"- `job_postings.csv`: {profile['row_count']} rows, {profile['column_count']} columns "
        f"({profile['duplicate_rows']} exact duplicate rows).",
        "- Synthetic product dataset: 5,000 users through a 5-stage sign-up funnel "
        "(signup → verification → activation → first transaction → day-30 retention), "
        "with an A/B onboarding experiment and a linked transactions table for unit economics. "
        "**This product dataset is synthetic and generated for demonstration.**",
        "",
        "## 2. Is the data reliable?",
        f"- Overall quality score: **{quality_report.quality_score}/100** "
        f"(completeness {quality_report.completeness['overall_pct']}%, "
        f"validity {quality_report.validity['overall_pct']}%, "
        f"duplicate rows {quality_report.uniqueness['duplicate_row_pct']}%, "
        f"consistency {quality_report.consistency['overall_pct']}%).",
        f"![Data quality by dimension]({quality_chart_path.name})",
        "",
        "## 3. What problems were detected?",
        f"- Anomaly detection on `salary` (IQR + z-score): {anomalies['rows_flagged']} / "
        f"{anomalies['total_rows']} rows flagged ({anomalies['flagged_pct']}%).",
        f"- {quality_report.uniqueness['duplicate_rows']} duplicate row(s) detected in job_postings.csv.",
        "",
        "## 4. What patterns / statistical evidence exist?",
        f"- Salary descriptive statistics: {product['job_salary_stats']}",
        "- Sign-up funnel (synthetic):",
        "",
        funnel_table.to_markdown(index=False),
        "",
        f"![Funnel chart]({funnel_chart_path.name})",
        "",
        "## 5. Experiment results (synthetic onboarding A/B test)",
        *exp_lines,
        "",
        "## 6. Product / business insights",
        f"- Highest revenue-per-converted-user segment (synthetic): **{top_segment}**.",
        f"- Profitable acquisition channels net of incentive cost (synthetic, first-transaction only): "
        f"{', '.join(incentive['profitable_channels']) or 'none'}.",
        f"- Unprofitable on this narrow measure: {', '.join(incentive['unprofitable_channels']) or 'none'}.",
        f"  _{incentive['caveat']}_",
        "",
        "## 7. What action would the analysis suggest?",
        "- Investigate and fix the source of duplicate rows and out-of-range salary values before "
        "any downstream reporting relies on job_postings.csv.",
        "- If the onboarding experiment's verification/activation lift replicates outside synthetic "
        "data, prioritise shipping the simplified flow to the full population.",
        "- Re-examine acquisition spend on channels that are unprofitable on first-transaction revenue "
        "alone, but only after including full CAC and a longer revenue horizon (see caveat above).",
        "",
    ]
    report_path = OUTPUTS_DIR / "analytical_report.md"
    report_path.write_text("\n".join(str(line) for line in lines))
    return report_path


# ---------------------------------------------------------------------------
# Dataset-level Auto-EDA reports (HTML / JSON / Markdown)
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class ReportArtifacts:
    html: str
    json: str
    markdown: str

    def to_dict(self) -> dict[str, str]:
        return {"html": self.html, "json": self.json, "markdown": self.markdown}


def _display(value: Any) -> str:
    if value is None:
        return "—"
    if isinstance(value, bool):
        return "Yes" if value else "No"
    if isinstance(value, float):
        if value.is_integer():
            return str(int(value))
        return f"{value:,.4f}".rstrip("0").rstrip(".")
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, default=str)
    return str(value)


def _cell(value: Any) -> str:
    return html.escape(_display(value))


def _html_table(headers: Sequence[str], rows: Sequence[Sequence[Any]]) -> str:
    head = "".join(f"<th>{html.escape(str(header))}</th>" for header in headers)
    body = "".join(
        "<tr>" + "".join(f"<td>{_cell(value)}</td>" for value in row) + "</tr>"
        for row in rows
    )
    return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"


def _md_cell(value: Any) -> str:
    return _display(value).replace("|", "\\|").replace("\n", " ")


def _markdown_table(headers: Sequence[str], rows: Sequence[Sequence[Any]]) -> str:
    lines = [
        "| " + " | ".join(str(header) for header in headers) + " |",
        "| " + " | ".join("---" for _ in headers) + " |",
    ]
    for row in rows:
        lines.append("| " + " | ".join(_md_cell(value) for value in row) + " |")
    return "\n".join(lines)


def _atomic_text(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
        os.replace(temporary, path)
    except BaseException:
        Path(temporary).unlink(missing_ok=True)
        raise
    return path


def _chart_links(
    charts: Mapping[str, Any] | None, output_dir: Path
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    if not charts:
        return [], []
    from .visualization import relative_chart_path

    static = []
    for chart in charts.get("static", []) or []:
        static.append({**chart, "relative_path": relative_chart_path(chart, output_dir)})
    interactive = []
    for chart in charts.get("interactive", []) or []:
        interactive.append({**chart, "relative_path": relative_chart_path(chart, output_dir)})
    return static, interactive


def build_eda_report(
    eda_result: Mapping[str, Any],
    *,
    output_dir: str | Path,
    dataset_name: str,
    charts: Mapping[str, Any] | None = None,
    profiler_reports: Mapping[str, Any] | None = None,
    generated_at: datetime | None = None,
) -> ReportArtifacts:
    """Write HTML, strict-JSON and Markdown reports for an Auto-EDA result."""
    directory = Path(output_dir)
    directory.mkdir(parents=True, exist_ok=True)
    generated = generated_at or datetime.now()
    static_charts, interactive_charts = _chart_links(charts, directory)
    optional_reports: dict[str, str] = {}
    if profiler_reports:
        for name, path in (profiler_reports.get("reports") or {}).items():
            try:
                optional_reports[str(name)] = os.path.relpath(Path(path), directory)
            except ValueError:  # pragma: no cover - different drives
                optional_reports[str(name)] = Path(path).name

    overview = eda_result.get("overview", {})
    quality = eda_result.get("quality", {})
    completeness = quality.get("completeness", {})
    uniqueness = quality.get("uniqueness", {})
    timeliness = quality.get("timeliness", {})
    schema = eda_result.get("schema", {})
    missing = eda_result.get("missing_values", {})
    univariate = eda_result.get("univariate", {})
    bivariate = eda_result.get("bivariate", {})
    outliers = eda_result.get("outliers", {})
    insights = eda_result.get("insights", [])
    limitations = eda_result.get("limitations", [])
    sampling = eda_result.get("sampling", {})

    json_payload = {
        "dataset_name": dataset_name,
        "generated_at": generated.isoformat(),
        "sampling": sampling,
        "eda": eda_result,
        "charts": {
            "static": static_charts,
            "interactive": interactive_charts,
            "failures": (charts or {}).get("failures", []),
        },
        "optional_profilers": profiler_reports or {},
        "limitations": limitations,
    }
    json_path = write_json(directory / "eda_report.json", json_payload)

    schema_rows = [
        [
            column.get("name"),
            column.get("dtype"),
            column.get("semantic_type"),
            column.get("missing_count"),
            column.get("unique_count"),
            "; ".join(column.get("warnings", [])),
        ]
        for column in schema.get("columns", [])
    ]
    quality_rows = [
        ["Completeness", "Share of non-null cells", completeness.get("overall_pct")],
        ["Duplicate rows", "Exact duplicate rows", uniqueness.get("duplicate_rows")],
        ["Duplicate rate (%)", "Share of duplicate rows", uniqueness.get("duplicate_row_pct")],
        ["Timeliness (%)", "Records inside the freshness window", timeliness.get("overall_pct")],
    ]
    missing_rows = [
        [column, payload.get("missing_count"), payload.get("missing_pct")]
        for column, payload in sorted(
            missing.get("columns", {}).items(),
            key=lambda item: float(item[1].get("missing_pct") or 0),
            reverse=True,
        )[:30]
        if payload.get("missing_count")
    ]
    univariate_rows = []
    for column, profile in list(univariate.items())[:100]:
        stats = profile.get("stats") or {}
        univariate_rows.append(
            [
                column,
                profile.get("semantic_type"),
                profile.get("present_count"),
                profile.get("missing_pct"),
                stats.get("mean") if isinstance(stats, dict) else None,
                stats.get("median") if isinstance(stats, dict) else None,
                stats.get("std") if isinstance(stats, dict) else None,
                profile.get("unique_count"),
            ]
        )
    correlation_rows = [
        [
            ", ".join(pair.get("columns", [])),
            pair.get("method"),
            pair.get("r"),
            pair.get("p_value"),
            pair.get("n"),
        ]
        for pair in bivariate.get("strongest_correlations", [])
    ]
    outlier_rows = [
        [column, payload.get("rows_flagged"), payload.get("flagged_pct"), ", ".join(payload.get("methods_used", []))]
        for column, payload in outliers.items()
    ]
    insight_rows = [
        [item.get("severity"), item.get("title"), item.get("detail"), item.get("recommendation")]
        for item in insights
    ]

    static_html = "".join(
        f'<figure><img src="{html.escape(str(chart["relative_path"]))}" '
        f'alt="{html.escape(str(chart.get("title", "")))}">'
        f'<figcaption>{html.escape(str(chart.get("title", "")))}</figcaption></figure>'
        for chart in static_charts
    )
    interactive_html = "".join(
        f'<li><a href="{html.escape(str(chart["relative_path"]))}">'
        f'{html.escape(str(chart.get("title", "")))}</a></li>'
        for chart in interactive_charts
    )
    optional_html = "".join(
        f'<li><a href="{html.escape(path)}">{html.escape(name)}</a></li>'
        for name, path in optional_reports.items()
    )
    html_document = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Auto-EDA report — {html.escape(dataset_name)}</title>
<style>
body {{ font-family: system-ui, -apple-system, Segoe UI, sans-serif; margin: 2rem auto; max-width: 1100px; padding: 0 1rem; color: #17202a; line-height: 1.45; }}
h1, h2 {{ color: #1b4965; }}
table {{ border-collapse: collapse; width: 100%; margin: 0.8rem 0 1.4rem; font-size: 0.9rem; }}
th, td {{ border: 1px solid #d7dde3; padding: 0.4rem 0.5rem; text-align: left; vertical-align: top; }}
th {{ background: #eef3f7; }}
figure {{ display: inline-block; max-width: 48%; margin: 0.6rem 1% 0.6rem 0; vertical-align: top; }}
figure img {{ max-width: 100%; border: 1px solid #d7dde3; }}
figcaption {{ font-size: 0.85rem; color: #4a5568; }}
.note {{ background: #f7f9fb; border-left: 4px solid #2c6e91; padding: 0.7rem 0.9rem; }}
</style>
</head>
<body>
<h1>Auto-EDA report — {html.escape(dataset_name)}</h1>
<p>Generated {html.escape(generated.isoformat(timespec="seconds"))}. This report is descriptive; it does not establish causal effects.</p>
<p class="note">{html.escape(str(sampling.get("note", "")))}</p>
<h2>Dataset overview</h2>
{_html_table(["Metric", "Value"], [
    ["Rows", overview.get("row_count")],
    ["Columns", overview.get("column_count")],
    ["Duplicate rows", overview.get("duplicate_rows")],
    ["Missing cells", overview.get("missing_cells")],
    ["Type counts", overview.get("semantic_type_counts")],
])}
<h2>Data quality</h2>
{_html_table(["Dimension", "Definition", "Value"], quality_rows)}
<p class="note">{html.escape(str(quality.get("note", "")))}</p>
<h2>Schema</h2>
{_html_table(["Column", "dtype", "Semantic type", "Missing", "Unique", "Warnings"], schema_rows)}
<h2>Missing values</h2>
{_html_table(["Column", "Missing count", "Missing %"], missing_rows) if missing_rows else "<p>No missing values.</p>"}
<h2>Univariate statistics</h2>
{_html_table(["Column", "Type", "Present", "Missing %", "Mean", "Median", "Std", "Unique"], univariate_rows)}
<h2>Correlation</h2>
{_html_table(["Columns", "Method", "r", "p-value", "n"], correlation_rows) if correlation_rows else "<p>Not enough numeric columns for correlation analysis.</p>"}
<h2>Outliers</h2>
{_html_table(["Column", "Flagged rows", "Flagged %", "Methods"], outlier_rows) if outlier_rows else "<p>No numeric columns analysed for outliers.</p>"}
<h2>Generated insights</h2>
{_html_table(["Severity", "Insight", "Evidence", "Suggested next step"], insight_rows) if insight_rows else "<p>No rule-based insights crossed their configured thresholds.</p>"}
<h2>Visualizations</h2>
{static_html or "<p>No static charts were generated.</p>"}
<h3>Interactive charts</h3>
<ul>{interactive_html or "<li>No interactive charts were generated.</li>"}</ul>
<h3>Optional third-party profiles</h3>
<ul>{optional_html or "<li>No optional profiler report is available.</li>"}</ul>
<h2>Limitations</h2>
<ul>{"".join(f"<li>{html.escape(str(item))}</li>" for item in limitations)}</ul>
</body>
</html>
"""
    html_path = _atomic_text(directory / "eda_report.html", html_document)

    markdown_lines = [
        f"# Auto-EDA report — {dataset_name}",
        "",
        f"_Generated {generated.isoformat(timespec='seconds')}_",
        "",
        str(sampling.get("note", "")),
        "",
        "## Dataset overview",
        "",
        _markdown_table(
            ["Metric", "Value"],
            [
                ["Rows", overview.get("row_count")],
                ["Columns", overview.get("column_count")],
                ["Duplicate rows", overview.get("duplicate_rows")],
                ["Missing cells", overview.get("missing_cells")],
                ["Type counts", overview.get("semantic_type_counts")],
            ],
        ),
        "",
        "## Data quality",
        "",
        _markdown_table(["Dimension", "Definition", "Value"], quality_rows),
        "",
        str(quality.get("note", "")),
        "",
        "## Schema",
        "",
        _markdown_table(
            ["Column", "dtype", "Semantic type", "Missing", "Unique", "Warnings"],
            schema_rows,
        ),
        "",
        "## Missing values",
        "",
        _markdown_table(["Column", "Missing count", "Missing %"], missing_rows)
        if missing_rows
        else "No missing values.",
        "",
        "## Univariate statistics",
        "",
        _markdown_table(
            ["Column", "Type", "Present", "Missing %", "Mean", "Median", "Std", "Unique"],
            univariate_rows,
        ),
        "",
        "## Correlation",
        "",
        _markdown_table(["Columns", "Method", "r", "p-value", "n"], correlation_rows)
        if correlation_rows
        else "Not enough numeric columns for correlation analysis.",
        "",
        "## Outliers",
        "",
        _markdown_table(["Column", "Flagged rows", "Flagged %", "Methods"], outlier_rows)
        if outlier_rows
        else "No numeric columns analysed for outliers.",
        "",
        "## Generated insights",
        "",
        _markdown_table(["Severity", "Insight", "Evidence", "Suggested next step"], insight_rows)
        if insight_rows
        else "No rule-based insights crossed their configured thresholds.",
        "",
        "## Charts",
        "",
    ]
    for chart in static_charts:
        markdown_lines.extend(
            [
                f"### {chart.get('title', '')}",
                "",
                f"![{chart.get('title', '')}]({chart.get('relative_path')})",
                "",
            ]
        )
    for chart in interactive_charts:
        markdown_lines.append(f"- [Interactive: {chart.get('title', '')}]({chart.get('relative_path')})")
    for name, path in optional_reports.items():
        markdown_lines.append(f"- [Optional profile: {name}]({path})")
    markdown_lines.extend(
        [
            "",
            "## Limitations",
            "",
            *[f"- {item}" for item in limitations],
            "",
        ]
    )
    markdown_path = _atomic_text(directory / "eda_report.md", "\n".join(markdown_lines))

    return ReportArtifacts(html=str(html_path), json=str(json_path), markdown=str(markdown_path))


def build_full_eda_report(
    df: pd.DataFrame,
    output_dir: str | Path,
    *,
    dataset_name: str,
    eda_config: Mapping[str, Any] | None = None,
    target: str | None = None,
    date_column: str | None = None,
    include_interactive: bool = True,
    include_optional_profilers: bool = True,
    profiler_sample_rows: int | None = None,
) -> dict[str, Any]:
    """Run Auto-EDA, charts and reports in one reproducible workflow."""
    from .eda import analyze_dataset
    from .profiler_adapters import generate_optional_reports
    from .visualization import generate_standard_charts

    directory = Path(output_dir)
    directory.mkdir(parents=True, exist_ok=True)
    eda_result = analyze_dataset(
        df,
        eda_config,
        target=target,
        date_column=date_column,
    )
    chart_result = generate_standard_charts(
        df,
        directory / "charts",
        specs=eda_result.get("charts", []),
        interactive=include_interactive,
    )
    profiler_result = None
    if include_optional_profilers:
        profiler_result = generate_optional_reports(
            df,
            directory / "optional_profilers",
            target=target,
            sample_rows=profiler_sample_rows,
        )
    artifacts = build_eda_report(
        eda_result,
        output_dir=directory,
        dataset_name=dataset_name,
        charts=chart_result,
        profiler_reports=profiler_result,
    )
    return {
        "eda": eda_result,
        "charts": chart_result,
        "optional_profilers": profiler_result,
        "artifacts": artifacts.to_dict(),
    }
