"""Streamlit application.

The first tab is a complete dataset workflow backed by the shared service
layer (upload → preview → ingest → quality → clean → statistics/EDA → charts →
reports). The remaining tabs preserve the original product-analytics views.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pandas as pd
import streamlit as st

from src import anomaly, business, experiment, funnel, profiling, quality, services
from src.config import EXPERIMENT_CSV, FUNNEL_EVENTS_CSV, JOB_POSTINGS_CSV, TRANSACTIONS_CSV, USERS_CSV
from src.datasets import DatasetWorkspace


st.set_page_config(page_title="Data Audit & Analytics Platform", layout="wide")
st.title("Data Audit, Analytics & Auto-EDA Platform")
st.caption(
    "Arbitrary dataset workflow plus the original job-postings and synthetic fintech demo. "
    "Product data is synthetic — see the README."
)

workspace = DatasetWorkspace()


def _dataset_id() -> str | None:
    return st.session_state.get("dataset_id")


def _preview_frame(dataset_id: str, rows: int = 20) -> tuple[pd.DataFrame, str]:
    payload = services.preview_dataset(workspace, dataset_id, rows=rows)
    return pd.DataFrame(payload["preview"]), payload["stage"]


def _show_error(exc: Exception) -> None:
    st.error(f"{type(exc).__name__}: {exc}")


tab_workspace, tab_quality, tab_funnel, tab_experiment, tab_business = st.tabs(
    ["Dataset Workspace", "Data Quality", "Funnel & Cohorts", "A/B Experiment", "Business"]
)

with tab_workspace:
    st.subheader("1. Upload or select a dataset")
    uploaded = st.file_uploader(
        "CSV, Excel, JSON, JSONL or Parquet",
        type=["csv", "tsv", "txt", "xlsx", "json", "jsonl", "ndjson", "parquet"],
    )
    if uploaded is not None and st.button("Upload dataset", type="primary"):
        try:
            uploaded.seek(0)
            record = workspace.save_upload(uploaded, uploaded.name)
            st.session_state["dataset_id"] = record.dataset_id
            st.success(f"Uploaded {record.original_filename}")
        except Exception as exc:  # noqa: BLE001
            _show_error(exc)

    records = workspace.list_datasets(limit=50)
    if records:
        labels = {f"{record.original_filename} — {record.dataset_id[:8]}": record.dataset_id for record in records}
        current = _dataset_id()
        values = list(labels.values())
        index = values.index(current) if current in values else 0
        selected_label = st.selectbox("Existing datasets", list(labels), index=index)
        if st.button("Load selected dataset"):
            st.session_state["dataset_id"] = labels[selected_label]

    dataset_id = _dataset_id()
    if not dataset_id:
        st.info("Upload a dataset to start the workflow.")
    else:
        try:
            record = workspace.get_dataset(dataset_id)
        except Exception as exc:  # noqa: BLE001
            _show_error(exc)
            st.stop()
        st.caption(
            f"dataset `{record.dataset_id}` · {record.original_filename} · "
            f"{record.size_bytes:,} bytes · status: {record.status}"
        )
        c1, c2 = st.columns([1, 1])
        with c1:
            ingest_format = st.selectbox(
                "Ingest format (auto if blank)",
                ["auto", "csv", "excel", "json", "jsonl", "parquet"],
            )
            if st.button("Ingest / preview schema"):
                try:
                    run = services.ingest_dataset(
                        workspace,
                        dataset_id,
                        format=None if ingest_format == "auto" else ingest_format,
                    )
                    st.session_state["last_run"] = run["run_id"]
                    st.success(f"Ingested {run['result']['rows']:,} rows")
                except Exception as exc:  # noqa: BLE001
                    _show_error(exc)
        with c2:
            preview_rows = st.slider("Preview rows", 5, 100, 20)
            if st.button("Preview current data"):
                try:
                    frame, stage = _preview_frame(dataset_id, preview_rows)
                    st.caption(f"Stage: {stage}")
                    st.dataframe(frame, use_container_width=True)
                    if record.schema:
                        st.json(record.schema, expanded=False)
                except Exception as exc:  # noqa: BLE001
                    _show_error(exc)

        st.divider()
        st.subheader("2. Data quality")
        if st.button("Run quality checks"):
            try:
                run = services.quality_dataset(workspace, dataset_id)
                st.session_state["last_run"] = run["run_id"]
                result = run["result"]
                cols = st.columns(4)
                cols[0].metric("Generic score", result.get("quality_score"))
                cols[1].metric("Completeness", f"{result['completeness']['overall_pct']}%")
                cols[2].metric("Duplicate rows", result["uniqueness"]["duplicate_rows"])
                cols[3].metric("Rows", result.get("rows"))
                st.json(result, expanded=False)
            except Exception as exc:  # noqa: BLE001
                _show_error(exc)

        st.divider()
        st.subheader("3. Cleaning and feature engineering")
        cleaning_text = st.text_area(
            "Cleaning configuration (JSON)",
            value="{}",
            height=160,
            help=(
                'Example: {"missing": {"age": "median"}, '
                '"duplicates": {"subset": ["user_id"], "keep": "first"}, '
                '"conversions": {"signup_date": {"target": "datetime"}}}'
            ),
        )
        features_text = st.text_area(
            "Feature configuration (JSON, optional)",
            value="",
            height=100,
            help='Example: {"datetime": {"signup_date": ["year", "month"]}, "one_hot": ["country"]}',
        )
        if st.button("Apply cleaning"):
            try:
                cleaning_config = json.loads(cleaning_text) if cleaning_text.strip() else {}
                feature_config = json.loads(features_text) if features_text.strip() else None
                run = services.clean_dataset(
                    workspace,
                    dataset_id,
                    cleaning_config=cleaning_config,
                    feature_config=feature_config,
                )
                st.session_state["last_run"] = run["run_id"]
                st.success(
                    f"Rows {run['result']['rows_before']:,} → {run['result']['rows_after']:,}"
                )
                st.dataframe(pd.DataFrame(run["result"]["preview"]), use_container_width=True)
                with st.expander("Cleaning audit trail"):
                    st.json(run["result"]["cleaning"], expanded=False)
            except Exception as exc:  # noqa: BLE001
                _show_error(exc)

        st.divider()
        st.subheader("4. Statistics and Auto-EDA")
        c1, c2 = st.columns(2)
        with c1:
            if st.button("Run statistics"):
                try:
                    run = services.statistics_dataset(workspace, dataset_id)
                    st.session_state["last_run"] = run["run_id"]
                    st.write("Descriptive statistics")
                    st.dataframe(pd.DataFrame(run["result"]["descriptive"]).T, use_container_width=True)
                    st.write("Strongest correlations")
                    st.dataframe(
                        pd.DataFrame(run["result"]["correlation"]["strongest_pairs"]),
                        use_container_width=True,
                    )
                except Exception as exc:  # noqa: BLE001
                    _show_error(exc)
        with c2:
            if st.button("Run Auto-EDA"):
                try:
                    run = services.eda_dataset(workspace, dataset_id)
                    st.session_state["last_run"] = run["run_id"]
                    st.session_state["eda_run"] = run["run_id"]
                    result = run["result"]
                    st.json(result["overview"], expanded=False)
                    st.write("Generated insights")
                    st.dataframe(pd.DataFrame(result["insights"]), use_container_width=True)
                except Exception as exc:  # noqa: BLE001
                    _show_error(exc)

        if st.button("Generate charts"):
            try:
                # Use the full prepared/cleaned frame for chart generation.
                full_frame, _ = workspace.load_frame(dataset_id)
                from src.visualization import generate_standard_charts

                chart_dir = workspace.root / "dashboard_charts" / dataset_id
                charts = generate_standard_charts(full_frame, chart_dir, interactive=True)
                st.session_state["chart_result"] = charts
                st.success(f"{len(charts['static'])} static and {len(charts['interactive'])} interactive chart(s)")
            except Exception as exc:  # noqa: BLE001
                _show_error(exc)

        chart_result = st.session_state.get("chart_result")
        if chart_result:
            static = [item for item in chart_result.get("static", [])][:6]
            for item in static:
                path = Path(item["path"])
                if path.exists():
                    st.image(str(path), caption=item.get("title"))
            for item in chart_result.get("interactive", [])[:2]:
                path = Path(item["path"])
                if path.exists():
                    st.components.v1.html(path.read_text(encoding="utf-8"), height=440, scrolling=True)

        st.divider()
        st.subheader("5. Reports")
        if st.button("Generate HTML / JSON / Markdown report", type="primary"):
            try:
                run = services.report_dataset(
                    workspace,
                    dataset_id,
                    profiler_sample_rows=20_000,
                )
                st.session_state["report_run"] = run["run_id"]
                st.success("Report generated")
            except Exception as exc:  # noqa: BLE001
                _show_error(exc)

        report_run_id = st.session_state.get("report_run")
        if report_run_id:
            try:
                report_run = workspace.get_run(report_run_id)
                artifacts = report_run.artifacts
                for name, relative in artifacts.items():
                    path = workspace.artifact_path(report_run_id, relative)
                    if path.exists():
                        labels = {"html": "HTML report", "json": "JSON report", "markdown": "Markdown report"}
                        mime = {"html": "text/html", "json": "application/json", "markdown": "text/markdown"}
                        st.download_button(
                            labels.get(name, name),
                            data=path.read_bytes(),
                            file_name=f"eda_report.{'md' if name == 'markdown' else name}",
                            mime=mime.get(name, "application/octet-stream"),
                        )
                if artifacts.get("html"):
                    html_path = workspace.artifact_path(report_run_id, artifacts["html"])
                    if html_path.exists():
                        st.components.v1.html(html_path.read_text(encoding="utf-8"), height=700, scrolling=True)
            except Exception as exc:  # noqa: BLE001
                _show_error(exc)

        st.divider()
        st.subheader("Run history")
        try:
            runs = workspace.list_runs(dataset_id=dataset_id, limit=20)
            st.dataframe(
                pd.DataFrame(
                    [
                        {
                            "run_id": run.run_id,
                            "kind": run.kind,
                            "status": run.status,
                            "created_at": run.created_at,
                            "duration_ms": run.duration_ms,
                            "error": run.error,
                        }
                        for run in runs
                    ]
                ),
                use_container_width=True,
            )
        except Exception as exc:  # noqa: BLE001
            _show_error(exc)

# ---------------------------------------------------------------------------
# Legacy analytics tabs
# ---------------------------------------------------------------------------
df = pd.read_csv(JOB_POSTINGS_CSV)

with tab_quality:
    report = quality.run_quality_checks(df)
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Overall quality score", f"{report.quality_score}/100")
    c2.metric("Completeness", f"{report.completeness['overall_pct']}%")
    c3.metric("Validity", f"{report.validity['overall_pct']}%")
    c4.metric("Duplicate rows", report.uniqueness["duplicate_rows"])

    st.subheader("Profile")
    st.dataframe(profiling.profile_to_flat_table(profiling.profile_dataset(df)))

    st.subheader("Anomalies (salary)")
    anomalies = anomaly.detect_anomalies(df, "salary")
    st.write(f"{anomalies['rows_flagged']} / {anomalies['total_rows']} rows flagged")
    if anomalies["records"]:
        st.dataframe(pd.DataFrame(anomalies["records"]))

with tab_funnel:
    events = pd.read_csv(FUNNEL_EVENTS_CSV)
    users = pd.read_csv(USERS_CSV)
    funnel_table = funnel.funnel_counts(events)
    st.bar_chart(funnel_table.set_index("stage")["users"])
    st.dataframe(funnel_table)

    dimension = st.selectbox("Break down by", ["acquisition_channel", "segment", "country", "device"])
    st.dataframe(funnel.funnel_by_dimension(events, users, dimension))

    st.subheader("Cohort retention (day 30)")
    st.dataframe(funnel.cohort_retention(events, users))

with tab_experiment:
    exp = pd.read_csv(EXPERIMENT_CSV)
    for stage in ["verification", "activation", "first_transaction"]:
        result = experiment.experiment_summary(exp, stage)
        st.write(f"**{stage}**")
        c1, c2, c3 = st.columns(3)
        c1.metric("Control rate", f"{result['rate_a']:.2%}")
        c2.metric("Treatment rate", f"{result['rate_b']:.2%}", f"{result['absolute_difference']:+.2%}")
        c3.metric("p-value", f"{result['p_value']:.4f}", "significant" if result["significant_at_alpha"] else "n.s.")
        st.divider()

with tab_business:
    transactions = pd.read_csv(TRANSACTIONS_CSV)
    st.subheader("Revenue per user by segment")
    st.bar_chart(business.segment_value(transactions)["revenue_per_user"])
    st.subheader("Net revenue by acquisition channel")
    st.dataframe(business.channel_efficiency(transactions))
