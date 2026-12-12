"""Unified command-line entry point.

Existing commands remain unchanged in behaviour:

    python -m src.cli generate-data
    python -m src.cli quality
    python -m src.cli profile
    python -m src.cli anomalies
    python -m src.cli funnel
    python -m src.cli experiment
    python -m src.cli business
    python -m src.cli pipeline

New commands expose ingestion, cleaning, statistics, Auto-EDA, charts,
reports, SQL analytics, benchmarks, Spark and HDFS.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Sequence

import pandas as pd

from . import anomaly, business, experiment, funnel, profiling, quality, statistics
from .config import (
    DATABASE_URL,
    EXPERIMENT_CSV,
    FUNNEL_EVENTS_CSV,
    JOB_POSTINGS_CSV,
    TEST_DATABASE_URL,
    TRANSACTIONS_CSV,
    USERS_CSV,
)
from .ingestion import read_dataset, write_dataframe
from .pipeline import run_pipeline
from .serialization import dumps_json, read_json


def _print_json(value: Any) -> None:
    print(dumps_json(value, indent=2))


def _read_frame(args) -> pd.DataFrame:
    source = getattr(args, "input", None)
    if source:
        result = read_dataset(
            source,
            format=getattr(args, "format", None),
            encoding=getattr(args, "encoding", "utf-8"),
            delimiter=getattr(args, "delimiter", None),
        )
        return result.data
    return pd.read_csv(JOB_POSTINGS_CSV)


def _add_input_flags(parser: argparse.ArgumentParser, *, default: str | None = None) -> None:
    parser.add_argument("--input", default=default, help="dataset path")
    parser.add_argument("--format", default=None, help="csv/excel/json/jsonl/parquet")
    parser.add_argument("--encoding", default="utf-8")
    parser.add_argument("--delimiter", default=None)


# ---------------------------------------------------------------------------
# Legacy commands
# ---------------------------------------------------------------------------
def cmd_generate_data(_args) -> None:
    from scripts.generate_synthetic_data import main as generate_main

    generate_main()


def cmd_quality(args) -> None:
    _print_json(quality.run_quality_checks(_read_frame(args)).to_dict())


def cmd_profile(args) -> None:
    _print_json(profiling.profile_dataset(_read_frame(args)))


def cmd_anomalies(args) -> None:
    df = _read_frame(args)
    _print_json(anomaly.detect_anomalies(df, args.column))


def cmd_funnel(_args) -> None:
    events = pd.read_csv(FUNNEL_EVENTS_CSV)
    users = pd.read_csv(USERS_CSV)
    print(funnel.funnel_counts(events).to_string(index=False))
    print()
    print("Cohort retention:")
    print(funnel.cohort_retention(events, users).to_string(index=False))


def cmd_experiment(_args) -> None:
    exp = pd.read_csv(EXPERIMENT_CSV)
    for stage in ["verification", "activation", "first_transaction"]:
        result = experiment.experiment_summary(exp, stage)
        print(f"--- {stage} ---")
        print(result["interpretation"])
        print()


def cmd_business(_args) -> None:
    transactions = pd.read_csv(TRANSACTIONS_CSV)
    print("Segment value:")
    print(business.segment_value(transactions).to_string())
    print()
    print("Incentive profitability:")
    print(dumps_json(business.incentive_profitability(transactions), indent=2))


def cmd_pipeline(args) -> None:
    result = run_pipeline(persist_to_db=not args.no_db, strict_db=args.strict_db)
    _print_json({"persistence": result["persistence"], "report_path": result["report_path"]})


# ---------------------------------------------------------------------------
# New commands
# ---------------------------------------------------------------------------
def cmd_ingest(args) -> None:
    result = read_dataset(
        args.input,
        format=args.format,
        encoding=args.encoding,
        delimiter=args.delimiter,
        sheet_name=int(args.sheet) if str(args.sheet).lstrip("-").isdigit() else args.sheet,
        columns=[column.strip() for column in args.columns.split(",") if column.strip()] if args.columns else None,
        nrows=args.nrows,
    )
    payload = result.to_dict(preview_rows=args.preview)
    if args.output:
        write_dataframe(result.data, args.output, format=args.output_format)
        payload["output"] = str(Path(args.output).resolve())
    _print_json(payload)


def cmd_clean(args) -> None:
    from .cleaning import clean_dataframe

    config = read_json(args.config) if args.config else {}
    result = clean_dataframe(_read_frame(args), config)
    payload = result.to_dict(preview_rows=args.preview)
    if args.output:
        write_dataframe(result.data, args.output, format=args.output_format)
        payload["output"] = str(Path(args.output).resolve())
    _print_json(payload)


def cmd_statistics(args) -> None:
    from .schema import infer_schema

    df = _read_frame(args)
    schema = infer_schema(df)
    numeric = schema.names("numeric")
    selected = args.columns.split(",") if args.columns else numeric[:30]
    missing = [column for column in selected if column not in df.columns]
    if missing:
        raise SystemExit(f"unknown columns: {missing}")
    payload = {
        "descriptive": {column: statistics.descriptive_stats(df[column]) for column in selected},
        "correlation": statistics.correlation_matrix(df, selected, method=args.method),
    }
    if args.group:
        if not args.value:
            raise SystemExit("--value is required with --group")
        payload["group_comparison"] = statistics.compare_groups(df, args.value, args.group)
    if args.regression:
        target, *predictors = args.regression.split(",")
        payload["regression"] = statistics.linear_regression(df, target, predictors)
    _print_json(payload)


def cmd_eda(args) -> None:
    from .eda import analyze_dataset
    from .serialization import write_json

    df = _read_frame(args)
    config = read_json(args.config) if args.config else {}
    result = analyze_dataset(df, config, target=args.target, date_column=args.date_column)
    if args.output:
        write_json(args.output, result)
        print(f"EDA JSON written to {Path(args.output).resolve()}", file=sys.stderr)
    _print_json(
        {
            "overview": result["overview"],
            "insights": result["insights"],
            "chart_specs": len(result["charts"]),
            "bivariate": {
                "strongest_correlations": result["bivariate"]["strongest_correlations"][:5],
                "group_comparisons": len(result["bivariate"]["numeric_categorical"]),
                "time_trends": len(result["bivariate"]["time_trends"]),
            },
        }
    )


def cmd_visualize(args) -> None:
    from .visualization import generate_standard_charts

    df = _read_frame(args)
    result = generate_standard_charts(df, args.output_dir, interactive=args.interactive)
    _print_json(
        {
            "static": len(result["static"]),
            "interactive": len(result["interactive"]),
            "failures": result["failures"],
            "output_dir": str(Path(args.output_dir).resolve()),
        }
    )


def cmd_report(args) -> None:
    from .report import build_full_eda_report

    df = _read_frame(args)
    config = read_json(args.config) if args.config else {}
    bundle = build_full_eda_report(
        df,
        args.output_dir,
        dataset_name=args.name or Path(args.input).name,
        eda_config=config,
        target=args.target,
        date_column=args.date_column,
        include_interactive=not args.no_interactive,
        include_optional_profilers=not args.no_optional_profilers,
        profiler_sample_rows=args.profiler_sample_rows,
    )
    _print_json(
        {
            "artifacts": bundle["artifacts"],
            "charts": {
                "static": len(bundle["charts"]["static"]),
                "interactive": len(bundle["charts"]["interactive"]),
                "failures": bundle["charts"]["failures"],
            },
            "optional_profilers": bundle.get("optional_profilers"),
        }
    )


def cmd_database(args) -> None:
    from . import db, sql_analytics

    url = args.database_url or (TEST_DATABASE_URL if args.test_database else DATABASE_URL)
    engine = db.get_engine(url)
    if args.action == "init":
        db.init_db(engine)
        _print_json({"status": "initialized", "database": engine.url.database})
    elif args.action == "inspect":
        _print_json(db.inspect_schema(engine, args.table))
    elif args.action == "profile-table":
        if not args.table:
            raise SystemExit("--table is required")
        _print_json(db.profile_table(engine, args.table))
    elif args.action == "catalog":
        _print_json(sql_analytics.query_catalog())
    elif args.action == "load-analytics":
        _print_json(sql_analytics.ensure_analytics_schema(engine, reset=args.reset))
    elif args.action == "query":
        params = json.loads(args.params) if args.params else {}
        _print_json(sql_analytics.run_query(engine, args.query, params))
    elif args.action == "all-queries":
        _print_json(sql_analytics.run_all_queries(engine))
    elif args.action == "health":
        _print_json(db.database_health(engine))
    else:  # pragma: no cover - argparse choices guard
        raise SystemExit(f"unknown database action {args.action}")


def cmd_benchmark(args) -> None:
    from scripts import benchmark_pipeline

    result = benchmark_pipeline.run_benchmarks(
        rows=args.rows,
        output_dir=args.output_dir,
        chunk_size=args.chunk_size,
        keep_data=args.keep_data,
    )
    _print_json(result)


def cmd_spark(args) -> None:
    from .distributed.pipeline import run_distributed_pipeline

    result = run_distributed_pipeline(
        args.input,
        args.output_dir,
        master=args.master,
    )
    _print_json(result)


def cmd_hdfs(args) -> None:
    from .distributed.hdfs import hdfs_action

    _print_json(
        hdfs_action(
            args.action,
            args.path,
            uri=args.uri,
            local=args.local,
            master=args.master,
        )
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m src.cli", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("generate-data").set_defaults(func=cmd_generate_data)

    quality_parser = sub.add_parser("quality")
    _add_input_flags(quality_parser)
    quality_parser.set_defaults(func=cmd_quality)

    profile_parser = sub.add_parser("profile")
    _add_input_flags(profile_parser)
    profile_parser.set_defaults(func=cmd_profile)

    anomalies_parser = sub.add_parser("anomalies")
    _add_input_flags(anomalies_parser)
    anomalies_parser.add_argument("--column", default="salary")
    anomalies_parser.set_defaults(func=cmd_anomalies)

    sub.add_parser("funnel").set_defaults(func=cmd_funnel)
    sub.add_parser("experiment").set_defaults(func=cmd_experiment)
    sub.add_parser("business").set_defaults(func=cmd_business)

    pipeline_parser = sub.add_parser("pipeline")
    pipeline_parser.add_argument("--no-db", action="store_true", help="skip PostgreSQL persistence")
    pipeline_parser.add_argument("--strict-db", action="store_true", help="fail if persistence fails")
    pipeline_parser.set_defaults(func=cmd_pipeline)

    ingest_parser = sub.add_parser("ingest", help="read any supported dataset format")
    ingest_parser.add_argument("--input", required=True)
    ingest_parser.add_argument("--format")
    ingest_parser.add_argument("--encoding", default="utf-8")
    ingest_parser.add_argument("--delimiter")
    ingest_parser.add_argument("--sheet", default=0)
    ingest_parser.add_argument("--columns", help="comma-separated column projection")
    ingest_parser.add_argument("--nrows", type=int)
    ingest_parser.add_argument("--output")
    ingest_parser.add_argument("--output-format", default="parquet")
    ingest_parser.add_argument("--preview", type=int, default=5)
    ingest_parser.set_defaults(func=cmd_ingest)

    clean_parser = sub.add_parser("clean")
    _add_input_flags(clean_parser)
    clean_parser.add_argument("--config", help="JSON cleaning configuration")
    clean_parser.add_argument("--output")
    clean_parser.add_argument("--output-format", default="parquet")
    clean_parser.add_argument("--preview", type=int, default=10)
    clean_parser.set_defaults(func=cmd_clean)

    statistics_parser = sub.add_parser("statistics")
    _add_input_flags(statistics_parser)
    statistics_parser.add_argument("--columns")
    statistics_parser.add_argument("--method", default="pearson", choices=["pearson", "spearman"])
    statistics_parser.add_argument("--group")
    statistics_parser.add_argument("--value")
    statistics_parser.add_argument("--regression", help="target,predictor1,predictor2")
    statistics_parser.set_defaults(func=cmd_statistics)

    eda_parser = sub.add_parser("eda")
    _add_input_flags(eda_parser)
    eda_parser.add_argument("--config")
    eda_parser.add_argument("--target")
    eda_parser.add_argument("--date-column")
    eda_parser.add_argument("--output")
    eda_parser.set_defaults(func=cmd_eda)

    visualize_parser = sub.add_parser("visualize")
    _add_input_flags(visualize_parser)
    visualize_parser.add_argument("--output-dir", default="outputs/charts")
    visualize_parser.add_argument("--interactive", action="store_true")
    visualize_parser.set_defaults(func=cmd_visualize)

    report_parser = sub.add_parser("report")
    _add_input_flags(report_parser)
    report_parser.add_argument("--output-dir", default="outputs/report")
    report_parser.add_argument("--name")
    report_parser.add_argument("--config")
    report_parser.add_argument("--target")
    report_parser.add_argument("--date-column")
    report_parser.add_argument("--no-interactive", action="store_true")
    report_parser.add_argument("--no-optional-profilers", action="store_true")
    report_parser.add_argument("--profiler-sample-rows", type=int, default=20_000)
    report_parser.set_defaults(func=cmd_report)

    database_parser = sub.add_parser("database")
    database_parser.add_argument(
        "action",
        choices=["init", "inspect", "profile-table", "catalog", "load-analytics", "query", "all-queries", "health"],
    )
    database_parser.add_argument("--database-url")
    database_parser.add_argument("--test-database", action="store_true")
    database_parser.add_argument("--table")
    database_parser.add_argument("--query")
    database_parser.add_argument("--params", help="JSON object of query parameters")
    database_parser.add_argument("--reset", action="store_true")
    database_parser.set_defaults(func=cmd_database)

    benchmark_parser = sub.add_parser("benchmark")
    benchmark_parser.add_argument("--rows", type=int, nargs="+", default=[100_000, 1_000_000])
    benchmark_parser.add_argument("--output-dir", default="benchmarks/outputs")
    benchmark_parser.add_argument("--chunk-size", type=int, default=100_000)
    benchmark_parser.add_argument("--keep-data", action="store_true")
    benchmark_parser.set_defaults(func=cmd_benchmark)

    spark_parser = sub.add_parser("spark")
    spark_parser.add_argument("--input", required=True)
    spark_parser.add_argument("--output-dir", default="outputs/spark")
    spark_parser.add_argument("--master", default="local[*]")
    spark_parser.set_defaults(func=cmd_spark)

    hdfs_parser = sub.add_parser("hdfs")
    hdfs_parser.add_argument("action", choices=["list", "read", "write"])
    hdfs_parser.add_argument("--path", required=True)
    hdfs_parser.add_argument("--local")
    hdfs_parser.add_argument("--uri")
    hdfs_parser.add_argument("--master", default="local[*]")
    hdfs_parser.set_defaults(func=cmd_hdfs)

    return parser


def main(argv: Sequence[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        args.func(args)
    except KeyboardInterrupt:  # pragma: no cover
        sys.exit(130)


if __name__ == "__main__":
    main()
