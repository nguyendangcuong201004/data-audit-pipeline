"""Reproducible memory/throughput benchmark for the Pandas pipeline.

Measurements are reported, not hard-coded: DataFrame memory uses
``memory_usage(deep=True)`` and process peak RSS comes from ``resource``.
No speed-up assertion is made in the test suite because timings depend on the
host.
"""
from __future__ import annotations

import gc
import json
import platform
import resource
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import numpy as np
import pandas as pd

from src.config import DATA_BENCHMARK_DIR, RANDOM_SEED
from src.optimization import chunked_aggregate, memory_report, optimize_dataframe, read_parquet, write_parquet
from src.serialization import write_json
from scripts.generate_benchmark_data import ensure_benchmark_file

DTYPES = {
    "user_id": "int64",
    "country": "category",
    "acquisition_channel": "category",
    "device": "category",
    "segment": "category",
    "signup_date": "string",
    "amount": "float64",
    "quantity": "int16",
    "is_active": "bool",
    "score": "float64",
    "notes": "string",
}


def _peak_rss_mb() -> float:
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 2)


def _library_versions() -> dict[str, str]:
    return {
        "python": sys.version.split()[0],
        "pandas": pd.__version__,
        "numpy": np.__version__,
        "platform": platform.platform(),
    }


def _benchmark_one(
    rows: int,
    *,
    data_dir: str | Path,
    chunk_size: int,
    keep_data: bool,
) -> dict[str, Any]:
    path = ensure_benchmark_file(rows, data_dir)
    file_size = path.stat().st_size
    gc.collect()
    baseline_start = time.perf_counter()
    baseline = pd.read_csv(path)
    baseline_seconds = time.perf_counter() - baseline_start
    baseline_memory = memory_report(baseline)
    baseline_rows = len(baseline)
    baseline_columns = len(baseline.columns)
    del baseline
    gc.collect()

    optimized_start = time.perf_counter()
    selected = pd.read_csv(
        path,
        usecols=list(DTYPES),
        dtype=DTYPES,
    )
    optimized = optimize_dataframe(selected)
    optimize_seconds = time.perf_counter() - optimized_start
    optimized_memory = memory_report(optimized.data)
    del selected
    gc.collect()

    chunk_start = time.perf_counter()
    chunked = chunked_aggregate(
        path,
        by=["country", "acquisition_channel"],
        aggregations={"amount": ["sum", "mean"], "quantity": "sum"},
        chunk_size=chunk_size,
    )
    chunk_seconds = time.perf_counter() - chunk_start

    parquet_path = path.with_suffix(".parquet")
    parquet_write_start = time.perf_counter()
    write_parquet(optimized.data, parquet_path, compression="zstd")
    parquet_write_seconds = time.perf_counter() - parquet_write_start
    parquet_size = parquet_path.stat().st_size
    parquet_read_start = time.perf_counter()
    projected = read_parquet(
        parquet_path,
        columns=["user_id", "country", "acquisition_channel", "amount"],
    )
    parquet_read_seconds = time.perf_counter() - parquet_read_start
    projected_rows = len(projected)
    del projected

    result = {
        "rows": rows,
        "file_size_mb": round(file_size / (1024 * 1024), 3),
        "baseline": {
            "seconds": round(baseline_seconds, 4),
            "rows": baseline_rows,
            "columns": baseline_columns,
            "dataframe_mb": baseline_memory["total_mb"],
            "dtypes": {column: baseline_memory["per_column"][column]["dtype"] for column in baseline_memory["per_column"]},
        },
        "optimized": {
            "seconds": round(optimize_seconds, 4),
            "dataframe_mb": optimized_memory["total_mb"],
            "saved_mb": optimized.report["saved_mb"],
            "saved_pct": optimized.report["saved_pct"],
            "actions": len(optimized.report["actions"]),
        },
        "chunked_aggregation": {
            **chunked["report"],
            "seconds": round(chunk_seconds, 4),
            "rows_in_result": int(len(chunked["data"])),
        },
        "parquet": {
            "size_mb": round(parquet_size / (1024 * 1024), 3),
            "write_seconds": round(parquet_write_seconds, 4),
            "projected_read_seconds": round(parquet_read_seconds, 4),
            "projected_rows": projected_rows,
            "compression": "zstd",
        },
        "process_peak_rss_mb": _peak_rss_mb(),
        "caveats": [
            "Process peak RSS is cumulative for the benchmark process and may include earlier phases.",
            "DataFrame memory excludes Python object overhead outside pandas.",
            "Timings are single-machine measurements, not a universal performance claim.",
        ],
    }
    del optimized
    if not keep_data:
        parquet_path.unlink(missing_ok=True)
    return result


def _markdown(results: dict[str, Any]) -> str:
    lines = [
        "# Benchmark results",
        "",
        "Synthetic data only. Measurements are single-machine observations, not universal performance claims.",
        "",
        f"- Python: {results['environment']['python']}",
        f"- Pandas: {results['environment']['pandas']}",
        f"- NumPy: {results['environment']['numpy']}",
        f"- Platform: {results['environment']['platform']}",
        f"- Seed: {results['seed']}",
        "",
        "| Rows | File MB | Baseline load s | Optimized load s | Baseline MB | Optimized MB | Saved % | Chunk agg s | Peak RSS MB |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for item in results["datasets"]:
        lines.append(
            "| {rows:,} | {file:.2f} | {bl:.3f} | {ol:.3f} | {bm:.2f} | {om:.2f} | {saved:.1f} | {chunk:.3f} | {rss:.1f} |".format(
                rows=item["rows"],
                file=item["file_size_mb"],
                bl=item["baseline"]["seconds"],
                ol=item["optimized"]["seconds"],
                bm=item["baseline"]["dataframe_mb"],
                om=item["optimized"]["dataframe_mb"],
                saved=item["optimized"]["saved_pct"],
                chunk=item["chunked_aggregation"]["seconds"],
                rss=item["process_peak_rss_mb"],
            )
        )
    lines += [
        "",
        "## Chunked aggregation",
        "",
        "The chunked benchmark streams the CSV and keeps only per-group accumulators; it never concatenates all chunks into one DataFrame.",
        "",
    ]
    for item in results["datasets"]:
        chunk = item["chunked_aggregation"]
        lines.append(
            f"- {item['rows']:,} rows: {chunk['rows_in_result']} groups, "
            f"{chunk['chunks']} chunks of {chunk['chunk_size']:,}, "
            f"{chunk['duration_ms']:.1f} ms aggregation time."
        )
    lines += ["", "## Caveats", ""] + [f"- {item}" for item in results["datasets"][0]["caveats"]]
    return "\n".join(lines) + "\n"


def run_benchmarks(
    *,
    rows: Iterable[int] = (100_000, 1_000_000),
    output_dir: str | Path = "benchmarks/outputs",
    chunk_size: int = 100_000,
    keep_data: bool = False,
    seed: int = RANDOM_SEED,
) -> dict[str, Any]:
    """Run the benchmark suite and write JSON + Markdown results."""
    if chunk_size < 1:
        raise ValueError("chunk_size must be positive")
    row_sizes = [int(value) for value in rows]
    if not row_sizes or any(value < 1 for value in row_sizes):
        raise ValueError("rows must contain positive integers")
    data_dir = DATA_BENCHMARK_DIR
    results: dict[str, Any] = {
        "environment": _library_versions(),
        "seed": seed,
        "chunk_size": chunk_size,
        "datasets": [],
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    for size in row_sizes:
        results["datasets"].append(
            _benchmark_one(size, data_dir=data_dir, chunk_size=chunk_size, keep_data=keep_data)
        )
    destination = Path(output_dir)
    destination.mkdir(parents=True, exist_ok=True)
    json_path = write_json(destination / "benchmark_results.json", results)
    markdown_path = destination / "benchmark_results.md"
    markdown_path.write_text(_markdown(results), encoding="utf-8")
    results["artifacts"] = {"json": str(json_path), "markdown": str(markdown_path)}
    return results


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description="Run the memory/throughput benchmark")
    parser.add_argument("--rows", type=int, nargs="+", default=[100_000, 1_000_000])
    parser.add_argument("--output-dir", default="benchmarks/outputs")
    parser.add_argument("--chunk-size", type=int, default=100_000)
    parser.add_argument("--keep-data", action="store_true")
    args = parser.parse_args()
    results = run_benchmarks(
        rows=args.rows,
        output_dir=args.output_dir,
        chunk_size=args.chunk_size,
        keep_data=args.keep_data,
    )
    print(json.dumps(results["artifacts"], indent=2))


if __name__ == "__main__":
    main()
