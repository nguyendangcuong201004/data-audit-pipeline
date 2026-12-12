"""Run the reproducible memory/throughput benchmark.

Run:
    .venv312/bin/python -m examples.memory_benchmark
    .venv312/bin/python -m examples.memory_benchmark --rows 100000 1000000
"""
from __future__ import annotations

import argparse
import json

from scripts.benchmark_pipeline import run_benchmarks


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, nargs="+", default=[100_000])
    parser.add_argument("--output-dir", default="benchmarks/outputs")
    parser.add_argument("--chunk-size", type=int, default=100_000)
    args = parser.parse_args()
    result = run_benchmarks(
        rows=args.rows,
        output_dir=args.output_dir,
        chunk_size=args.chunk_size,
    )
    print(json.dumps(result["artifacts"], indent=2))


if __name__ == "__main__":
    main()
