"""Distributed ETL example using the synthetic benchmark dataset.

Run:
    .venv312/bin/python -m examples.spark_etl
"""
from __future__ import annotations

import os
from pathlib import Path

from scripts.generate_benchmark_data import ensure_benchmark_file
from src.distributed.pipeline import run_distributed_pipeline


def main() -> None:
    source = ensure_benchmark_file(int(os.environ.get("SPARK_EXAMPLE_ROWS", "100000")))
    result = run_distributed_pipeline(
        source,
        Path("outputs/examples/spark"),
        master=os.environ.get("SPARK_MASTER", "local[*]"),
        group_by=["country", "acquisition_channel"],
        value_columns=["amount"],
    )
    print(f"Spark rows: {result['spark_rows']}")
    print(f"Aggregate rows: {result['aggregate_rows']}")
    print(f"Pandas/Spark equivalent: {result['comparison']['equivalent']}")
    print(f"Parquet: {result['artifacts']['parquet']}")
    print(f"Timings: {result['timings']}")


if __name__ == "__main__":
    main()
