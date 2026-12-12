"""Local Spark ETL example using a committed deterministic sample.

Run:
    SPARK_LOCAL_IP=127.0.0.1 .venv312/bin/python -m examples.spark_etl

The sample contains an exact duplicate and a null amount; expected counts are
10 input rows, 9 after exact deduplication, 8 after null filtering and 6
country/channel aggregates. The optional comparison against Pandas is bounded
and explicitly disabled above ``comparison_max_rows``.
"""
from __future__ import annotations

import os
from pathlib import Path

from src.distributed.pipeline import run_distributed_pipeline

SAMPLE = Path(__file__).resolve().parent / "data" / "spark_etl_sample.csv"


def main() -> None:
    result = run_distributed_pipeline(
        SAMPLE,
        Path("outputs/examples/spark"),
        master=os.environ.get("SPARK_MASTER", "local[*]"),
        group_by=["country", "acquisition_channel"],
        value_columns=["amount"],
        comparison_max_rows=100,
    )
    print(f"Input rows: {result['spark_rows']}")
    print(f"After exact dedup: {result['dedup_rows']}")
    print(f"After null drop: {result['prepared_rows']}")
    print(f"Aggregate rows: {result['aggregate_rows']}")
    print(f"Spark/Pandas equivalent: {result['comparison'].get('equivalent')}")
    print(f"Spark SQL equivalent: {result['sql_comparison'].get('equivalent')}")
    print(f"Parquet rows read back: {result['parquet']['rows']}")
    print(f"Parquet: {result['artifacts']['parquet']}")
    print(f"Timings: {result['timings']}")


if __name__ == "__main__":
    main()
