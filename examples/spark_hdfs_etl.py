"""Deterministic CSV -> HDFS -> Spark SQL -> Parquet-in-HDFS example.

Run inside a container attached to the HDFS Compose network (recommended for
Docker Desktop/WSL), or on a Linux host that can reach the DataNode:

    docker compose -f docker-compose.hdfs.yml up -d
    HDFS_URI=hdfs://namenode:9000 \
      .venv312/bin/python -m examples.spark_hdfs_etl

For a host-only Linux runner where the DataNode IP is routable, set
``HDFS_USE_DATANODE_HOSTNAME=0`` if needed.

Expected results for ``examples/data/spark_etl_sample.csv``:
    input rows: 10
    exact dedup rows: 9
    rows after null amount drop: 8
    aggregate rows: 6
    VN/organic: rows=2, sum=80.0, mean=40.0
    VN/paid: rows=1, sum=20.0, mean=20.0
    US/organic: rows=1, sum=30.0, mean=30.0
    US/paid: rows=2, sum=120.0, mean=60.0
    UK/referral: rows=1, sum=60.0, mean=60.0 (the null-amount row is dropped)
    UK/organic: rows=1, sum=90.0, mean=90.0
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from src.distributed.hdfs import HDFSClient, HDFSConfig
from src.distributed.spark import (
    SparkConfig,
    create_spark_session,
    deduplicate,
    read_spark,
    spark_sql,
    to_pandas_small,
)
from src.serialization import dumps_json

SAMPLE = Path(__file__).resolve().parent / "data" / "spark_etl_sample.csv"
EXPECTED = {
    ("VN", "organic"): (2, 80.0, 40.0),
    ("VN", "paid"): (1, 20.0, 20.0),
    ("US", "organic"): (1, 30.0, 30.0),
    ("US", "paid"): (2, 120.0, 60.0),
    ("UK", "referral"): (1, 60.0, 60.0),
    ("UK", "organic"): (1, 90.0, 90.0),
}


def _expected_map(frame) -> dict[tuple[str, str], tuple[int, float, float]]:
    result = {}
    for row in frame.collect():
        result[(row["country"], row["acquisition_channel"])] = (
            int(row["rows"]),
            round(float(row["amount_sum"]), 6),
            round(float(row["amount_mean"]), 6),
        )
    return result


def run_example() -> dict[str, Any]:
    uri = os.environ.get("HDFS_URI")
    if not uri:
        raise SystemExit("Set HDFS_URI, for example hdfs://namenode:9000")
    if not SAMPLE.exists():
        raise SystemExit(f"sample dataset not found: {SAMPLE}")

    spark = create_spark_session(
        SparkConfig(
            master=os.environ.get("SPARK_MASTER", "local[*]"),
            app_name="data-audit-spark-hdfs-example",
            extra_conf={"spark.hadoop.fs.defaultFS": uri},
        )
    )
    try:
        client = HDFSClient(spark, HDFSConfig.from_env())
        base = f"{uri.rstrip('/')}/data-audit-pipeline/spark-hdfs-example"
        input_path = f"{base}/input/sample.csv"
        output_path = f"{base}/output/aggregates.parquet"
        client.mkdirs(f"{base}/input")
        # Idempotent reruns: only this example's own directory is removed.
        if client.exists(f"{base}/output"):
            client.delete(f"{base}/output", recursive=True)
        client.copy_from_local(SAMPLE, input_path, overwrite=True)
        assert client.exists(input_path), "uploaded CSV is missing"

        frame = read_spark(spark, input_path, format="csv")
        input_rows = int(frame.count())
        deduped = deduplicate(frame)
        dedup_rows = int(deduped.count())
        prepared = deduped.dropna(subset=["amount"])
        prepared_rows = int(prepared.count())
        prepared.createOrReplaceTempView("prepared")
        source_query = (
            "SELECT country, acquisition_channel, COUNT(*) AS rows, "
            "SUM(amount) AS amount_sum, AVG(amount) AS amount_mean "
            "FROM prepared GROUP BY country, acquisition_channel"
        )
        spark_sql_result = spark_sql(spark, source_query)
        sql_pdf = to_pandas_small(spark_sql_result, limit=1000)
        sql_map = {
            (str(row.country), str(row.acquisition_channel)): (
                int(row.rows),
                round(float(row.amount_sum), 6),
                round(float(row.amount_mean), 6),
            )
            for row in sql_pdf.itertuples(index=False)
        }
        expected = {
            key: (rows, round(total, 6), round(mean, 6))
            for key, (rows, total, mean) in EXPECTED.items()
        }
        assert sql_map == expected, f"Spark SQL aggregation mismatch: {sql_map} != {expected}"

        from pyspark.sql import functions as F

        aggregated = (
            prepared.groupBy("country", "acquisition_channel")
            .agg(
                F.count(F.lit(1)).alias("rows"),
                F.sum("amount").alias("amount_sum"),
                F.avg("amount").alias("amount_mean"),
            )
        )
        aggregated.write.mode("overwrite").partitionBy("country").parquet(output_path)
        assert client.exists(output_path), "Parquet output is missing in HDFS"
        read_back = spark.read.parquet(output_path)
        output_rows = int(read_back.count())
        output_columns = list(read_back.columns)
        assert output_rows == 6, f"expected 6 Parquet rows, found {output_rows}"
        assert {"country", "acquisition_channel", "rows", "amount_sum", "amount_mean"}.issubset(output_columns)

        listing = client.list(output_path, recursive=True)
        result = {
            "hdfs_uri": uri,
            "input_path": input_path,
            "output_path": output_path,
            "input_rows": input_rows,
            "dedup_rows": dedup_rows,
            "prepared_rows": prepared_rows,
            "aggregation_rows": output_rows,
            "schema": dict(read_back.dtypes),
            "aggregations": {f"{key[0]}/{key[1]}": value for key, value in sql_map.items()},
            "hdfs_listing": listing,
            "checks": {
                "input_rows_10": input_rows == 10,
                "dedup_rows_9": dedup_rows == 9,
                "prepared_rows_8": prepared_rows == 8,
                "aggregation_rows_6": output_rows == 6,
                "expected_aggregates": sql_map == expected,
                "parquet_exists": client.exists(output_path),
            },
        }
        assert all(result["checks"].values()), result["checks"]
        return result
    finally:
        spark.stop()


def main() -> None:
    print(dumps_json(run_example(), indent=2))


if __name__ == "__main__":
    main()
