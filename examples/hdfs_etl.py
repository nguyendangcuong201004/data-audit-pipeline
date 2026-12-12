"""HDFS read/write example.

Requires a live HDFS cluster and:
    export HDFS_URI=hdfs://namenode:9000
    export HADOOP_CONF_DIR=/path/to/hadoop/conf   # optional
Run:
    .venv312/bin/python -m examples.hdfs_etl
"""
from __future__ import annotations

import os
from pathlib import Path

from src.config import JOB_POSTINGS_CSV
from src.distributed.hdfs import HDFSClient, HDFSConfig
from src.distributed.spark import SparkConfig, create_spark_session


def main() -> None:
    uri = os.environ.get("HDFS_URI")
    if not uri:
        raise SystemExit("Set HDFS_URI, for example hdfs://namenode:9000")
    spark = create_spark_session(
        SparkConfig(
            master=os.environ.get("SPARK_MASTER", "local[*]"),
            app_name="data-audit-hdfs-example",
            hadoop_conf_dir=os.environ.get("HADOOP_CONF_DIR") or None,
            extra_conf={"spark.hadoop.fs.defaultFS": uri},
        )
    )
    base = f"{uri.rstrip('/')}/data-audit-pipeline"
    try:
        client = HDFSClient(spark, HDFSConfig.from_env())
        remote = f"{base}/job_postings.csv"
        client.mkdirs(base)
        client.copy_from_local(JOB_POSTINGS_CSV, remote, overwrite=True)
        print(f"Uploaded: {client.list(base)}")
        frame = client.read_spark(remote, format="csv")
        print(f"Spark rows from HDFS: {frame.count()}")
        parquet_remote = f"{base}/job_postings.parquet"
        client.write_spark(frame, parquet_remote, format="parquet")
        print(f"Parquet entries: {client.list(parquet_remote)}")
        print(f"Sample file: {client.read_text(remote)[:200]}")
        Path("outputs/examples").mkdir(parents=True, exist_ok=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
