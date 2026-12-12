from __future__ import annotations

import os
from pathlib import Path

import pandas as pd
import pytest

from src.distributed.hdfs import HDFSConfig, HDFSClient
from src.distributed.pipeline import run_distributed_pipeline
from src.distributed.spark import (
    SparkConfig,
    aggregate,
    cast_columns,
    create_spark_session,
    drop_duplicates,
    drop_nulls,
    fill_missing,
    filter_frame,
    join_frames,
    read_spark,
    spark_sql,
    to_pandas_small,
    window_analysis,
)


@pytest.fixture
def csv_path(tmp_path: Path) -> Path:
    path = tmp_path / "data.csv"
    pd.DataFrame(
        {
            "user_id": [1, 2, 3, 4, 5, 6],
            "country": ["VN", "VN", "US", "US", "UK", None],
            "acquisition_channel": ["a", "b", "a", "b", "a", "b"],
            "amount": [10.0, 20.0, None, 40.0, 50.0, 60.0],
            "quantity": [1, 2, 3, 4, 5, 6],
        }
    ).to_csv(path, index=False)
    return path


@pytest.mark.spark
def test_spark_transformations(spark_session, csv_path: Path) -> None:
    frame = read_spark(spark_session, csv_path, format="csv")
    assert frame.count() == 6
    filtered = filter_frame(frame, [{"column": "amount", "op": "gte", "value": 20}])
    assert filtered.count() == 4
    filled = fill_missing(frame, {"country": "unknown"})
    assert filled.filter("country = 'unknown'").count() == 1
    deduped = drop_duplicates(frame, ["country"])
    assert deduped.count() == 4
    dropped = drop_nulls(frame, ["amount"])
    assert dropped.count() == 5
    casted = cast_columns(frame, {"quantity": "long"})
    assert dict(casted.dtypes)["quantity"] in {"long", "bigint"}
    agg = aggregate(frame, "country", {"amount": ["sum", "mean"], "quantity": "sum"})
    assert "amount_sum" in agg.columns
    assert to_pandas_small(agg).shape[0] == 4
    joined = join_frames(
        frame.select("user_id", "country"),
        frame.select("user_id", "amount"),
        on="user_id",
        how="left",
    )
    assert joined.count() == 6
    ranked = window_analysis(
        frame, partition_by=["country"], order_by="amount", output="rank", operation="rank"
    )
    assert "rank" in ranked.columns
    sql = spark_sql(
        spark_session,
        "SELECT country, COUNT(*) AS n FROM data GROUP BY country",
        {"data": frame},
    )
    assert to_pandas_small(sql).shape[0] == 4


@pytest.mark.spark
def test_distributed_pipeline_matches_pandas(spark_session, csv_path: Path, tmp_path: Path) -> None:
    result = run_distributed_pipeline(
        csv_path,
        tmp_path / "spark-output",
        master="local[2]",
        group_by=["country", "acquisition_channel"],
        value_columns=["amount"],
        spark=spark_session,
    )
    assert result["comparison"]["equivalent"] is True
    assert result["comparison"]["max_abs_diff"]["amount_sum"] <= 1e-6
    assert Path(result["artifacts"]["parquet"]).exists()
    assert result["spark_sql_rows"] >= 1
    assert Path(tmp_path / "spark-output" / "distributed_result.json").exists()


@pytest.mark.spark
def test_hdfs_client_local_filesystem(spark_session, csv_path: Path, tmp_path: Path) -> None:
    uri = f"file://{tmp_path}"
    client = HDFSClient(spark_session, HDFSConfig(uri=uri, allow_local_filesystem=True))
    assert client.exists(f"{uri}/data.csv")
    entries = client.list(uri)
    assert any(entry["path"].endswith("data.csv") for entry in entries)
    client.copy_from_local(csv_path, f"{uri}/uploaded.csv", overwrite=True)
    assert client.exists(f"{uri}/uploaded.csv")
    downloaded = tmp_path / "downloaded.csv"
    client.copy_to_local(f"{uri}/uploaded.csv", downloaded, overwrite=True)
    assert downloaded.exists()
    text = client.read_text(f"{uri}/uploaded.csv")
    assert "user_id" in text
    frame = client.read_spark(f"{uri}/uploaded.csv", format="csv")
    client.write_spark(frame, f"{uri}/parquet", format="parquet")
    assert any(entry["path"].endswith(".parquet") for entry in client.list(f"{uri}/parquet"))


@pytest.mark.hdfs
def test_hdfs_real_integration(spark_session, tmp_path: Path) -> None:
    if not os.environ.get("HDFS_URI"):
        pytest.skip("HDFS_URI is not configured; local FileSystem tests cover client plumbing")
    config = HDFSConfig.from_env()
    client = HDFSClient(spark_session, config)
    remote = f"{config.uri.rstrip('/')}/data-audit-pipeline-tests/{tmp_path.name}"
    local = tmp_path / "probe.csv"
    pd.DataFrame({"id": [1, 2], "value": ["a", "b"]}).to_csv(local, index=False)
    client.mkdirs(remote)
    client.copy_from_local(local, f"{remote}/probe.csv", overwrite=True)
    assert client.exists(f"{remote}/probe.csv")
    assert "id,value" in client.read_text(f"{remote}/probe.csv")
