from __future__ import annotations

import os
import uuid
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import text

from src import db
from src.distributed.hdfs import HDFSConfig, HDFSClient
from src.distributed.pipeline import run_distributed_pipeline
from src.distributed.spark import (
    SparkConfig,
    aggregate,
    cast_columns,
    create_spark_session,
    deduplicate,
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


@pytest.fixture
def sample_csv() -> Path:
    return Path(__file__).resolve().parent.parent / "examples" / "data" / "spark_etl_sample.csv"


@pytest.mark.spark
def test_spark_transformations(spark_session, csv_path: Path) -> None:
    frame = read_spark(spark_session, csv_path, format="csv")
    assert frame.count() == 6
    filtered = filter_frame(frame, [{"column": "amount", "op": "gte", "value": 20}])
    assert filtered.count() == 4
    filled = fill_missing(frame, {"country": "unknown"})
    assert filled.filter("country = 'unknown'").count() == 1
    deduped = drop_duplicates(frame)
    assert deduped.count() == 6
    with pytest.raises(ValueError, match="requires order_by"):
        drop_duplicates(frame, ["country"])
    ordered = drop_duplicates(frame, ["country"], order_by="user_id")
    assert ordered.count() == 4
    ordered_countries = {row.country for row in ordered.collect() if row.country is not None}
    assert ordered_countries == {"VN", "US", "UK"}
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
def test_deterministic_deduplication(spark_session, sample_csv: Path) -> None:
    frame = read_spark(spark_session, sample_csv, format="csv")
    assert frame.count() == 10
    exact = deduplicate(frame)
    assert exact.count() == 9
    with pytest.raises(ValueError, match="requires order_by"):
        deduplicate(frame, subset=["country"])
    selected = deduplicate(frame, subset=["country"], order_by="user_id")
    assert selected.count() == 3
    rows = {row.country: row.user_id for row in selected.collect()}
    assert rows == {"VN": 1, "US": 3, "UK": 5}


@pytest.mark.spark
def test_parquet_roundtrip_local(spark_session, sample_csv: Path, tmp_path: Path) -> None:
    frame = read_spark(spark_session, sample_csv, format="csv")
    path = tmp_path / "parquet"
    frame.write.mode("overwrite").parquet(str(path))
    loaded = read_spark(spark_session, path, format="parquet")
    assert loaded.count() == 10
    assert set(loaded.columns) == set(frame.columns)
    assert dict(loaded.dtypes)["amount"] == "double"


@pytest.mark.spark
def test_distributed_pipeline_matches_pandas(spark_session, sample_csv: Path, tmp_path: Path) -> None:
    result = run_distributed_pipeline(
        sample_csv,
        tmp_path / "spark-output",
        master="local[2]",
        group_by=["country", "acquisition_channel"],
        value_columns=["amount"],
        spark=spark_session,
        comparison_max_rows=100,
    )
    assert result["spark_rows"] == 10
    assert result["dedup_rows"] == 9
    assert result["prepared_rows"] == 8
    assert result["aggregate_rows"] == 6
    assert result["spark_counts"]["duplicates_removed"] == 1
    assert result["comparison"]["equivalent"] is True
    assert result["comparison"]["counts"]["equivalent"] is True
    assert result["comparison"]["max_abs_diff"]["amount_sum"] <= 1e-6
    assert result["sql_comparison"]["performed"] is True
    assert result["sql_comparison"]["equivalent"] is True
    assert result["spark_sql_rows"] == 6
    assert result["parquet"]["rows"] == 6
    assert result["parquet"]["row_count_matches"] is True
    assert result["parquet"]["schema"]["amount_sum"] == "double"
    assert Path(result["artifacts"]["parquet"]).exists()
    assert Path(tmp_path / "spark-output" / "distributed_result.json").exists()


@pytest.mark.spark
def test_pipeline_matches_pandas_with_null_group_keys(
    spark_session, csv_path: Path, tmp_path: Path
) -> None:
    result = run_distributed_pipeline(
        csv_path,
        tmp_path / "spark-null-groups",
        group_by=["country", "acquisition_channel"],
        value_columns=["amount"],
        spark=spark_session,
        comparison_max_rows=100,
    )
    assert result["comparison"]["equivalent"] is True
    assert result["spark_counts"]["nulls_amount"] == 1
    assert result["pandas_counts"]["nulls_amount"] == 1
    assert result["spark_counts"]["prepared_rows"] == 5


@pytest.mark.spark
def test_large_input_skips_full_pandas_load(spark_session, sample_csv: Path, tmp_path: Path) -> None:
    result = run_distributed_pipeline(
        sample_csv,
        tmp_path / "spark-skip",
        group_by=["country", "acquisition_channel"],
        value_columns=["amount"],
        spark=spark_session,
        comparison_max_rows=1,
    )
    assert result["comparison"]["performed"] is False
    assert result["comparison"]["equivalent"] is None
    assert result["pandas_counts"]["skipped"] is True
    assert result["sql_comparison"]["equivalent"] is True
    assert result["parquet"]["rows"] == 6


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
    client.write_text(f"{uri}/note.txt", "hello hdfs\n")
    assert client.read_text(f"{uri}/note.txt") == "hello hdfs"
    frame = client.read_spark(f"{uri}/uploaded.csv", format="csv")
    client.write_spark(frame, f"{uri}/parquet", format="parquet")
    assert any(entry["path"].endswith(".parquet") for entry in client.list(f"{uri}/parquet"))


@pytest.mark.spark
@pytest.mark.postgres
def test_distributed_database_sink_appends(
    spark_session, sample_csv: Path, tmp_path: Path, postgres_engine
) -> None:
    table = f"test_spark_db_{uuid.uuid4().hex[:8]}"
    try:
        first = run_distributed_pipeline(
            sample_csv,
            tmp_path / "db-output-1",
            group_by=["country", "acquisition_channel"],
            value_columns=["amount"],
            spark=spark_session,
            database_url=postgres_engine.url.render_as_string(hide_password=False),
            database_table=table,
        )
        assert first["database"]["written"] is True
        assert first["database"]["if_exists"] == "append"
        second = run_distributed_pipeline(
            sample_csv,
            tmp_path / "db-output-2",
            group_by=["country", "acquisition_channel"],
            value_columns=["amount"],
            spark=spark_session,
            database_url=postgres_engine.url.render_as_string(hide_password=False),
            database_table=table,
        )
        assert second["database"]["etl_run_id"] != first["database"]["etl_run_id"]
        count = db.read_dataframe(postgres_engine, table)
        assert len(count) == 12, "both ETL runs must be appended, not replaced"
        assert {"etl_run_id", "created_at"}.issubset(count.columns)
    finally:
        with postgres_engine.begin() as conn:
            conn.execute(text(f'DROP TABLE IF EXISTS "{table}"'))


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


@pytest.mark.hdfs
def test_hdfs_spark_sql_parquet_end_to_end(spark_session, sample_csv: Path, tmp_path: Path) -> None:
    if not os.environ.get("HDFS_URI"):
        pytest.skip("HDFS_URI is not configured")
    from src.distributed.spark import deduplicate, read_spark, spark_sql, to_pandas_small

    config = HDFSConfig.from_env()
    client = HDFSClient(spark_session, config)
    base = f"{config.uri.rstrip('/')}/data-audit-pipeline-tests/{tmp_path.name}"
    input_path = f"{base}/input/sample.csv"
    output_path = f"{base}/output/aggregates.parquet"
    client.delete(base, recursive=True)
    client.mkdirs(f"{base}/input")
    client.copy_from_local(sample_csv, input_path, overwrite=True)

    frame = read_spark(spark_session, input_path, format="csv")
    assert frame.count() == 10
    deduped = deduplicate(frame)
    assert deduped.count() == 9
    prepared = deduped.dropna(subset=["amount"])
    assert prepared.count() == 8
    prepared.createOrReplaceTempView("hdfs_prepared")
    sql_frame = spark_sql(
        spark_session,
        "SELECT country, acquisition_channel, COUNT(*) AS rows, "
        "SUM(amount) AS amount_sum, AVG(amount) AS amount_mean "
        "FROM hdfs_prepared GROUP BY country, acquisition_channel",
    )
    sql_pdf = to_pandas_small(sql_frame, limit=100)
    assert len(sql_pdf) == 6
    expected = {
        ("VN", "organic"): (2, 80.0, 40.0),
        ("VN", "paid"): (1, 20.0, 20.0),
        ("US", "organic"): (1, 30.0, 30.0),
        ("US", "paid"): (2, 120.0, 60.0),
        ("UK", "referral"): (1, 60.0, 60.0),
        ("UK", "organic"): (1, 90.0, 90.0),
    }
    actual = {
        (str(row.country), str(row.acquisition_channel)): (
            int(row.rows),
            round(float(row.amount_sum), 6),
            round(float(row.amount_mean), 6),
        )
        for row in sql_pdf.itertuples(index=False)
    }
    assert actual == expected

    sql_frame.write.mode("overwrite").partitionBy("country").parquet(output_path)
    assert client.exists(output_path)
    read_back = read_spark(spark_session, output_path, format="parquet")
    assert read_back.count() == 6
    assert {"country", "acquisition_channel", "rows", "amount_sum", "amount_mean"}.issubset(read_back.columns)
    assert dict(read_back.dtypes)["amount_sum"] == "double"
    files = client.list(output_path, recursive=True)
    assert any(entry["path"].endswith(".parquet") and not entry["is_dir"] for entry in files)
