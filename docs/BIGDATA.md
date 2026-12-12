# Big Data Setup: Apache Spark & Hadoop HDFS

This guide covers the optional distributed-processing layer. Spark/Hadoop are
**not** required by the core web/analytics application; all code is under
`src/distributed/` and the dependencies are isolated in
`requirements-bigdata.txt`.

Verified locally with:

| Component | Version |
|---|---|
| Python | 3.12.16 (`.venv312`) |
| PySpark | 4.0.5 |
| Java | OpenJDK 17 |
| HDFS images | Hadoop 3.2.1 (`bde2020/hadoop-*:2.0.0-hadoop3.2.1-java8`) |
| Spark mode | `local[*]` / tests use `local[2]` |

## 1. Spark architecture in one page

Spark runs a **driver** JVM plus one or more **executor** JVMs. The driver:

1. builds a logical plan from DataFrame operations,
2. optimizes it (Catalyst),
3. splits work into partitions/tasks,
4. schedules tasks through a cluster manager.

A local run (`local[*]`) uses one JVM with multiple threads; it exercises the
same DataFrame/Spark SQL APIs but is **not** a distributed-cluster benchmark.

Key concepts:

- **Partition** — a chunk of data processed by one task.
- **Transformation** — lazy operation (`filter`, `select`, `groupBy`, `join`).
- **Action** — triggers execution (`count`, `collect`, `show`, `write`).
- **Shuffle** — data redistribution for `groupBy`/`join`; expensive.
- **Lazy evaluation** — transformations build a plan; actions execute it.

## 2. DataFrame API used in this repository

`src/distributed/spark.py` provides:

| Operation | Function |
|---|---|
| Read CSV/JSON/Parquet | `read_spark` |
| Typed filtering | `filter_frame` |
| Cast columns | `cast_columns` |
| Fill nulls / drop nulls | `fill_missing`, `drop_nulls` |
| Deterministic dedup | `deduplicate` / `drop_duplicates` |
| Group/aggregate | `aggregate` |
| Join | `join_frames` |
| Window functions | `window_analysis` |
| Spark SQL | `spark_sql` |
| Parquet/CSV/JSON write | `write_spark` |
| Bounded driver collect | `to_pandas_small` |

Example:

```python
from src.distributed.spark import SparkConfig, create_spark_session, read_spark, filter_frame, aggregate

spark = create_spark_session(SparkConfig(master="local[*]"))
df = read_spark(spark, "examples/data/spark_etl_sample.csv", format="csv")
filtered = filter_frame(df, [{"column": "amount", "op": "gte", "value": 20}])
result = aggregate(filtered, "country", {"amount": ["sum", "mean"], "quantity": "sum"})
result.show()
spark.stop()
```

### Deterministic deduplication

- Exact-row dedup uses `dropDuplicates()`; the resulting set is deterministic.
- Dedup by a key **requires** an explicit `order_by`:
  ```python
  deduplicate(df, subset=["user_id"], order_by=["updated_at", "user_id"])
  ```
  The first row per key is selected; remaining columns are tie-breakers. The
  function refuses to silently keep an arbitrary row when no ordering is
  supplied.

## 3. Spark SQL

`spark_sql` registers validated temporary views and runs trusted SQL:

```python
from src.distributed.spark import spark_sql

df.createOrReplaceTempView("prepared")
spark_sql(spark, """
    SELECT country, COUNT(*) AS rows, SUM(amount) AS total_amount
    FROM prepared
    GROUP BY country
""").show()
```

The ETL pipeline uses Spark SQL for a second aggregation path and compares it
with the DataFrame aggregation, so a SQL regression is detected.

## 4. Parquet

Spark reads and writes Parquet efficiently:

```python
df.write.mode("overwrite").partitionBy("country").parquet("outputs/example.parquet")
loaded = spark.read.parquet("outputs/example.parquet")
```

`src/distributed/pipeline.py` validates Parquet by reading it back and checking
row count, schema and partition files.

## 5. Run the local Spark ETL example

```bash
uv pip install --python .venv312/bin/python -r requirements-bigdata.txt
SPARK_LOCAL_IP=127.0.0.1 .venv312/bin/python -m examples.spark_etl
```

Sample: `examples/data/spark_etl_sample.csv` (synthetic, deterministic).

Expected output:

```text
Input rows: 10
After exact dedup: 9
After null drop: 8
Aggregate rows: 6
Spark/Pandas equivalent: True
Spark SQL equivalent: True
Parquet rows read back: 6
Parquet: outputs/examples/spark/aggregates
```

The pipeline:

1. uses Spark as the processing engine,
2. deduplicates exact rows deterministically,
3. drops null amounts,
4. aggregates by country/channel,
5. runs Spark SQL,
6. writes partitioned Parquet and reads it back,
7. performs a **bounded** Pandas comparison only when input rows are below
   `comparison_max_rows` (default 100,000),
8. can append run-tagged aggregates to PostgreSQL without replacing tables.

## 6. HDFS fundamentals

HDFS is a distributed filesystem:

- **NameNode** stores namespace metadata (files, directories, block locations).
- **DataNode** stores actual blocks and serves reads/writes.
- Files are split into blocks and replicated (here replication = 1 for a local
  single-node demo; production usually uses 3).
- HDFS is accessed through URIs such as `hdfs://namenode:9000/path`.
- A Secondary NameNode (not used here) is not a standby NameNode.

This repository uses a single NameNode + single DataNode for a lightweight
local environment. YARN, MapReduce, HA and production security are intentionally
out of scope.

## 7. Start the optional HDFS cluster

```bash
docker compose -f docker-compose.hdfs.yml up -d
curl -fs http://localhost:9870/                 # NameNode UI
docker compose -f docker-compose.hdfs.yml exec namenode hdfs dfsadmin -report
```

The Compose file:

- is a separate project (`data-audit-pipeline-hdfs`),
- exposes NameNode RPC/UI and DataNode ports,
- uses named volumes,
- is never started by the default `docker-compose.yml`,
- pins Hadoop 3.2.1 images.

Stop it without deleting volumes:

```bash
docker compose -f docker-compose.hdfs.yml down
```

## 8. HDFS client operations

`src/distributed/hdfs.py` uses Spark's Hadoop JVM `FileSystem` — a real client,
not a mock or Pandas local-file shortcut.

```python
from src.distributed.hdfs import HDFSConfig, HDFSClient

config = HDFSConfig(uri="hdfs://namenode:9000")
client = HDFSClient(spark, config)

client.mkdirs("hdfs://namenode:9000/data-audit-pipeline")
client.copy_from_local("local.csv", "hdfs://namenode:9000/data-audit-pipeline/local.csv", overwrite=True)
client.copy_to_local("hdfs://namenode:9000/data-audit-pipeline/local.csv", "downloaded.csv", overwrite=True)
client.write_text("hdfs://namenode:9000/data-audit-pipeline/note.txt", "hello\n")
print(client.read_text("hdfs://namenode:9000/data-audit-pipeline/note.txt"))
print(client.list("hdfs://namenode:9000/data-audit-pipeline", recursive=True))
```

Spark can also read/write directly:

```python
client.write_spark(aggregated, "hdfs://namenode:9000/.../aggregates.parquet", format="parquet")
loaded = client.read_spark("hdfs://namenode:9000/.../aggregates.parquet", format="parquet")
```

## 9. End-to-end CSV → HDFS → Spark SQL → Parquet in HDFS

Use the deterministic sample and run **inside a container attached to the HDFS
Compose network** when Docker Desktop/WSL cannot route the DataNode IP:

```bash
docker compose -f docker-compose.hdfs.yml up -d
./scripts/verify_hdfs_in_container.sh
```

The script runs the two live HDFS tests and:

```bash
HDFS_URI=hdfs://namenode:9000 \
  .venv312/bin/python -m examples.spark_hdfs_etl
```

Expected results:

| Step | Result |
|---|---:|
| Input CSV rows | 10 |
| After exact duplicate removal | 9 |
| After dropping null amount | 8 |
| Aggregate groups | 6 |
| Parquet rows read back | 6 |

Expected aggregates:

| Country / channel | Rows | Sum | Mean |
|---|---:|---:|---:|
| VN / organic | 2 | 80.0 | 40.0 |
| VN / paid | 1 | 20.0 | 20.0 |
| US / organic | 1 | 30.0 | 30.0 |
| US / paid | 2 | 120.0 | 60.0 |
| UK / referral | 1 | 60.0 | 60.0 |
| UK / organic | 1 | 90.0 | 90.0 |

The example asserts all checks and prints HDFS paths, schema, Parquet listing
and expected aggregates.

## 10. Docker Desktop / WSL networking note

The HDFS DataNode advertises its internal Docker address. On Docker Desktop for
WSL, the WSL host may reach the NameNode port but not the DataNode block-transfer
port. Running the client inside the Compose network avoids this. For a Linux
host/CI runner where the DataNode IP is routable, set:

```bash
export HDFS_USE_DATANODE_HOSTNAME=0
```

Do not treat a NameNode health check or `file://` test as live HDFS verification.

## 11. Tests

```bash
# Spark local; skips cleanly if PySpark is absent
SPARK_LOCAL_IP=127.0.0.1 .venv312/bin/python -m pytest tests/test_spark.py -v -m 'spark and not hdfs'

# Live HDFS (cluster required)
./scripts/verify_hdfs_in_container.sh
# or inside the network:
HDFS_URI=hdfs://namenode:9000 REQUIRE_HDFS=1 \
  .venv312/bin/python -m pytest tests/test_spark.py -v -m hdfs
```

The suite covers transformations, deterministic dedup, filtering, nulls,
joins, groupBy, Spark SQL, Parquet roundtrip, bounded Pandas equivalence,
append-only database sink, HDFS upload/download, direct text write/read,
directory listing/mkdir, Spark read/write to HDFS, and the end-to-end ETL.
Local run with PostgreSQL/MySQL/Spark enabled: **182 passed, 2 skipped** (the
two live-HDFS tests skip without `HDFS_URI`). The live HDFS run adds **2
passes** and also executes `examples.spark_hdfs_etl` successfully.

## 12. Local vs distributed execution

| Aspect | Local (`local[*]`) | Cluster |
|---|---|---|
| Driver/executors | Same JVM | Separate JVMs/machines |
| Data scale | Single machine | Distributed storage/compute |
| Shuffles | Local threads | Network transfers |
| Fault tolerance | Process-level | Executor/worker recovery |
| Configuration | `SparkConfig(master="local[*]")` | `spark://...`, YARN, Kubernetes |
| This project | Verified | Not claimed |

A remote master can be configured without changing application code:

```python
SparkConfig(master="spark://host:7077", app_name="etl")
```

## 13. Troubleshooting

| Symptom | Fix |
|---|---|
| `PySpark is not installed` | `uv pip install -r requirements-bigdata.txt` |
| Java error | Install Java 17+, set `JAVA_HOME` |
| `WinUtils`/native Hadoop warning on Windows | Use WSL/Linux for Spark |
| NameNode reachable, DataNode refused | Run client in Compose network; see networking note |
| HDFS path missing | `mkdirs` before upload; check `client.list(..., recursive=True)` |
| Pandas comparison skipped | Input exceeds `comparison_max_rows`; this is intentional |
| Database sink not written | Aggregate collection exceeded `max_collect_rows` or DB unavailable |

## 14. Limitations

- Local Spark is not a distributed performance claim.
- HDFS is a single-node demo; no HA/YARN/MapReduce.
- HDFS from the WSL host is blocked by Docker Desktop networking in this
  environment; verification was performed inside the Docker network.
- Spark/Parquet outputs use overwrite for produced artifacts; the optional DB
  sink appends run-tagged rows and never replaces a table.
- A full Pandas load is deliberately avoided for large inputs; equivalence
  checks are bounded and skipped with an explicit reason.
