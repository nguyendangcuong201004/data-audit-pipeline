# Setup

## 1. Environment

Verified local environment:

| Item | Value |
|---|---|
| OS | Ubuntu on WSL 2 |
| Python | 3.12.16 in `.venv312` |
| Java | OpenJDK 17 (optional Spark) |
| PostgreSQL | 16.16 in Docker |
| uv | 0.13.8 |

The existing `.venv` (Python 3.14) is intentionally left untouched. Do not make
Python 3.14 the project runtime; the pinned dependencies and CI target 3.12.

```bash
uv python find 3.12
uv venv --python 3.12 --seed .venv312
uv pip install --python .venv312/bin/python -r requirements-dev.txt
.venv312/bin/python --version       # Python 3.12.16
.venv312/bin/python -m pip check
```

If `.venv312` already exists, verify its `pyvenv.cfg` before reusing it:

```bash
cat .venv312/pyvenv.cfg
.venv312/bin/python -c 'import sys; print(sys.executable, sys.version_info)'
```

## 2. Dependency groups

| File | Purpose |
|---|---|
| `requirements.txt` | Core runtime: Pandas/NumPy/SciPy/Statsmodels, DB, API, charts, Excel/Parquet |
| `requirements-dev.txt` | Core + pytest, pytest-cov, HTTPX |
| `requirements-profiling.txt` | ydata-profiling + Sweetviz (optional) |
| `requirements-mysql.txt` | PyMySQL (optional) |
| `requirements-bigdata.txt` | PySpark (optional) |

Install optional groups only when needed. `pip check` must remain clean.

## 3. PostgreSQL

Start the development database:

```bash
cp .env.example .env       # only if .env does not exist; never overwrite secrets
docker compose up -d db
docker compose exec db pg_isready -U postgres
```

Create the separate test database used by integration tests:

```bash
docker compose exec db psql -U postgres -d postgres \
  -c 'CREATE DATABASE audit_pipeline_test;'
```

`TEST_DATABASE_URL` must contain `test` in its database name; destructive test
helpers refuse to run against the development database.

Environment separation:

| Runner | DATABASE_URL |
|---|---|
| WSL / CLI / local API | `postgresql+psycopg2://postgres:postgres@localhost:5432/audit_pipeline` |
| API/dashboard inside Docker Compose | `postgresql+psycopg2://postgres:postgres@db:5432/audit_pipeline` |
| Integration tests | `postgresql+psycopg2://postgres:postgres@localhost:5432/audit_pipeline_test` |

Run the pipeline and SQL analytics:

```bash
.venv312/bin/python -m src.pipeline --strict-db
.venv312/bin/python -m src.cli database load-analytics --test-database --reset
.venv312/bin/python -m src.cli database all-queries --test-database
```

## 4. Tests

```bash
# Core suite
.venv312/bin/python -m pytest tests/ -v

# Require PostgreSQL (fail instead of skip)
REQUIRE_POSTGRES=1 .venv312/bin/python -m pytest tests/ -v

# Optional profiler adapters
.venv312/bin/python -m pytest tests/test_profiler_adapters.py -v -m profiling

# Spark (Java 17 + PySpark)
SPARK_LOCAL_IP=127.0.0.1 .venv312/bin/python -m pytest tests/test_spark.py -v -m 'spark and not hdfs'

# MySQL (requires MYSQL_TEST_URL)
MYSQL_TEST_URL=mysql+pymysql://root:root@127.0.0.1:3306/audit_pipeline_test \
  .venv312/bin/python -m pytest tests/test_mysql.py -v -m mysql
```

Tests skip optional services cleanly. CI sets `REQUIRE_POSTGRES=1` so a
PostgreSQL connection failure cannot be mistaken for success.

## 5. API and dashboard

```bash
.venv312/bin/python -m uvicorn api.main:app --reload
.venv312/bin/python -m streamlit run dashboard/app.py
```

Docker:

```bash
docker compose up --build
# API:       http://localhost:8000
# Dashboard: http://localhost:8501
```

## 6. Spark

Fundamentals and architecture: [`BIGDATA.md`](BIGDATA.md).

```bash
java -version                        # must be 17+
uv pip install --python .venv312/bin/python -r requirements-bigdata.txt
SPARK_LOCAL_IP=127.0.0.1 \
  .venv312/bin/python -m pytest tests/test_spark.py -v -m 'spark and not hdfs'
SPARK_LOCAL_IP=127.0.0.1 .venv312/bin/python -m examples.spark_etl
```

Expected sample output: 10 input rows, 9 after exact dedup, 8 after null drop,
6 aggregates, Parquet read-back 6. `SparkConfig.master` defaults to `local[*]`.
A remote master can be supplied without changing application code:

```python
from src.distributed.spark import SparkConfig, create_spark_session
spark = create_spark_session(SparkConfig(master="spark://host:7077", app_name="etl"))
```

## 7. HDFS

Fundamentals, NameNode/DataNode, architecture and E2E expected results:
[`BIGDATA.md`](BIGDATA.md).

Start the optional cluster (never started by default):

```bash
docker compose -f docker-compose.hdfs.yml up -d
curl -fs http://localhost:9870/
docker compose -f docker-compose.hdfs.yml exec namenode hdfs dfsadmin -report
```

Preferred local verification, including the real end-to-end example:

```bash
./scripts/verify_hdfs_in_container.sh
```

Manual path inside the Docker network / Linux host:

```bash
export HDFS_URI=hdfs://namenode:9000
# On a host that can route the DataNode IP, use:
# export HDFS_USE_DATANODE_HOSTNAME=0
.venv312/bin/python -m examples.spark_hdfs_etl
```

### Docker Desktop / WSL networking note

The HDFS DataNode advertises its internal Docker address. Docker Desktop may
not route that address from the WSL network, even when the NameNode UI/RPC port
is reachable. In that case:

1. Use `./scripts/verify_hdfs_in_container.sh`, which runs the client in a
   container attached to the Compose network where `namenode`/`datanode` resolve.
2. Or configure a proper external Hadoop cluster with reachable DataNodes.
3. Do **not** mark HDFS integration verified based only on a `file://` test or
   a NameNode health check.

Teardown (does not touch PostgreSQL):

```bash
docker compose -f docker-compose.hdfs.yml down
# Add -v only if you intentionally want to delete HDFS volumes.
```

## 8. Optional profilers

```bash
uv pip install --python .venv312/bin/python -r requirements-profiling.txt
.venv312/bin/python -m pytest tests/test_profiler_adapters.py -v -m profiling
```

`setuptools` is included because ydata-profiling still imports
`pkg_resources`. The core Auto-EDA engine does not require either profiler.

## 9. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `docker: command not found` | Enable Docker Desktop → WSL integration for this distro |
| `localhost:5432` no response | Start `docker compose up -d db`, check port 5432 |
| Tests skip PostgreSQL | Start DB or set `REQUIRE_POSTGRES=1` to fail instead |
| `pyarrow requires NumPy 2` | Use pinned PyArrow 18.1.0 with NumPy 1.26.4; do not mix PyArrow 26 |
| Spark JVM error | Install Java 17+, set `JAVA_HOME`, keep PySpark 4.0.5 |
| HDFS write refused | DataNode address/hostname issue; use container network or external cluster |
| ydata import `pkg_resources` | Install `requirements-profiling.txt` (includes setuptools) |
