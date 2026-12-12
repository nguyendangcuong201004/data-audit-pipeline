# Data Audit, Analytics & Auto-EDA Platform

An end-to-end Python platform built on the original `data-audit-pipeline`:
data ingestion → validation/cleaning → feature engineering → statistical
analysis → automated EDA → visualization → reports, with PostgreSQL/SQL
analytics, FastAPI, Streamlit and an optional PySpark/HDFS backend.

The original quality, profiling, anomaly, funnel, experiment and business
modules remain in place and keep their existing CLI/API behaviour. This is an
extension of one repository, not a replacement project or a collection of
disconnected demos.

## Highlights

| Area | Implemented |
|---|---|
| Ingestion | CSV, Excel (.xlsx), JSON, JSONL/NDJSON, Parquet; format/encoding/delimiter/sheet/column/dtype options; metadata and malformed-file errors |
| Cleaning | Missing-value strategies, duplicates, type conversion policies, validation rules, string normalization, full audit trail |
| Transformations | Filter, select, sort, group/aggregate, merge/join, pivot, pivot table, melt, safe derived columns |
| Feature engineering | Datetime features, numeric transforms, one-hot/frequency encoding, group aggregates |
| Large data | Deep memory reports, integer/float downcasting, category optimization, chunked CSV aggregation, compressed Parquet |
| Statistics | Descriptive statistics, distributions, Pearson/Spearman, t-tests, paired t-test, ANOVA, Kruskal-Wallis, chi-square, two-proportion z-test, effect sizes, p-value adjustment, OLS |
| Auto-EDA | Semantic type inference, univariate/bivariate/multivariate analysis, outliers, quality integration, deterministic insights, chart specifications |
| Visualization | Matplotlib, Seaborn, Plotly (interactive HTML), correlation heatmaps, missingness, distributions, scatter, time trends |
| Reports | HTML, strict JSON and Markdown; optional ydata-profiling and Sweetviz adapters |
| Database | PostgreSQL (primary), SQLAlchemy DataFrame I/O, batch insertion, inspection, transactions, profiling, optional MySQL |
| SQL analytics | Real SELECT/JOIN/GROUP BY/HAVING/subquery/CTE/window queries on synthetic relational tables |
| API | Legacy endpoints preserved plus upload/ingest/clean/quality/profile/statistics/EDA/report/run endpoints |
| Dashboard | Upload → preview → schema → quality → cleaning → stats/EDA → charts → downloadable reports |
| Big Data | Optional PySpark transformations/Spark SQL/Parquet, HDFS client, distributed ETL with Pandas equivalence report |
| Engineering | 3.12 environment, pytest suite, PostgreSQL/Spark/MySQL CI jobs, Docker + Compose, run metadata and safe paths |

## Architecture

```mermaid
flowchart TD
    U[Files / uploads] --> I[Ingestion]
    I --> S[Schema inference]
    S --> C[Cleaning + validation]
    C --> F[Feature engineering / transforms]
    F --> A[Statistics + Auto-EDA]
    A --> V[Matplotlib / Seaborn / Plotly]
    A --> R[HTML / JSON / Markdown reports]
    C --> P[(PostgreSQL / MySQL)]
    P --> Q[SQL analytics]
    A --> API[FastAPI]
    R --> API
    API --> D[Streamlit]
    F --> SA[Spark DataFrame / Spark SQL]
    SA --> H[HDFS / Parquet]
    SA --> E[Distributed ETL + Pandas comparison]
    E --> P
```

Detailed module and data-flow documentation: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

## Quick Start (verified environment)

The project uses **Python 3.12.16** in `.venv312`. The WSL default Python 3.14
environment is intentionally not modified.

```bash
cd data-audit-pipeline

# Verify / create the project environment
uv python find 3.12
uv venv --python 3.12 --seed .venv312
uv pip install --python .venv312/bin/python -r requirements-dev.txt

# Optional adapters
# uv pip install --python .venv312/bin/python -r requirements-profiling.txt
# uv pip install --python .venv312/bin/python -r requirements-mysql.txt
# uv pip install --python .venv312/bin/python -r requirements-bigdata.txt

.venv312/bin/python --version       # 3.12.16
.venv312/bin/python -m pip check
```

PostgreSQL (local development):

```bash
cp .env.example .env                 # only if .env does not exist
docker compose up -d db
docker compose exec db psql -U postgres -d postgres -c 'CREATE DATABASE audit_pipeline_test;'
```

The application runs from WSL with `localhost`; the API container uses the
Compose service hostname `db`. Do not copy the Docker URL into the host `.env`.

```bash
.venv312/bin/python -m pytest tests/ -v
.venv312/bin/python -m src.pipeline --strict-db
```

### Run the original CLI commands

```bash
.venv312/bin/python -m src.cli quality
.venv312/bin/python -m src.cli profile
.venv312/bin/python -m src.cli anomalies --column salary
.venv312/bin/python -m src.cli funnel
.venv312/bin/python -m src.cli experiment
.venv312/bin/python -m src.cli business
```

### New CLI commands

```bash
# Ingestion
.venv312/bin/python -m src.cli ingest --input data/synthetic/transactions.csv --format csv --output /tmp/transactions.parquet

# Cleaning with a JSON configuration
cat > /tmp/clean.json <<'JSON'
{
  "missing": {"transaction_amount": "median"},
  "duplicates": {"subset": ["user_id"], "keep": "first"},
  "conversions": {"transaction_date": {"target": "datetime", "errors": "coerce"}}
}
JSON
.venv312/bin/python -m src.cli clean --input data/synthetic/transactions.csv --config /tmp/clean.json

# Statistics / EDA / charts / full report
.venv312/bin/python -m src.cli statistics --input data/synthetic/transactions.csv --columns transaction_amount,revenue
.venv312/bin/python -m src.cli eda --input data/synthetic/transactions.csv
.venv312/bin/python -m src.cli visualize --input data/synthetic/transactions.csv --output-dir outputs/charts --interactive
.venv312/bin/python -m src.cli report --input data/synthetic/transactions.csv --output-dir outputs/report --no-optional-profilers
.venv312/bin/python -m src.cli benchmark --rows 100000 1000000
```

### FastAPI

```bash
.venv312/bin/python -m uvicorn api.main:app --reload
# OpenAPI docs: http://127.0.0.1:8000/docs
```

The ten original endpoints are still available. Dataset workflow examples:

```bash
curl -F 'file=@data/raw/job_postings.csv' http://127.0.0.1:8000/datasets/upload
curl -X POST http://127.0.0.1:8000/datasets/<id>/ingest -H 'Content-Type: application/json' -d '{}'
curl -X POST http://127.0.0.1:8000/datasets/<id>/quality -H 'Content-Type: application/json' -d '{}'
curl -X POST http://127.0.0.1:8000/datasets/<id>/reports -H 'Content-Type: application/json' -d '{"include_optional_profilers": false}'
curl -OJ http://127.0.0.1:8000/runs/<run_id>/reports/html
```

Uploads are size-limited (`MAX_UPLOAD_BYTES`, default 50 MB), stored under
server-generated UUID paths, and rejected if they escape the workspace.
See [`docs/API.md`](docs/API.md).

### Streamlit

```bash
.venv312/bin/python -m streamlit run dashboard/app.py
```

The **Dataset Workspace** tab provides the full upload/clean/analyze/report
workflow. The other tabs preserve the original quality/funnel/experiment/business
views.

### SQL analytics

```bash
.venv312/bin/python -m src.cli database load-analytics --test-database --reset
.venv312/bin/python -m src.cli database all-queries --test-database
.venv312/bin/python -m src.cli database catalog
```

Named queries demonstrate SELECT/WHERE, INNER/LEFT JOIN, GROUP BY/HAVING,
aggregates, subqueries, CTEs and window functions. They are parameterised and
identified by a trusted registry; arbitrary SQL is not exposed by the API.

### Spark

```bash
# Optional environment (Java 17 required)
uv pip install --python .venv312/bin/python -r requirements-bigdata.txt
SPARK_LOCAL_IP=127.0.0.1 \
  .venv312/bin/python -m pytest tests/test_spark.py -v -m 'spark and not hdfs'
SPARK_LOCAL_IP=127.0.0.1 .venv312/bin/python -m examples.spark_etl
```

The deterministic sample (`examples/data/spark_etl_sample.csv`) produces:

```text
Input rows: 10
After exact dedup: 9
After null drop: 8
Aggregate rows: 6
Spark/Pandas equivalent: True
Spark SQL equivalent: True
Parquet rows read back: 6
```

The pipeline uses deterministic exact-row deduplication, Spark SQL, Parquet
read-back, bounded Pandas validation (skipped above `comparison_max_rows`) and
an append-only PostgreSQL sink. Full guide:
[`docs/BIGDATA.md`](docs/BIGDATA.md).

### HDFS

An optional local NameNode + DataNode cluster is provided, but never started by
default:

```bash
docker compose -f docker-compose.hdfs.yml up -d
./scripts/verify_hdfs_in_container.sh
```

The verification script runs the live HDFS tests and the end-to-end example
**inside the Compose network**:

```text
CSV → HDFS upload → Spark DataFrame → Spark SQL
    → 6 country/channel groups → Parquet in HDFS → read back
```

Verified results: input 10 rows, 9 after exact dedup, 8 after null filtering,
6 aggregate rows; Parquet output exists and reads back with 6 rows.

HDFS access uses Spark's Hadoop `FileSystem`/Spark readers, not a mock or
local-Pandas shortcut. Docker Desktop networking can make the DataNode's
internal address unreachable from WSL even when the NameNode is reachable; the
container-network verification path is the supported local path. See
[`docs/BIGDATA.md`](docs/BIGDATA.md) and [`docs/SETUP.md`](docs/SETUP.md).

## Database and SQL

- Primary database: PostgreSQL 16, SQLAlchemy 2.0 + psycopg2.
- Legacy history tables: `quality_runs`, `profiling_runs`, `anomaly_runs`,
  `experiment_runs` (PostgreSQL schema preserved).
- Analytics schema: `analytics_users`, `analytics_funnel_events`,
  `analytics_transactions`, `analytics_experiment_assignments`, with primary and
  foreign keys.
- MySQL: optional `PyMySQL` compatibility for generic DataFrame I/O; the
  legacy JSONB history schema remains PostgreSQL-specific.

## Benchmarks (measured, not asserted)

Measured on the verified WSL machine with Python 3.12.16, Pandas 2.2.2,
NumPy 1.26.4, seed 42:

| Rows | File size | Baseline load | Optimized load | DataFrame memory before → after | Saved | Chunked aggregation |
|---:|---:|---:|---:|---:|---:|---:|
| 100,000 | 8.03 MB | 0.139 s | 0.228 s | 35.95 MB → 7.53 MB | 46.9% | 0.082 s |
| 1,000,000 | 82.15 MB | 1.242 s | 2.268 s | 360.40 MB → 75.96 MB | 46.8% | 0.684 s |

The optimized load is slower here because it also performs dtype/category
conversion; the measured benefit is **memory**, not universal speed. Full
caveats and method: [`docs/BENCHMARK_RESULTS.md`](docs/BENCHMARK_RESULTS.md).

## Testing and CI

```bash
.venv312/bin/python -m pytest tests/ -v
```

The suite covers ingestion formats, cleaning/audit, transforms/features,
optimization, statistics edge cases, EDA/insights, charts/reports, XSS
escaping, PostgreSQL integration, SQL analytics, API/file uploads, CLI,
dashboard rendering, Spark transformations and HDFS client plumbing.
Local verification with PostgreSQL, MySQL, profilers and Spark enabled reported
**182 passed, 2 skipped** in the core run (the skips are the two live HDFS
tests without `HDFS_URI`); the separate live-HDFS run adds two passes, for
**184 passing tests with all optional services enabled**. Statement coverage
measured at **80%** on the earlier suite run.

Docker API and dashboard images were built and health-checked; the optional
MySQL 8 and HDFS cluster integrations were exercised locally.

- Core CI: Python 3.12, PostgreSQL 16, `REQUIRE_POSTGRES=1`,
  `REQUIRE_DATABASE=1`, coverage report.
- Optional CI jobs: profiling adapters, PySpark + Java 17, MySQL.
- HDFS real integration is not mocked; it is skipped/failed honestly when no
  live cluster is available.

See [`docs/JD_COVERAGE_MATRIX.md`](docs/JD_COVERAGE_MATRIX.md) for the exact
implementation/verification status of every JD skill.

## Project Structure

```text
data-audit-pipeline/
├── src/
│   ├── ingestion/              # format detection + readers
│   ├── distributed/            # optional Spark, HDFS, distributed ETL
│   ├── cleaning.py             # missing/duplicates/conversion/validation/audit
│   ├── transforms.py           # reusable DataFrame operations
│   ├── features.py             # declarative feature engineering
│   ├── optimization.py         # memory + chunked processing
│   ├── schema.py               # explainable semantic inference
│   ├── statistics.py           # hypothesis tests/effect sizes/regression
│   ├── eda.py, insights.py     # Auto-EDA + deterministic insights
│   ├── visualization.py        # Matplotlib/Seaborn/Plotly
│   ├── report.py               # legacy + HTML/JSON/Markdown reports
│   ├── db.py, sql_analytics.py # database + real SQL analytics
│   ├── datasets.py, services.py# workspace/run metadata + shared workflow
│   ├── quality.py, profiling.py, anomaly.py
│   ├── funnel.py, business.py, experiment.py
│   ├── pipeline.py, cli.py, config.py
├── api/                        # FastAPI factory and request models
├── dashboard/                  # Streamlit app
├── scripts/                    # synthetic data + benchmark generators
├── examples/                   # runnable examples + deterministic Spark sample
├── tests/                      # pytest suite
├── docs/                       # architecture, setup, JD matrix, learning guide
├── Dockerfile / docker-compose.yml
├── docker-compose.hdfs.yml     # optional HDFS cluster
└── requirements*.txt
```

## Backward Compatibility

- Existing CLI commands and their default datasets are preserved.
- Existing API endpoints remain at the same paths; responses only add
  persistence/status fields.
- Existing PostgreSQL history tables are unchanged.
- Existing valid-data results (quality score, funnel counts, experiment
  statistics, business analysis) are preserved; regression tests cover the
  known edge cases that previously failed.
- `src.config` no longer creates `outputs/` at import time.

## Documentation

- [`docs/HANDS_ON_STEP_BY_STEP_VI.md`](docs/HANDS_ON_STEP_BY_STEP_VI.md) — giáo trình thực hành tiếng Việt từ cài môi trường đến capstone
- [`docs/SETUP.md`](docs/SETUP.md)
- [`docs/BIGDATA.md`](docs/BIGDATA.md) — Spark, HDFS, local vs distributed
- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)
- [`docs/DATASET_GUIDE.md`](docs/DATASET_GUIDE.md)
- [`docs/API.md`](docs/API.md)
- [`docs/LEARNING_GUIDE.md`](docs/LEARNING_GUIDE.md)
- [`docs/JD_COVERAGE_MATRIX.md`](docs/JD_COVERAGE_MATRIX.md)
- [`docs/BENCHMARK_RESULTS.md`](docs/BENCHMARK_RESULTS.md)

## Synthetic Data and Limitations

- The product datasets (`users.csv`, `funnel_events.csv`,
  `transactions.csv`, `experiment_assignments.csv`) and benchmark data are
  **synthetic**, generated with a fixed seed. They do not represent real users,
  transactions or business results.
- Statistical results are observational; the code does not claim causality.
- Spark runs were verified with `local[2]` / `local[*]`; this is not a
  distributed-cluster performance claim.
- HDFS has a real client and optional local cluster stack, but Docker Desktop
  networking may require container-network verification; see limitations in
  the coverage matrix.
- The legacy history schema is PostgreSQL-specific; MySQL support covers the
  generic SQLAlchemy DataFrame layer.
- No cloud deployment or external production database is required.
