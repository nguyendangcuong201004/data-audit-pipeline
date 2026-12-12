# JD Coverage Matrix

Status legend:

- ✅ **Fully implemented and tested** — covered by the local pytest suite.
- 🔵 **Integration verified** — executed against a live PostgreSQL / HDFS / Spark
  / profiler service.
- 🟡 **Implemented, partially verified** — code + unit/CI path exist, but not
  every backend has been exercised locally.
- ⚠️ **Environment limitation** — implementation exists; a specific host/service
  path is blocked.
- ⛔ **Not implemented** — clearly not claimed.
- 📄 **Documented** — instructions/architecture/learning material.

This matrix describes the repository as verified during development. It does
not claim production deployment or 100% Zalo JD coverage.

## A. Core JD skills

| Skill | Implementation | Evidence / tests | Status |
|---|---|---|---|
| Python programming, typing, docstrings | `src/**`, `api/**` | full pytest suite | ✅ |
| Pandas / NumPy data processing | `cleaning.py`, `transforms.py`, `features.py`, `optimization.py` | `test_cleaning`, `test_transforms`, `test_features`, `test_optimization` | ✅ |
| Data ingestion CSV / Excel / JSON / JSONL / Parquet | `src/ingestion/` | `test_ingestion` (all formats) | ✅ |
| Encoding, delimiter, sheet, column, dtype options | `src/ingestion/readers.py`, `core.py` | encoding/projection/sheet/dtype tests | ✅ |
| Schema/data type inference | `src/schema.py` | `test_eda`, `test_profiling`, regression tests | ✅ |
| Malformed/empty file handling | `src/ingestion/` | malformed CSV/JSON/JSONL, empty file tests | ✅ |
| Data cleaning: missing values | `src/cleaning.py` | all strategies tested | ✅ |
| Duplicate detection/removal with audit | `src/cleaning.py` | duplicate tests + source IDs | ✅ |
| Invalid data validation | `src/cleaning.py` | range/category/regex/not-null/datetime/numeric tests | ✅ |
| Type conversion policies | `src/cleaning.py` | raise/coerce/preserve tests | ✅ |
| String normalization | `src/cleaning.py` | normalization test | ✅ |
| GroupBy / Merge / Pivot / Melt / Filter / Sort | `src/transforms.py` | `test_transforms` | ✅ |
| Derived columns without `eval` | `src/transforms.py` | derived-column tests, division-by-zero audit | ✅ |
| Feature engineering | `src/features.py` | datetime/numeric/one-hot/frequency/group features | ✅ |
| Memory profiling / downcasting / categories | `src/optimization.py` | `test_optimization`; measured benchmark | ✅ |
| Chunked CSV + incremental aggregation | `src/optimization.py` | chunked aggregate equals groupby | ✅ |
| Parquet compression + column projection | `src/optimization.py`, ingestion | roundtrip/projection tests | ✅ |
| Descriptive statistics | `src/statistics.py` | descriptive/percentile/shape tests | ✅ |
| Pearson/Spearman + correlation matrix | `src/statistics.py` | correlation tests | ✅ |
| T-test (one-sample, independent/Welch, paired) | `src/statistics.py` | stats tests | ✅ |
| One-way ANOVA + Kruskal-Wallis | `src/statistics.py` | ANOVA/Kruskal tests | ✅ |
| Chi-square + Cramér's V | `src/statistics.py` | chi-square tests | ✅ |
| Two-proportion z-test + effect size | `src/statistics.py` | experiment/stat tests | ✅ |
| Confidence intervals + effect sizes | `src/statistics.py` | CI/effect size tests | ✅ |
| Effect-size adjustment for multiple tests | `src/statistics.py` (Statsmodels) | Holm test | ✅ |
| OLS regression | `src/statistics.py` (Statsmodels) | regression test | ✅ |
| IQR / z-score anomalies | `src/anomaly.py` | anomaly tests + multicolumn | ✅ |
| Auto-EDA univariate/bivariate/multivariate | `src/eda.py` | `test_eda` | ✅ |
| Rule-based insight generation | `src/insights.py` | insight tests | ✅ |
| Data quality integration | `src/quality.py`, `src/eda.py` | quality + regression tests | ✅ |
| Matplotlib / Seaborn static charts | `src/visualization.py` | 7 chart kinds tested | ✅ |
| Plotly interactive charts | `src/visualization.py` | interactive HTML tests | ✅ |
| HTML / JSON / Markdown reports | `src/report.py` | report artifacts + XSS test | ✅ |
| ydata-profiling adapter | `src/profiler_adapters.py` | 4 adapter tests | 🔵 |
| Sweetviz adapter | `src/profiler_adapters.py` | 4 adapter tests | 🔵 |
| PostgreSQL + SQLAlchemy | `src/db.py` | live PostgreSQL integration tests | 🔵 |
| DataFrame ↔ DB ingestion/read/batch/transactions | `src/db.py` | roundtrip/batch/rollback tests | 🔵 |
| DB schema inspection/profiling | `src/db.py` | integration tests | 🔵 |
| SQL SELECT / WHERE / JOIN / GROUP BY / HAVING / aggregate | `src/sql_analytics.py` | live queries on PostgreSQL | 🔵 |
| SQL subquery / CTE / window functions | `src/sql_analytics.py` | live query tests | 🔵 |
| Optional MySQL compatibility | `src/db.py` + PyMySQL | live MySQL 8 roundtrip + full named-query SQL analytics passed; CI job | 🔵 |
| FastAPI legacy + dataset endpoints | `api/main.py` | `test_api` | ✅ |
| File upload safety/limits/path traversal | `api/main.py`, `src/datasets.py` | upload/traversal tests | ✅ |
| Streamlit workflow | `dashboard/app.py` | `test_dashboard` AppTest | ✅ |
| CLI legacy + extended commands | `src/cli.py` | `test_cli` | ✅ |
| Docker / Compose | `Dockerfile`, `docker-compose.yml` | API and dashboard images built; live `/health` and `/_stcore/health` checks passed | 🔵 |
| CI configuration | `.github/workflows/ci.yml`, `hdfs.yml` | workflows defined; needs a GitHub push to produce hosted run evidence | 🟡 |
| Test suite | `tests/` | 182 passed / 2 skipped in the service-enabled local run; 80% statement coverage; live HDFS adds 2 passes | ✅ |
| PySpark DataFrame transformations/filter/join/window | `src/distributed/spark.py` | Spark local[2] tests | 🔵 |
| Deterministic deduplication | `src/distributed/spark.py` | order_by required; deterministic test | 🔵 |
| Spark SQL + aggregate validation | `src/distributed/spark.py`, `pipeline.py` | SQL/DataFrame comparison test | 🔵 |
| PySpark/Parquet distributed ETL | `src/distributed/pipeline.py` | expected counts, Parquet read-back, equivalence = true | 🔵 |
| Bounded Pandas validation / no full driver load | `src/distributed/pipeline.py` | `comparison_max_rows` skip test | 🔵 |
| Append-only ETL database sink | `src/distributed/pipeline.py` | live PostgreSQL append test | 🔵 |
| HDFS client upload/download/list/mkdir/text read+write | `src/distributed/hdfs.py` | live HDFS tests (2 passed) | 🔵 |
| Spark SQL → Parquet in HDFS E2E | `examples/spark_hdfs_etl.py` | live 10→9→8→6 rows, expected aggregates, Parquet read-back; executed in container network | 🔵 |
| HDFS from WSL host | `docker-compose.hdfs.yml`, docs | Docker Desktop DataNode IP not routable from WSL | ⚠️ |
| Distributed cluster execution | `SparkConfig.master` | only local[*] executed | 🟡 |
| Documentation | `README`, `docs/*`, `examples/` | docs match source | 📄 |
| Learning guide (24 topics) | `docs/LEARNING_GUIDE.md` | — | 📄 |

## B. Definition of Done mapping

| Requirement | Status |
|---|---|
| Ingest CSV/Excel/JSON/JSONL/Parquet | ✅ tested |
| Reusable cleaning/transformation | ✅ tested |
| Memory optimization + 100K/1M benchmark | ✅ measured |
| Descriptive stats + hypothesis tests + EDA | ✅ tested |
| Matplotlib/Seaborn/Plotly | ✅ tested |
| ydata-profiling + Sweetviz | 🔵 live generation tested |
| HTML/JSON/Markdown | ✅ tested |
| SQLAlchemy DB ingestion + SQL JOIN/GROUP BY/CTE | 🔵 PostgreSQL verified |
| Optional MySQL | 🔵 live MySQL 8 roundtrip and SQL analytics verified |
| PySpark distributed ETL | 🔵 local[2] verified; deterministic dedup, bounded validation, append-only DB |
| Hadoop/HDFS integration | 🔵 live NameNode/DataNode; E2E CSV→HDFS→Spark SQL→Parquet-in-HDFS verified in container network; WSL host limitation ⚠️ |
| FastAPI/Streamlit expose new functionality | ✅ tested |
| Existing + new tests pass | ✅ 170+ tests, see final report |
| Documentation accurate | 📄 |

## C. Backward compatibility evidence

- Existing tests pass unchanged.
- Original CLI/default results preserved (quality score 76.0 with reference date
  2026-12-12; funnel counts unchanged).
- Original FastAPI paths remain; `/profile` keeps its original shape with an
  additive `persistence` key.
- Existing PostgreSQL history tables unchanged.
- Legacy report `outputs/analytical_report.md` still generated by
  `python -m src.pipeline`.
- New import behavior: `src.config` does not create directories.

## D. Not claimed

- 100% JD coverage.
- Cloud/production deployment.
- Real user/business data or real Zalo results.
- A distributed Spark cluster benchmark.
- HDFS integration from the WSL host (blocked by Docker networking in this
  environment); the client was verified inside the Docker network.
- A successful GitHub Actions run before pushing the workflow.
