# Architecture

## 1. Design goals

1. **One platform, not disconnected demos.** The CLI, API and dashboard call
   the same processing modules. Business rules live in `src/`, not in UI code.
2. **Explainable results.** Schema inference records evidence; cleaning records
   every removed/imputed value; statistics report assumptions and limitations;
   EDA insights carry the metric and threshold that triggered them.
3. **Backward compatibility.** Original CLI commands, API endpoints, analytics
   and PostgreSQL history tables remain valid.
4. **Optional heavy dependencies.** Core processing works without PySpark,
   HDFS, ydata-profiling, Sweetviz or MySQL.
5. **Safe by default.** No `eval`, no arbitrary SQL from requests, validated
   identifiers, bound parameters, server-generated upload paths, bounded
   uploads and HTML escaping.

## 2. Layers

```text
┌──────────────────────────────────────────────────────────────┐
│ Interfaces: src/cli.py · api/main.py · dashboard/app.py      │
├──────────────────────────────────────────────────────────────┤
│ Application services: src/services.py · src/pipeline.py      │
│ Workspace/run metadata: src/datasets.py                      │
├──────────────────────────────────────────────────────────────┤
│ Processing: ingestion · cleaning · transforms · features     │
│            statistics · eda · insights · visualization       │
│            quality · profiling · anomaly · reporting         │
├──────────────────────────────────────────────────────────────┤
│ Storage/backends: src/db.py · sql_analytics.py               │
│                   src/distributed/{spark,hdfs,pipeline}.py   │
├──────────────────────────────────────────────────────────────┤
│ Foundations: schema.py · serialization.py · config.py        │
└──────────────────────────────────────────────────────────────┘
```

## 3. Primary data flow

```mermaid
flowchart LR
    F[File/upload] --> I[Ingestion]
    I --> M[IngestionResult: DataFrame + metadata + schema]
    M --> C[CleaningResult: DataFrame + audit report]
    C --> FE[Feature engineering]
    C --> ST[Statistics]
    C --> EDA[Auto-EDA]
    EDA --> CH[Chart specs]
    CH --> V[Static + Plotly artifacts]
    EDA --> IN[Rule-based insights]
    ST --> REP[Reports]
    V --> REP
    IN --> REP
    REP --> H[(HTML / JSON / Markdown)]
    C --> DB[(PostgreSQL / MySQL)]
    DB --> SQL[Named SQL analytics]
    C --> SP[Optional Spark]
    SP --> HDFS[(HDFS / Parquet)]
    SP --> DB
```

`src/services.py` creates a **run** before executing a step, stores the result
and artifact paths, and marks the run failed with the exception text if the
step raises. `src/datasets.py` controls dataset/run UUIDs, atomic JSON metadata,
artifact paths and workspace confinement.

## 4. Module responsibilities

| Module | Responsibility |
|---|---|
| `config.py` | Environment paths/URLs, limits, Spark/HDFS settings; no import-time writes |
| `serialization.py` | Strict JSON conversion, NaN/Infinity → null, atomic JSON writes |
| `schema.py` | Explainable semantic type inference (numeric/boolean/datetime/categorical/text) |
| `ingestion/` | Format detection, readers, projection/dtype/encoding options, metadata |
| `cleaning.py` | Missing values, duplicates, conversions, validation, normalization, audit |
| `transforms.py` | Safe filter/select/sort/groupby/join/pivot/melt/derived operations |
| `features.py` | Datetime/numeric/categorical/group feature configuration |
| `optimization.py` | Deep memory reports, downcasting, categories, chunked aggregation, Parquet |
| `profiling.py` | Legacy-compatible column/dataset profile plus semantic metadata |
| `quality.py` | Completeness, validity, uniqueness, consistency, timeliness |
| `statistics.py` | Descriptive stats, distributions, correlations, hypothesis tests, effect sizes, OLS |
| `anomaly.py` | IQR, z-score, configurable thresholds, multicolumn summaries |
| `eda.py` | Dataset-agnostic univariate/bivariate/multivariate EDA and chart specs |
| `insights.py` | Deterministic threshold rules with evidence |
| `visualization.py` | Matplotlib/Seaborn static charts, Plotly HTML charts |
| `report.py` | Legacy report plus dataset HTML/JSON/Markdown reports |
| `profiler_adapters.py` | Optional ydata-profiling/Sweetviz adapters, isolated failures |
| `db.py` | PostgreSQL history + generic SQLAlchemy I/O, inspection, transactions |
| `sql_analytics.py` | Synthetic relational schema and named parameterised SQL queries |
| `datasets.py` | Dataset/run workspace, UUID/path safety, atomic metadata |
| `services.py` | Shared run-oriented workflow used by API/dashboard |
| `pipeline.py` | Legacy end-to-end pipeline with explicit persistence status |
| `distributed/spark.py` | Optional Spark session/transform/SQL/Parquet helpers |
| `distributed/hdfs.py` | Hadoop FileSystem client and HDFS configuration |
| `distributed/pipeline.py` | Spark ETL with deterministic dedup, bounded Pandas/SQL validation, Parquet read-back and append-only DB sink |

## 5. Contracts

- **IngestionResult** — DataFrame, metadata (format, size, duration, warnings),
  schema, read options.
- **CleaningResult** — cleaned DataFrame and `CleaningReport` (input/output
  counts, missing before/after, duplicates, conversions, validations, removals,
  config).
- **EDA result** — strict-JSON dict with overview, schema, quality, missingness,
  univariate, bivariate, multivariate, outliers, charts, insights, sampling and
  limitations.
- **RunRecord** — run/dataset IDs, kind, status, result, artifacts, error,
  duration.
- **Ingestion errors** — `EmptyFileError`, `MalformedFileError`,
  `UnsupportedFormatError`, all subclasses of `IngestionError`.

## 6. Storage and security

- Uploads are written to `workspace/datasets/<uuid>/source/input.<ext>`.
- Preprocessed/cleaned frames are stored as Parquet under the same dataset.
- Runs live in `workspace/runs/<uuid>/` with `metadata.json` and `artifacts/`.
- Identifiers are UUIDs; artifact paths are resolved and checked against the
  workspace root.
- Upload extensions are allow-listed and size-limited while reading.
- SQL table/column identifiers are validated and values use bind parameters.
- The API exposes only named analytics queries; it never accepts raw SQL.
- HTML reports escape all dataset-derived values; chart HTML is generated by
  our own Plotly code.

## 7. Optional backend boundaries

- PySpark/HDFS imports are lazy.
- ydata-profiling/Sweetviz are attempted in `profiler_adapters.py`; failures
  are returned as `errors`, not raised from the main workflow.
- MySQL is supported through SQLAlchemy for DataFrame operations; the legacy
  JSONB history tables are PostgreSQL-only.
- Big Data dependencies are in `requirements-bigdata.txt`, never in
  `requirements.txt`.

## 8. Failure handling

- Ingestion distinguishes empty files, structurally empty datasets and
  malformed records; CSV field counts are validated with the standard library
  to avoid Pandas silently discarding fields.
- Cleaning conversion policy is explicit: `raise`, `coerce` or `preserve`.
- Pipeline persistence is best-effort by default but reported in the result;
  `--strict-db`/`REQUIRE_DATABASE=1` makes failure fatal for CI.
- Run failures are stored in run metadata and returned as HTTP errors.
- Statistical degenerate cases return `defined: false` rather than invalid
  JSON.
