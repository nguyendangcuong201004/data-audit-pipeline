# Learning Guide

A practical guide to the techniques implemented in this repository. Each
section covers **What / Why / When / How (source) / Example / Pitfalls /
Performance / Interview questions**. Examples assume `.venv312`.

> Cần lộ trình thực hành tuần tự theo từng LAB, có lệnh chạy và output mong
> đợi? Xem [`HANDS_ON_STEP_BY_STEP_VI.md`](HANDS_ON_STEP_BY_STEP_VI.md).

---

## 1. Pandas vs NumPy

**What.** NumPy provides typed, fixed-size `ndarray` objects and vectorised
array operations. Pandas adds labelled axes (`Index`), heterogeneous column
types, alignment, missing-value semantics and I/O on top of NumPy.

**Why.** NumPy is faster and more memory-compact for homogeneous numeric
arrays; Pandas is more expressive for tabular data with column names, joins,
grouping and time series.

**When.** Use NumPy for linear algebra, random generation and tight numeric
loops. Use Pandas for labelled tabular processing and ETL.

**How.** `src/statistics.py` converts Series to NumPy for SciPy; `src/schema.py`
and `src/cleaning.py` use Pandas dtypes and alignment.

**Example.**
```python
import numpy as np, pandas as pd
values = np.arange(10, dtype="float64")
frame = pd.DataFrame({"value": values, "group": ["a", "b"] * 5})
frame.groupby("group")["value"].mean()
```

**Pitfalls.** Pandas alignment can silently produce `NaN` when indexes differ;
NumPy has no missing-value concept; `object` dtype is slow; `NaN` is a float.

**Performance.** Prefer vectorised operations over `iterrows`; use `.to_numpy()`
for SciPy; avoid repeated `apply(axis=1)`.

**Interview questions.**
1. Why does `Series([1, None])` become float rather than int?
2. When would you choose NumPy over Pandas?
3. What does index alignment do in arithmetic between two Series?

---

## 2. DataFrame manipulation

**What.** Selecting, filtering, sorting, assigning, renaming and reshaping
tabular data.

**Why.** Most analytics work is shaping data before analysis; mistakes here
create silent bias.

**When.** Before statistics/EDA, and whenever joining sources or building
features.

**How.** `src/transforms.py` provides `select_columns`, `filter_rows`,
`sort_rows`, `groupby_aggregate`, `merge_frames`, `pivot_frame`,
`pivot_table_frame` and `melt_frame`.

**Example.**
```python
from src.transforms import filter_rows, sort_rows
result = filter_rows(df, [{"column": "amount", "op": "gte", "value": 100}])
result = sort_rows(result, "amount", ascending=False)
```

**Pitfalls.** Chained indexing (`df[df.a > 1]["b"] = ...`) can warn or fail;
mutating a view; forgetting `copy()`; comparing strings with numbers.

**Performance.** Select only needed columns; use categoricals for repeated
group keys; avoid `apply` when a vectorised expression exists.

**Interview questions.**
1. Difference between `.loc`, `.iloc`, and chained indexing?
2. How do you filter with multiple conditions?
3. Why can assignment to a slice fail?

---

## 3. Data ingestion

**What.** Reading files into a consistent table with metadata, type inference
and explicit errors.

**Why.** Most pipeline failures start with a misread delimiter, encoding or
malformed row; silent coercion destroys trust.

**When.** At every dataset boundary.

**How.** `src/ingestion/core.py` detects format, validates options, reads with
Pandas/OpenPyXL/PyArrow and returns `IngestionResult` with schema and warnings.
CSV field counts are validated with the stdlib CSV parser.

**Example.**
```bash
.venv312/bin/python -m src.cli ingest --input data/synthetic/users.csv --format csv
```

**Pitfalls.** Assuming UTF-8; Excel sheet names vs indexes; Pandas silently
treating an extra CSV field as an index; JSON root orientation; leading zeros
lost when reading IDs as integers.

**Performance.** Project columns early; use Parquet for repeated reads; avoid
`sep=None` sniffing on huge files; chunk large CSVs.

**Interview questions.**
1. How would you detect a malformed CSV row without loading the whole file?
2. Why can `pd.read_csv` silently lose a column?
3. How do you preserve leading zeros in an ID column?

---

## 4. Data cleaning

**What.** Deterministic rules for missing values, duplicates, invalid values,
type conversion and string consistency.

**Why.** Analysts and models are only as good as the data; every change must be
auditable.

**When.** After ingestion, before analysis, and whenever a quality rule fails.

**How.** `src/cleaning.py` validates a JSON-friendly `CleaningConfig`, applies
operations to a copy, and returns `CleaningResult` with a full report and
`_source_row_id` lineage.

**Example.**
```python
from src.cleaning import clean_dataframe
result = clean_dataframe(df, {
    "missing": {"amount": "median"},
    "duplicates": {"subset": ["user_id"], "keep": "first"},
    "conversions": {"signup_date": {"target": "datetime", "errors": "coerce"}}
})
result.report.to_dict()
```

**Pitfalls.** Cleaning the original DataFrame in place; dropping rows without
recording them; `coerce` hiding bad data; imputing with a statistic computed
after leakage; deduplicating on the wrong key.

**Performance.** Vectorised operations; avoid row-wise Python; for huge data,
clean in chunks or Spark; persist cleaned Parquet.

**Interview questions.**
1. How do you decide between dropping and imputing missing values?
2. What is data leakage in imputation?
3. How would you audit every removed row?

---

## 5. Missing value strategies

**What.** Rules for absent values: drop rows/columns, mean, median, mode,
constant, or leave as-is.

**Why.** Missingness can be random or informative; the wrong strategy biases
results.

**When.** After understanding *why* values are missing; never blindly.

**How.** `CleaningConfig.missing` in `src/cleaning.py`; EDA reports missingness
before/after. Mean/median require numeric values; mode requires a non-null
value; constants must be explicit.

**Example.** Per-column strategies:
```json
{"missing": {"amount": "median", "country": {"strategy": "constant", "value": "unknown"}}}
```

**Pitfalls.** Mean imputation on skewed data; leaking test-set statistics into
training; imputing a target-derived field; silently treating `""` as null.

**Performance.** Imputation is cheap relative to I/O; compute statistics on the
training split only. For large data, group-wise imputation may be needed.

**Interview questions.**
1. When is median better than mean?
2. What does MNAR mean and why does it matter?
3. How do you preserve information about missingness?

---

## 6. Data type inference

**What.** Deciding whether a column is numeric, boolean, datetime, categorical
or text, with evidence.

**Why.** Wrong types lead to wrong charts, statistics and cleaning.

**When.** At ingestion and profiling.

**How.** `src/schema.py` checks explicit Pandas dtypes, boolean tokens,
datetime-like ratios, numeric conversion ratios (95% threshold), cardinality
and text length. Evidence is stored per column.

**Example.** A column with 50% numeric strings is **categorical/text** with a
warning, not silently coerced to numeric.

**Pitfalls.** Treating booleans as numbers; parsing IDs as dates; years as
datetimes; low numeric ratios; timezone-aware strings.

**Performance.** Inference samples at most 10,000 non-null values per column.

**Interview questions.**
1. How would you detect a date column without a schema?
2. Why is a boolean column not numeric?
3. What threshold would you use for numeric coercion and why?

---

## 7. GroupBy, Merge, Pivot

**What.** Split-apply-combine, relational joins and reshaping wide/long data.

**Why.** Most business metrics are group aggregates or joins between event and
dimension tables.

**When.** Segment metrics, cohort tables, channel comparisons, feature
engineering.

**How.** `src/transforms.py`; `funnel.py`/`business.py` keep their domain-specific
grouping. SQL equivalents live in `src/sql_analytics.py`.

**Example.**
```python
groupby_aggregate(df, "country", {"amount": ["sum", "mean"]})
merge_frames(users, txns, on="user_id", how="left", validate="one_to_many")
pivot_frame(df, index="month", columns="channel", values="revenue", aggfunc="sum")
```

**Pitfalls.** Fan-out from duplicate join keys; silent row multiplication;
`dropna` differences; pivot duplicate keys; losing categories with `observed`.

**Performance.** Join on indexed/compact keys; aggregate before joining when
possible; use categorical group keys; Spark for large joins.

**Interview questions.**
1. How do you detect a one-to-many join before it explodes?
2. Difference between pivot and pivot_table?
3. What does `dropna=False` change in groupby?

---

## 8. Memory optimization

**What.** Reducing DataFrame memory with better dtypes, categoricals, column
projection, chunking and Parquet.

**Why.** Large datasets can exhaust RAM; unnecessary object columns dominate
memory.

**When.** After profiling with `memory_usage(deep=True)`, especially before
loading multi-million-row files.

**How.** `src/optimization.py` measures deep memory, downcasts integers,
converts float64 to float32 only within tolerance, encodes low-cardinality
strings, and provides chunked CSV aggregation.

**Example.**
```bash
.venv312/bin/python -m src.cli benchmark --rows 100000 1000000
```

**Pitfalls.** Unsigned downcasts with negatives; float32 precision loss;
categoricals with high cardinality; `concat` of all chunks (not streaming);
confusing process RSS with DataFrame memory.

**Performance.** Measured locally: ~47% DataFrame-memory reduction on the
synthetic benchmark. Optimized loading is slower because conversion is
included; do not claim a speed win without measurement.

**Interview questions.**
1. Why can object dtype use more memory than category?
2. When is float32 unsafe?
3. How would you aggregate a 50 GB CSV on a 8 GB laptop?

---

## 9. Descriptive statistics

**What.** Summary measures: count, mean, median, mode, min/max, range,
variance, standard deviation, quartiles/percentiles, skewness, kurtosis.

**Why.** They establish scale, spread, shape and data-quality clues before
inference.

**When.** First look at any numeric column; before hypothesis tests.

**How.** `statistics.descriptive_stats` and `distribution_summary`. Missing and
infinite values are removed explicitly.

**Example.**
```python
from src.statistics import descriptive_stats
descriptive_stats(df["amount"])
```

**Pitfalls.** Reporting mean for skewed data; using population vs sample
variance; percentiles on tiny samples; treating outliers as errors without
inspection.

**Performance.** Quantiles are O(n log n) or O(n); sample for exploratory work;
compute once and cache.

**Interview questions.**
1. Mean vs median under skew?
2. Why is sample variance divided by n−1?
3. What does kurtosis tell you?

---

## 10. Probability distributions

**What.** Models for how values are generated: normal, log-normal, binomial,
Poisson, etc.

**Why.** Choosing a test/chart requires assumptions about distributions;
business amounts are often skewed.

**When.** Before t-tests/ANOVA, when interpreting outliers or time trends.

**How.** `distribution_summary`, histograms, normality tests (Shapiro-Wilk for
n≤5000, D'Agostino otherwise) and visual Q-Q-like inspection via charts.

**Example.**
```python
from src.statistics import distribution_summary
distribution_summary(df["amount"])
```

**Pitfalls.** Assuming normality for heavy tails; using a normality test on a
huge sample and treating a trivial deviation as important; ignoring mixture
distributions (segments).

**Performance.** Histograms are cheap; normality tests are O(n); sample large
data for plots.

**Interview questions.**
1. Why are transaction amounts often modeled as log-normal?
2. What does a p-value from a normality test mean?
3. When would you use a non-parametric alternative?

---

## 11. Correlation

**What.** Pearson (linear) and Spearman (monotonic) association between two
numeric variables.

**Why.** Quantifies relationships and guides feature selection/EDA.

**When.** Pairwise exploration, feature screening, trend checks. Never as proof
of causation.

**How.** `statistics.correlation`, `pairwise_correlations`,
`correlation_matrix`; constant or insufficient pairs return `defined: false`.

**Example.**
```python
correlation(df["amount"], df["revenue"], method="spearman")
```

**Pitfalls.** Outliers, non-linearity, restricted range, aggregation bias,
multiple testing, causation claims, pairwise deletion vs listwise deletion.

**Performance.** Correlation matrices are O(p²n); cap pairs/columns, sample
large data, and use NumPy/SciPy.

**Interview questions.**
1. Pearson vs Spearman?
2. Can correlation be zero with a strong non-linear relationship?
3. Why does aggregation change correlation?

---

## 12. Hypothesis testing

**What.** A formal procedure comparing observed data with a null hypothesis,
producing a test statistic, p-value, effect size and uncertainty.

**Why.** Separates signal from sampling noise; prevents decisions based on
random fluctuation.

**When.** A/B tests, group comparisons, quality investigations.

**How.** `src/statistics.py` uses SciPy/Statsmodels and returns interpretations
plus limitations. Every function validates sample size and degenerate cases.

**Example.**
```python
two_sample_ttest(control, treatment)       # Welch by default
two_proportion_ztest(100, 1000, 150, 1000)
adjust_pvalues([0.01, 0.04, 0.03])
```

**Pitfalls.** p-hacking/multiple comparisons; underpowered tests; ignoring
effect size; treating non-significance as "no effect"; assumption violations.

**Performance.** Tests are cheap; bootstrap/permutation alternatives are more
expensive but robust.

**Interview questions.**
1. What does a p-value actually mean?
2. Why report confidence intervals and effect sizes?
3. What is multiple-testing correction?

---

## 13. T-test, ANOVA, Chi-square

**What.** Parametric/non-parametric comparisons of means, multiple group means,
and categorical association.

**Why.** Different designs require different tests.

**When.** Two groups → t-test; 3+ groups → ANOVA; categorical × categorical →
chi-square; non-normal/small groups → Kruskal-Wallis/other alternatives.

**How.** `two_sample_ttest`, `paired_ttest`, `one_sample_ttest`,
`one_way_anova`, `kruskal_wallis_test`, `chi_square_test`,
`chi_square_association`, with Cohen's d/Hedges' g/eta²/Cramér's V.

**Example.**
```python
anova_by_group(df, "amount", "country")
chi_square_association(df, "channel", "converted")
```

**Pitfalls.** Using a t-test for 3+ groups; ignoring paired structure; expected
cell counts <5; unequal variances (use Welch); confounding.

**Performance.** Cheap for moderate data; for huge data, statistical
significance may be trivial in magnitude, so effect size matters.

**Interview questions.**
1. When is Welch's t-test preferred?
2. What are ANOVA assumptions?
3. What does Cramér's V add to a chi-square result?

---

## 14. Outlier detection

**What.** Identifying values far from the bulk of the distribution.

**Why.** Outliers can be errors, rare events or the most important signal.

**When.** Data-quality checks, anomaly monitoring, before modeling.

**How.** `src/anomaly.py` implements IQR fences and z-scores with configurable
thresholds; EDA reports counts and sample records.

**Example.**
```python
detect_anomalies(df, "salary", methods=["iqr", "zscore"], iqr_k=1.5, zscore_threshold=2.5)
```

**Pitfalls.** Deleting outliers automatically; z-score under skew; threshold
tuning on the test set; treating multivariate outliers as univariate.

**Performance.** Quantile-based methods are cheap; multicolumn analysis is
linear in columns; robust methods matter for heavy tails.

**Interview questions.**
1. IQR vs z-score?
2. Why can z-score fail on skewed data?
3. What would you do with a legitimate outlier?

---

## 15. Univariate, Bivariate, Multivariate EDA

**What.** Systematic exploration of one variable, pairs, and multiple
relationships.

**Why.** Finds distribution issues, relationships, group differences and
segments before formal modeling.

**When.** Start of analysis; after cleaning; before reports.

**How.** `src/eda.py` produces schema, missingness, univariate summaries,
numeric–numeric correlations, numeric–categorical comparisons,
categorical–categorical tests, datetime trends, outliers and chart specs.

**Example.**
```python
from src.eda import analyze_dataset
result = analyze_dataset(df, {"sample_size": 10000}, target="converted")
```

**Pitfalls.** Spurious correlations, multiple comparisons, Simpson's paradox,
ignoring sampling, over-interpreting small groups.

**Performance.** Sampling is recorded; pair/group limits are explicit; use
aggregates rather than scatter plots for huge data.

**Interview questions.**
1. What is the difference between bivariate and multivariate analysis?
2. How would you detect Simpson's paradox?
3. Why sample for EDA?

---

## 16. Feature engineering

**What.** Creating informative variables from raw data: calendar parts,
numeric transforms, encodings, group aggregates.

**Why.** Models/algorithms and analyses often need a different representation.

**When.** After cleaning, guided by domain knowledge and EDA.

**How.** `src/features.py` supports datetime parts, log1p/sqrt/z-score/min-max/
bin/rank, one-hot/frequency encoding, group aggregates and safe drop of
originals.

**Example.**
```python
apply_feature_config(df, {
  "datetime": {"signup_date": ["year", "month", "is_weekend"]},
  "numeric": {"amount": "log1p"},
  "one_hot": ["country"]
})
```

**Pitfalls.** Leakage from future/target information; high-cardinality one-hot;
fit/transform mismatch; dropping the original before group features.

**Performance.** One-hot expands width; group aggregates can be computed with
`transform` without row loss; use Spark for large joins.

**Interview questions.**
1. Why is target encoding risky?
2. How do you create a feature without leakage?
3. What is the cost of one-hot encoding?

---

## 17. Visualization

**What.** Choosing charts that match data types and the question.

**Why.** Reveals patterns and communicates evidence; charts can also mislead.

**When.** During EDA and for final reporting.

**How.** `src/visualization.py` uses Seaborn/Matplotlib for static artifacts
and Plotly for interactive charts. Auto-EDA supplies chart specifications.

**Example.**
```bash
.venv312/bin/python -m src.cli visualize --input data/synthetic/transactions.csv --output-dir outputs/charts --interactive
```

**Pitfalls.** Truncated axes; overplotting; pie charts for many categories;
correlation heatmaps on non-numeric data; unescaped HTML.

**Performance.** Sample scatter points; aggregate time series; use static charts
for large reports and interactive charts selectively.

**Interview questions.**
1. Which chart for distribution vs relationship vs composition?
2. Why is a boxplot useful for skew/outliers?
3. How do you prevent misleading axes?

---

## 18. Auto-EDA architecture

**What.** A reusable engine that inspects any dataset and emits profiles,
statistics, chart specs, insights and reports.

**Why.** Reduces repetitive exploration and makes analysis reproducible.

**When.** First pass on a new dataset; monitoring data quality.

**How.** `schema.py` → `profiling.py`/`quality.py` → `statistics.py` →
`eda.py` → `insights.py` → `visualization.py` → `report.py`, orchestrated by
`report.build_full_eda_report`.

**Example.**
```python
build_full_eda_report(df, "outputs/report", dataset_name="demo")
```

**Pitfalls.** Treating generic insights as domain truth; hiding sampling;
opaque third-party profilers; crashing the whole report on one bad chart.

**Performance.** Sample expensive analysis, cap pairs/charts, isolate chart
failures, and reuse computed profiles.

**Interview questions.**
1. How would you design an Auto-EDA pipeline?
2. How do you keep insights evidence-based?
3. What should be optional in an EDA platform?

---

## 19. SQL analytics

**What.** Expressing relational questions with SELECT, JOIN, GROUP BY, HAVING,
subqueries, CTEs and window functions.

**Why.** The database is often the source of truth; SQL scales better than
pulling everything into Pandas.

**When.** Relational joins, large aggregations, reporting, data validation.

**How.** `src/sql_analytics.py` creates synthetic relational tables and a
trusted registry of parameterised queries. Examples include channel revenue
joins, retention CTEs, ranking/windows and HAVING filters.

**Example.**
```bash
.venv312/bin/python -m src.cli database all-queries --test-database
```

**Pitfalls.** Fan-out joins; NULL semantics; SQL injection; window frame
mistakes; grouping before/after filtering.

**Performance.** Index join/filter keys; filter early; avoid `SELECT *` on wide
tables; inspect query plans for large data.

**Interview questions.**
1. INNER vs LEFT JOIN with unmatched rows?
2. How does a CTE differ from a subquery?
3. Write a query ranking users by revenue within country.

---

## 20. PostgreSQL integration

**What.** Persisting results and loading tables through SQLAlchemy with
transactions, schema inspection and profiling.

**Why.** Reproducible storage, SQL analytics and integration with applications.

**When.** Persisting pipeline runs, serving analytics, sharing datasets.

**How.** `src/db.py`: validated identifiers, SQLAlchemy reflection, bound
parameters, batch inserts, rollback-safe transactions, table profiling. Legacy
history tables are preserved.

**Example.**
```python
engine = db.get_engine()
db.write_dataframe(engine, df, "analytics_table", if_exists="replace")
db.read_dataframe(engine, "analytics_table", filters=[{"column": "id", "op": "gte", "value": 10}])
```

**Pitfalls.** Concatenating table names; committing too early; leaking
connections; mixing dev/test databases; assuming JSONB works on MySQL.

**Performance.** Batch inserts, indexes, `COPY` for bulk loads, analyze query
plans, avoid N+1 queries.

**Interview questions.**
1. How do you prevent SQL injection with dynamic identifiers?
2. What does `pool_pre_ping` solve?
3. When would you use a transaction rollback?

---

## 21. Spark DataFrames

**What.** Distributed, lazily evaluated tables with a schema and transformations
compiled into a plan.

**Why.** Scale beyond one machine and process Parquet/CSV at large volume.

**When.** Data no longer fits comfortably in memory or needs distributed joins.

**How.** `src/distributed/spark.py` provides session config, readers, typed
filters, casts, missing/duplicate handling, joins, aggregations, windows and
writers.

**Example.**
```python
spark = create_spark_session(SparkConfig(master="local[2]"))
df = read_spark(spark, "data.csv", format="csv")
aggregate(df, "country", {"amount": ["sum", "mean"]}).show()
```

**Pitfalls.** Actions vs transformations; `collect()` on huge data; null
grouping; non-deterministic dedup; Python UDFs; driver/executor memory.

**Performance.** Partition sensibly, avoid shuffles, use Parquet, broadcast
small joins, and keep UDFs minimal.

**Interview questions.**
1. Transformation vs action?
2. Why is a shuffle expensive?
3. How does Spark handle nulls in groupBy?

---

## 22. Spark SQL

**What.** SQL directly on Spark DataFrames/views with the Catalyst optimiser.

**Why.** Concise relational logic, reuse of SQL skills, integration with
existing SQL workflows.

**When.** Complex joins/aggregations, reporting, migration from warehouse SQL.

**How.** `spark_sql()` registers validated temporary views and executes
trusted SQL; `src/distributed/pipeline.py` uses it for aggregate reporting.

**Example.**
```python
spark_sql(spark, "SELECT country, COUNT(*) AS n FROM data GROUP BY country", {"data": df})
```

**Pitfalls.** SQL injection if interpolating user input; temporary view name
collisions; collecting huge results; dialect differences.

**Performance.** Same as Spark DataFrame plans plus Catalyst; inspect `explain()`
and avoid unnecessary shuffles.

**Interview questions.**
1. How does Spark SQL relate to DataFrames?
2. What is a temporary view?
3. How would you safely parameterize Spark SQL?

---

## 23. HDFS

**What.** Hadoop Distributed File System: a distributed, replicated block store
accessed via `hdfs://` URIs.

**Why.** Durable storage for large datasets and Spark clusters.

**When.** Data lakes, shared storage across Spark nodes, large Parquet outputs.

**How.** `src/distributed/hdfs.py` uses Spark's JVM Hadoop `FileSystem` for
listing, upload/download, and Spark reads/writes. `docker-compose.hdfs.yml`
provides an optional local NameNode/DataNode.

**Example.**
```bash
docker compose -f docker-compose.hdfs.yml up -d
HDFS_URI=hdfs://namenode:9000 .venv312/bin/python -m examples.hdfs_etl
```

**Pitfalls.** DataNode hostname/IP reachability; permissions/user mapping;
small files; replication; confusing local filesystem tests with HDFS tests.

**Performance.** Larger files, Parquet, partitioning, data locality, avoid
many tiny files, tune replication.

**Interview questions.**
1. How does HDFS achieve fault tolerance?
2. Why can a client reach the NameNode but not a DataNode?
3. What is the small-file problem?

---

## 24. Distributed processing

**What.** Splitting computation across partitions/executors and combining
results, with attention to data movement and failures.

**Why.** Scale and resilience beyond a single machine.

**When.** Data volume/compute exceeds one host, or shared cluster processing is
required.

**How.** `src/distributed/pipeline.py` reads, deterministically deduplicates,
drops nulls, aggregates, runs Spark SQL, writes partitioned Parquet, compares
Pandas aggregates, and optionally loads a small aggregate into PostgreSQL.

**Example.**
```bash
.venv312/bin/python -m examples.spark_etl
.venv312/bin/python -m examples.spark_etl   # local[*], not a cluster claim
```

**Pitfalls.** Collecting large results; non-deterministic dedup; driver memory;
skewed partitions; comparing JVM memory with Pandas memory; assuming local[
*] is a cluster.

**Performance.** Minimise shuffles, partition by join/group keys, broadcast small
dimensions, write Parquet, and measure per-stage timings.

**Interview questions.**
1. How would you detect data skew?
2. What is the difference between a driver and an executor?
3. How do you validate a distributed result against a Pandas result?
