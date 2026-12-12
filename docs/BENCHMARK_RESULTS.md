# Benchmark Results

## Method

- Command: `python -m src.cli benchmark --rows 100000 1000000`
- Dataset: synthetic, seed 42, 11 columns (`user_id`, date, 4 categorical,
  amount, quantity, boolean, score, notes).
- Baseline: full `pandas.read_csv` with default dtypes.
- Optimized: explicit dtypes + `src.optimization.optimize_dataframe` (integer
  downcast, float32 when tolerance permits, category encoding).
- Memory: `DataFrame.memory_usage(deep=True)`.
- Chunked aggregation: streaming CSV, per-group accumulators only, no chunk
  concatenation.
- Timing: single-machine wall-clock observations; not universal claims.
- Process peak RSS is cumulative across phases and must not be read as
  per-phase memory.

## Environment

| Item | Value |
|---|---|
| Python | 3.12.16 |
| Pandas | 2.2.2 |
| NumPy | 1.26.4 |
| Platform | Linux 5.15 WSL2 x86_64 |
| Seed | 42 |

## Results

| Rows | File MB | Baseline load (s) | Optimized load (s) | Baseline DataFrame MB | Optimized DataFrame MB | Saved | Chunked agg (s) | Peak RSS MB |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 100,000 | 8.03 | 0.139 | 0.228 | 35.95 | 7.53 | 46.9% | 0.082 | 196.5 |
| 1,000,000 | 82.15 | 1.242 | 2.268 | 360.40 | 75.96 | 46.8% | 0.684 | 552.1 |

Chunked aggregation:

- 100,000 rows → 30 groups, 1 chunk of 100,000, 81.7 ms.
- 1,000,000 rows → 30 groups, 10 chunks of 100,000, 683.7 ms.

Parquet/compression metrics are included in
`benchmarks/outputs/benchmark_results.json` on each run.

## Interpretation

- The optimization reduces **DataFrame memory** by about 47% in this
  benchmark, mainly through categorical encoding of low-cardinality strings.
- The optimized loading path is slower because conversion work is included. Do
  not claim it is faster without a separate measurement.
- Chunked aggregation is fast because only group accumulators are retained;
  the input is never concatenated into one DataFrame.
- Results vary by machine, Pandas build, file cache and cardinality.

## Reproduce

```bash
.venv312/bin/python -m src.cli benchmark --rows 100000 1000000 --chunk-size 100000
cat benchmarks/outputs/benchmark_results.md
```
