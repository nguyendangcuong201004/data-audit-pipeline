# API

Base URL locally: `http://127.0.0.1:8000`. OpenAPI: `/docs`.

## 1. Legacy endpoints (preserved)

| Method | Path | Behaviour |
|---|---|---|
| POST | `/run-audit` | Job-postings quality report; additive `persistence` field |
| GET | `/results` | Recent quality runs from PostgreSQL |
| GET | `/profile` | Job-postings profile (original shape preserved) |
| GET | `/anomalies/{column}` | IQR/z-score anomalies |
| GET | `/funnel` | Synthetic funnel counts |
| GET | `/funnel/by/{dimension}` | Funnel breakdown |
| GET | `/experiment/{outcome_stage}` | A/B experiment summary |
| GET | `/business/segment-value` | Segment value analysis |
| GET | `/business/incentive-profitability` | Channel profitability |
| GET | `/health` | `{"status":"ok"}` |

Legacy endpoints do not require an uploaded dataset.

## 2. Dataset endpoints

| Method | Path | Body/params | Purpose |
|---|---|---|---|
| POST | `/datasets/upload` | multipart `file` | Store an upload, return dataset ID |
| GET | `/datasets` | `limit` | List datasets |
| GET | `/datasets/{id}` | — | Dataset metadata |
| GET | `/datasets/{id}/preview` | `stage=auto&rows=20` | Schema + records |
| POST | `/datasets/{id}/ingest` | `IngestRequest` | Read source, write prepared Parquet |
| POST | `/datasets/{id}/clean` | `CleaningRequest` | Clean + optional features, write cleaned Parquet |
| POST | `/datasets/{id}/quality` | `QualityRequest` | Generic quality dimensions |
| POST | `/datasets/{id}/profile` | — | Dataset/column profile |
| POST | `/datasets/{id}/statistics` | `StatisticsRequest` | Descriptive/correlations/group comparison |
| POST | `/datasets/{id}/eda` | `EDARequest` | Full Auto-EDA result |
| POST | `/datasets/{id}/reports` | `ReportRequest` | HTML/JSON/Markdown report run |
| GET | `/datasets/{id}/runs` | `limit` | Run history |
| GET | `/runs/{run_id}` | — | Run status, result, artifacts |
| GET | `/runs/{run_id}/reports/{format}` | `html`, `json`, `markdown` | Artifact download |

### Upload

```bash
curl -s -F 'file=@data/synthetic/transactions.csv' \
  http://127.0.0.1:8000/datasets/upload
```

Response:

```json
{
  "dataset": {
    "dataset_id": "…UUID…",
    "original_filename": "transactions.csv",
    "source_path": "source/input.csv",
    "size_bytes": 216000,
    "status": "uploaded"
  },
  "max_upload_bytes": 52428800
}
```

Rejected: unsupported extension (415), empty file (400), oversized upload
(400), unsafe identifiers/paths.

### Ingest

```bash
curl -s -X POST http://127.0.0.1:8000/datasets/<id>/ingest \
  -H 'Content-Type: application/json' \
  -d '{"format": "csv"}'
```

The response includes ingestion metadata, schema and a preview. A run record is
created with `kind: "ingest"`.

### Clean

```bash
curl -s -X POST http://127.0.0.1:8000/datasets/<id>/clean \
  -H 'Content-Type: application/json' \
  -d '{
    "cleaning": {
      "missing": {"transaction_amount": "median"},
      "duplicates": {"subset": ["user_id"], "keep": "first"},
      "conversions": {"transaction_date": {"target": "datetime", "errors": "coerce"}}
    },
    "features": {"datetime": {"transaction_date": ["year", "month"]}}
  }'
```

The response contains the cleaning audit, feature audit, counts and preview.

### Statistics

```bash
curl -s -X POST http://127.0.0.1:8000/datasets/<id>/statistics \
  -H 'Content-Type: application/json' \
  -d '{"columns": ["transaction_amount", "revenue"], "correlation_method": "pearson"}'
```

### EDA and reports

```bash
curl -s -X POST http://127.0.0.1:8000/datasets/<id>/eda \
  -H 'Content-Type: application/json' \
  -d '{"config": {"sample_size": 5000}, "target": "segment"}'

curl -s -X POST http://127.0.0.1:8000/datasets/<id>/reports \
  -H 'Content-Type: application/json' \
  -d '{"include_optional_profilers": false, "include_interactive": true}'
```

Report generation returns a run with `artifacts`:

```json
{
  "html": "artifacts/eda_report.html",
  "json": "artifacts/eda_report.json",
  "markdown": "artifacts/eda_report.md"
}
```

Download:

```bash
curl -OJ http://127.0.0.1:8000/runs/<run_id>/reports/html
curl -OJ http://127.0.0.1:8000/runs/<run_id>/reports/json
curl -OJ http://127.0.0.1:8000/runs/<run_id>/reports/markdown
```

## 3. Run status

Every new operation creates a UUID run before processing:

```json
{
  "run_id": "…",
  "dataset_id": "…",
  "kind": "report",
  "status": "succeeded",
  "created_at": "…",
  "updated_at": "…",
  "duration_ms": 1234.5,
  "artifacts": {"html": "artifacts/eda_report.html"},
  "result": {"overview": {}, "insights": []}
}
```

On failure: `status: "failed"` and `error` contains the exception type/message.
Failed runs remain visible via `/datasets/{id}/runs`.

## 4. Error mapping

| Condition | HTTP |
|---|---|
| Unknown dataset/run | 404 |
| Unsupported upload extension | 415 |
| Invalid configuration/columns/format | 400 |
| Unsupported input format | 400 |
| Database unavailable (`/results`, DB-backed routes) | 503 |
| Unexpected server error | 500 |

## 5. Security notes

- Uploaded files are stored under a UUID directory; original names are only
  metadata.
- Upload size is enforced while reading, not after an unbounded read.
- Dataset/run IDs must match UUID format; artifact paths are confined to the
  run directory.
- The API does not accept arbitrary SQL. SQL analytics are exposed only through
  named, parameterised queries in `src/sql_analytics.py`.
- Uploaded HTML is never served as a report; only reports generated by the
  application are downloadable.
- Report values are HTML-escaped.
