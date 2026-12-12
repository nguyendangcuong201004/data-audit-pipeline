"""End-to-end ingestion + cleaning + feature engineering example.

Run:
    .venv312/bin/python -m examples.ingest_clean
"""
from __future__ import annotations

import tempfile
from pathlib import Path

import pandas as pd

from src.cleaning import clean_dataframe
from src.features import apply_feature_config
from src.ingestion import read_dataset, write_dataframe
from src.serialization import dumps_json


def main() -> None:
    source = pd.DataFrame(
        {
            "user_id": [1, 2, 2, 4, 5],
            "amount": [10.0, None, 30.0, -5.0, 50.0],
            "country": [" VN ", "us", "VN", "UK", None],
            "signup_date": ["2026-01-01", "2026-01-02", "bad", "2026-02-01", "2026-02-02"],
        }
    )
    with tempfile.TemporaryDirectory() as temporary:
        directory = Path(temporary)
        for format_name, suffix in [
            ("csv", ".csv"),
            ("json", ".json"),
            ("jsonl", ".jsonl"),
            ("parquet", ".parquet"),
            ("excel", ".xlsx"),
        ]:
            path = write_dataframe(source, directory / f"users{suffix}", format=format_name)
            result = read_dataset(path)
            print(f"{format_name:8s} rows={result.metadata.row_count} columns={result.metadata.column_count}")

        cleaned = clean_dataframe(
            source,
            {
                "missing": {"amount": "median", "country": {"strategy": "constant", "value": "unknown"}},
                "duplicates": {"subset": ["user_id"], "keep": "first"},
                "conversions": {"signup_date": {"target": "datetime", "errors": "coerce"}},
                "validations": [
                    {"column": "amount", "kind": "range", "min": 0, "max": 100, "action": "report"}
                ],
                "normalize_strings": {"country": {"strip": True, "case": "lower"}},
            },
        )
        featured, feature_report = apply_feature_config(
            cleaned.data,
            {
                "datetime": {"signup_date": ["year", "month", "is_weekend"]},
                "numeric": {"amount": "log1p"},
                "one_hot": ["country"],
            },
        )
        print(dumps_json({"cleaning": cleaned.report.to_dict(), "features": feature_report}, indent=2))
        print(featured.head().to_string(index=False))


if __name__ == "__main__":
    main()
