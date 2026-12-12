"""Generate reproducible synthetic benchmark CSV files.

The files are large and git-ignored by design. A sidecar metadata JSON records
the row count and seed so the benchmark can verify that a cached file matches
the requested configuration.
"""
from __future__ import annotations

import argparse
import csv
from pathlib import Path

import numpy as np

from src.config import DATA_BENCHMARK_DIR, RANDOM_SEED
from src.serialization import read_json, write_json

COUNTRIES = ["UK", "Poland", "Spain", "Portugal", "UAE", "Vietnam"]
CHANNELS = ["organic", "paid_social", "referral", "app_store", "partnership"]
SEGMENTS = ["mass_market", "young_professional", "student", "premium_prospect"]
DEVICES = ["iOS", "Android", "Web"]
HEADER = [
    "user_id",
    "signup_date",
    "country",
    "acquisition_channel",
    "device",
    "segment",
    "amount",
    "quantity",
    "is_active",
    "score",
    "notes",
]
_GENERATION_CHUNK = 100_000


def benchmark_path(rows: int, output_dir: str | Path | None = None) -> Path:
    directory = Path(output_dir or DATA_BENCHMARK_DIR)
    name = f"synthetic_benchmark_{rows}".replace(",", "")
    return directory / f"{name}.csv"


def _metadata_path(path: Path) -> Path:
    return path.with_suffix(".metadata.json")


def generate_benchmark_csv(
    rows: int,
    path: str | Path | None = None,
    *,
    seed: int = RANDOM_SEED,
    overwrite: bool = False,
) -> Path:
    """Stream a deterministic synthetic dataset to CSV."""
    if rows < 1:
        raise ValueError("rows must be positive")
    destination = Path(path) if path is not None else benchmark_path(rows)
    if destination.exists() and not overwrite:
        metadata = _metadata_path(destination)
        if metadata.exists():
            info = read_json(metadata)
            if info.get("rows") == rows and info.get("seed") == seed:
                return destination
    destination.parent.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(seed)
    base_date = np.datetime64("2026-01-01")
    temporary = destination.with_suffix(".csv.tmp")
    written = 0
    with temporary.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(HEADER)
        while written < rows:
            size = min(_GENERATION_CHUNK, rows - written)
            ids = np.arange(written + 1, written + size + 1, dtype=np.int64)
            days = rng.integers(0, 365, size=size)
            dates = (base_date + days.astype("timedelta64[D]")).astype(str)
            country = rng.choice(COUNTRIES, size=size)
            channel = rng.choice(CHANNELS, size=size)
            device = rng.choice(DEVICES, size=size, p=[0.45, 0.45, 0.10])
            segment = rng.choice(SEGMENTS, size=size, p=[0.40, 0.30, 0.20, 0.10])
            amount = np.round(rng.lognormal(mean=3.5, sigma=0.8, size=size), 2)
            quantity = rng.integers(1, 10, size=size)
            active = rng.random(size) > 0.35
            score = np.round(rng.normal(50, 15, size=size), 3)
            missing_notes = rng.random(size) < 0.07
            for index in range(size):
                writer.writerow(
                    [
                        int(ids[index]),
                        str(dates[index]),
                        str(country[index]),
                        str(channel[index]),
                        str(device[index]),
                        str(segment[index]),
                        float(amount[index]),
                        int(quantity[index]),
                        bool(active[index]),
                        float(score[index]),
                        "" if missing_notes[index] else f"note-{written + index + 1}",
                    ]
                )
            written += size
    temporary.replace(destination)
    write_json(
        _metadata_path(destination),
        {
            "path": str(destination),
            "rows": rows,
            "seed": seed,
            "columns": HEADER,
            "synthetic": True,
            "note": "Synthetic benchmark data; not real user or business data.",
        },
    )
    return destination


def ensure_benchmark_file(
    rows: int,
    output_dir: str | Path | None = None,
    *,
    seed: int = RANDOM_SEED,
) -> Path:
    """Generate the CSV if a matching cached file does not exist."""
    path = benchmark_path(rows, output_dir)
    if path.exists():
        metadata = _metadata_path(path)
        if metadata.exists():
            info = read_json(metadata)
            if info.get("rows") == rows and info.get("seed") == seed:
                return path
    return generate_benchmark_csv(rows, path, seed=seed, overwrite=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic benchmark datasets")
    parser.add_argument("--rows", type=int, nargs="+", default=[100_000, 1_000_000])
    parser.add_argument("--output-dir", default=str(DATA_BENCHMARK_DIR))
    parser.add_argument("--seed", type=int, default=RANDOM_SEED)
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args()
    for rows in args.rows:
        path = benchmark_path(rows, args.output_dir)
        generated = generate_benchmark_csv(rows, path, seed=args.seed, overwrite=args.overwrite)
        print(f"Generated {rows:,} rows -> {generated}")


if __name__ == "__main__":
    main()
