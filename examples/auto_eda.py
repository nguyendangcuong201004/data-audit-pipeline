"""Auto-EDA + charts + HTML/JSON/Markdown report example.

Run:
    .venv312/bin/python -m examples.auto_eda
"""
from __future__ import annotations

from pathlib import Path

from src.config import TRANSACTIONS_CSV
from src.ingestion import read_dataset
from src.report import build_full_eda_report


def main() -> None:
    frame = read_dataset(TRANSACTIONS_CSV).data
    output = Path("outputs/examples/auto_eda")
    bundle = build_full_eda_report(
        frame,
        output,
        dataset_name="synthetic transactions",
        eda_config={"sample_size": 5000, "max_group_categories": 12},
        target="segment",
        include_optional_profilers=False,
    )
    print("Artifacts:")
    for name, path in bundle["artifacts"].items():
        print(f"  {name}: {path}")
    print(f"Static charts: {len(bundle['charts']['static'])}")
    print(f"Interactive charts: {len(bundle['charts']['interactive'])}")
    print(f"Insights: {len(bundle['eda']['insights'])}")
    for insight in bundle["eda"]["insights"][:10]:
        print(f"- [{insight['severity']}] {insight['title']}")


if __name__ == "__main__":
    main()
