"""Statistical analysis example.

Run:
    .venv312/bin/python -m examples.statistics_analysis
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from src import statistics
from src.serialization import dumps_json


def main() -> None:
    rng = np.random.default_rng(42)
    frame = pd.DataFrame(
        {
            "segment": rng.choice(["control", "treatment"], 400),
            "amount": rng.normal(100, 20, 400).round(2),
            "converted": rng.random(400) > 0.6,
            "country": rng.choice(["VN", "US", "UK"], 400),
        }
    )
    frame.loc[rng.random(400) < 0.05, "amount"] = np.nan
    frame.loc[frame["segment"] == "treatment", "amount"] += 7

    control = frame.loc[frame["segment"] == "control", "amount"]
    treatment = frame.loc[frame["segment"] == "treatment", "amount"]
    results = {
        "descriptive": statistics.descriptive_stats(frame["amount"]),
        "confidence_interval": statistics.confidence_interval_mean(frame["amount"]),
        "welch_ttest": statistics.two_sample_ttest(control, treatment),
        "correlation": statistics.correlation(frame["amount"], frame["amount"].rank()),
        "anova": statistics.anova_by_group(frame.dropna(subset=["amount"]), "amount", "country"),
        "distribution": statistics.distribution_summary(frame["amount"]),
    }
    print(dumps_json(results, indent=2))


if __name__ == "__main__":
    main()
