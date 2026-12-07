"""Plot the normal run's comparison after summarize_run.py has finished."""
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]


def main():
    folder = ROOT / "results/streaming/normal"
    data = pd.read_csv(folder / "comparison.csv", parse_dates=["window_start"])
    totals = data.groupby("window_start")[["observed_pickups", "expected_pickups"]].sum()
    zones = data.groupby("Zone")[["observed_pickups", "expected_pickups"]].sum()
    zones["difference"] = zones.observed_pickups - zones.expected_pickups
    top = zones.loc[zones.difference.abs().nlargest(8).index].sort_values("difference")
    fig, axes = plt.subplots(1, 2, figsize=(12, 4))
    axes[0].plot(totals.index.strftime("%H:%M"), totals.observed_pickups, "o-", label="2025 replay")
    axes[0].plot(totals.index.strftime("%H:%M"), totals.expected_pickups, "--", label="2022–2024 average")
    axes[0].set(xlabel="Window start (New York time)", ylabel="Pickups", title="Pickups in each 15-minute window")
    axes[0].tick_params(axis="x", rotation=45)
    axes[0].legend()
    axes[1].barh(top.index, top.difference, color=["#b65442" if v < 0 else "#327885" for v in top.difference])
    axes[1].axvline(0, color="grey", linewidth=0.8)
    axes[1].set(xlabel="Observed minus expected pickups", title="Largest zone differences, 17:00–20:00")
    fig.tight_layout()
    fig.savefig(folder / "comparison.png", dpi=180)
    plt.close(fig)


if __name__ == "__main__":
    main()
