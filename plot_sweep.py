#!/usr/bin/env python3
"""Plot figures from out/sweep.csv for the dissertation chapter.

Usage:
    pip install pandas matplotlib
    python3 plot_sweep.py [--csv out/sweep.csv] [--out out/figures]
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd

ARCH_ORDER = ["MW", "QuorumMW", "QuorumMW+APs", "P2P", "Adaptive", "DistQueue",
              "AdaptiveV2", "AdaptiveV2+APs"]
ARCH_COLORS = {"MW": "#d95f02", "QuorumMW": "#e6ab02", "QuorumMW+APs": "#a6761d",
               "P2P": "#1b9e77", "Adaptive": "#7570b3", "DistQueue": "#e7298a",
               "AdaptiveV2": "#386cb0", "AdaptiveV2+APs": "#08306b"}
MASTER_ORDER = ["LOW_CENTRALITY", "DEFAULT", "HIGH_CENTRALITY"]


def save(fig: plt.Figure, out_dir: Path, name: str) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{name}.png"
    fig.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"  wrote {path}")


def boxplot_by_arch(df: pd.DataFrame, value: str, ylabel: str, title: str,
                    out_dir: Path, name: str, log: bool = False) -> None:
    fig, ax = plt.subplots(figsize=(6, 4))
    data = [df.loc[df.architecture == a, value].dropna().values for a in ARCH_ORDER]
    bp = ax.boxplot(data, tick_labels=ARCH_ORDER, patch_artist=True, widths=0.6)
    for patch, arch in zip(bp["boxes"], ARCH_ORDER):
        patch.set_facecolor(ARCH_COLORS[arch])
        patch.set_alpha(0.75)
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    if log:
        ax.set_yscale("log")
    save(fig, out_dir, name)


def grouped_bar(df: pd.DataFrame, group: str, value: str, ylabel: str, title: str,
                out_dir: Path, name: str, group_order: list[str] | None = None) -> None:
    pivot = (df.groupby(["architecture", group])[value]
             .mean()
             .unstack(group))
    if group_order is not None:
        cols = [c for c in group_order if c in pivot.columns]
        pivot = pivot[cols]
    pivot = pivot.reindex(ARCH_ORDER)

    fig, ax = plt.subplots(figsize=(7, 4))
    pivot.plot(kind="bar", ax=ax, rot=0, edgecolor="black", linewidth=0.4)
    ax.set_ylabel(ylabel)
    ax.set_xlabel("")
    ax.set_title(title)
    ax.legend(title=group.replace("_", " "), fontsize=8)
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    save(fig, out_dir, name)


def latency_by_arch_load(df: pd.DataFrame, out_dir: Path) -> None:
    fig, ax = plt.subplots(figsize=(7, 4))
    loads = sorted(df.load.unique())
    width = 0.25
    for i, arch in enumerate(ARCH_ORDER):
        sub = df[df.architecture == arch]
        means = [sub[sub.load == L].avg_latency_ms.mean() / 3_600_000 for L in loads]
        positions = [x + (i - 1) * width for x in range(len(loads))]
        ax.bar(positions, means, width, label=arch,
               color=ARCH_COLORS[arch], edgecolor="black", linewidth=0.4)
    ax.set_xticks(range(len(loads)))
    ax.set_xticklabels([f"{L:g}x" for L in loads])
    ax.set_xlabel("Load factor")
    ax.set_ylabel("Avg latency (hours)")
    ax.set_title("Average task completion latency")
    ax.legend()
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    save(fig, out_dir, "latency_by_arch_load")


def master_sensitivity(df: pd.DataFrame, out_dir: Path) -> None:
    df_m = df[df.architecture.isin(["MW", "QuorumMW", "Adaptive"])].copy()
    fig, axes = plt.subplots(1, 2, figsize=(11, 4), sharey=False)
    for ax, value, ylabel, title in [
        (axes[0], "completion_rate", "Completion rate", "Completion rate vs. master choice"),
        (axes[1], "offloading_rate", "Offloading rate", "Offloading rate vs. master choice"),
    ]:
        pivot = (df_m.groupby(["architecture", "master"])[value]
                 .mean()
                 .unstack("master"))
        cols = [c for c in MASTER_ORDER if c in pivot.columns]
        pivot = pivot[cols].reindex(["MW", "QuorumMW", "Adaptive"]).dropna(how="all")
        pivot.plot(kind="bar", ax=ax, rot=0, edgecolor="black", linewidth=0.4)
        ax.set_ylabel(ylabel)
        ax.set_xlabel("")
        ax.set_title(title)
        ax.grid(axis="y", linestyle="--", alpha=0.4)
        ax.legend(title="Master pick", fontsize=8)
    fig.tight_layout()
    save(fig, out_dir, "master_sensitivity")


def summary_table(df: pd.DataFrame, out_dir: Path) -> None:
    agg = (df.groupby("architecture")
             .agg(completion=("completion_rate", "mean"),
                  expiration=("expiration_rate", "mean"),
                  offloading=("offloading_rate", "mean"),
                  locality=("data_locality_rate", "mean"),
                  latency_h=("avg_latency_ms", lambda x: x.mean() / 3_600_000),
                  load_balance=("load_balance_stddev", "mean"))
             .reindex(ARCH_ORDER)
             .round(4))
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / "summary.csv"
    agg.to_csv(path)
    print(f"  wrote {path}")
    print()
    print(agg.to_string())


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", default="out/sweep.csv")
    ap.add_argument("--out", default="out/figures")
    args = ap.parse_args()

    csv_path = Path(args.csv)
    out_dir = Path(args.out)
    if not csv_path.exists():
        raise SystemExit(f"missing {csv_path}; run EdgeComputingSweep first")

    df = pd.read_csv(csv_path)
    print(f"loaded {len(df)} rows from {csv_path}")

    boxplot_by_arch(df, "completion_rate", "Completion rate",
                    "Task completion rate by architecture",
                    out_dir, "completion_by_arch")
    boxplot_by_arch(df, "load_balance_stddev", "stddev of tasks/node",
                    "Load balance (lower is better)",
                    out_dir, "load_balance_by_arch")
    boxplot_by_arch(df.assign(latency_h=df.avg_latency_ms / 3_600_000),
                    "latency_h", "Latency (hours)",
                    "Average completion latency",
                    out_dir, "latency_by_arch")
    boxplot_by_arch(df, "data_locality_rate", "Data-locality hit rate",
                    "Fraction of offloads hitting cached data",
                    out_dir, "locality_by_arch")
    grouped_bar(df, "skew", "offloading_rate", "Offloading rate",
                "Offloading rate by data-skew", out_dir, "offload_by_skew")
    latency_by_arch_load(df, out_dir)
    master_sensitivity(df, out_dir)
    summary_table(df, out_dir)


if __name__ == "__main__":
    main()
