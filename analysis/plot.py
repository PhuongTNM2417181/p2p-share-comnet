#!/usr/bin/env python3
"""Plot measured Client-Server & P2P distribution times vs Kurose & Ross theory.

Reads results/benchmark.csv (PROTOCOL.md section 7), aggregates mean +/- std
across repeated runs, computes theoretical bounds:
  F_mbit      = file_size_mb * 8
  D_cs_theory = max(N * F_mbit / u_s, F_mbit / d_min)
  D_p2p_theory= max(F_mbit / u_s, F_mbit / d_min, N * F_mbit / (u_s + N * u_i))

Outputs a 300 DPI PNG chart and prints a formatted summary table for the report.
"""

from __future__ import annotations

import argparse
import csv
import os
import statistics
from collections import defaultdict
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

try:
    import pandas as pd  # type: ignore
except ImportError:
    pd = None


def load_and_aggregate(csv_path: str) -> list[dict[str, Any]]:
    """Aggregate benchmark CSV by (mode, num_peers) -> mean, std, and theory params."""
    if not os.path.isfile(csv_path):
        raise FileNotFoundError(f"Benchmark CSV not found: {csv_path}")

    if pd is not None:
        df = pd.read_csv(csv_path)
        df["mode"] = df["mode"].astype(str).str.strip().str.lower()
        grouped = (
            df.groupby(["mode", "num_peers"], as_index=False)
            .agg(
                mean_sec=("dist_time_sec", "mean"),
                std_sec=("dist_time_sec", lambda s: float(s.std(ddof=1)) if len(s) > 1 else 0.0),
                file_size_mb=("file_size_mb", "first"),
                us_mbps=("us_mbps", "first"),
                ui_mbps=("ui_mbps", "first"),
                dmin_mbps=("dmin_mbps", "first"),
            )
            .sort_values(["num_peers", "mode"])
        )
        return grouped.to_dict(orient="records")

    # Fallback using Python stdlib when pandas is not installed.
    buckets: dict[tuple[str, int], list[dict[str, float]]] = defaultdict(list)
    with open(csv_path, "r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            mode = row["mode"].strip().lower()
            n = int(row["num_peers"])
            buckets[(mode, n)].append(
                {
                    "dist_time_sec": float(row["dist_time_sec"]),
                    "file_size_mb": float(row["file_size_mb"]),
                    "us_mbps": float(row["us_mbps"]),
                    "ui_mbps": float(row["ui_mbps"]),
                    "dmin_mbps": float(row["dmin_mbps"]),
                }
            )

    rows: list[dict[str, Any]] = []
    for (mode, n), items in sorted(buckets.items(), key=lambda kv: (kv[0][1], kv[0][0])):
        times = [it["dist_time_sec"] for it in items]
        rows.append(
            {
                "mode": mode,
                "num_peers": n,
                "mean_sec": statistics.mean(times),
                "std_sec": statistics.stdev(times) if len(times) > 1 else 0.0,
                "file_size_mb": items[0]["file_size_mb"],
                "us_mbps": items[0]["us_mbps"],
                "ui_mbps": items[0]["ui_mbps"],
                "dmin_mbps": items[0]["dmin_mbps"],
            }
        )
    return rows


def d_cs_theory(n: int, file_size_mb: float, us_mbps: float, dmin_mbps: float) -> float:
    f_mbit = file_size_mb * 8.0
    return max((n * f_mbit) / us_mbps, f_mbit / dmin_mbps)


def d_p2p_theory(n: int, file_size_mb: float, us_mbps: float, ui_mbps: float, dmin_mbps: float) -> float:
    f_mbit = file_size_mb * 8.0
    return max(f_mbit / us_mbps, f_mbit / dmin_mbps, (n * f_mbit) / (us_mbps + n * ui_mbps))


def pct_diff(measured: float, theory: float) -> float:
    if theory == 0:
        return 0.0
    return (measured - theory) / theory * 100.0


def build_report(csv_path: str, output_png: str) -> None:
    agg = load_and_aggregate(csv_path)
    if not agg:
        raise ValueError(f"No data rows found in {csv_path}")

    cs_map = {int(r["num_peers"]): r for r in agg if str(r["mode"]).lower() == "cs"}
    p2p_map = {int(r["num_peers"]): r for r in agg if str(r["mode"]).lower() == "p2p"}
    peer_counts = sorted(set(cs_map.keys()) | set(p2p_map.keys()))

    ref = agg[0]
    f_mb = float(ref["file_size_mb"])
    us = float(ref["us_mbps"])
    ui = float(ref["ui_mbps"])
    dmin = float(ref["dmin_mbps"])

    param_sets = {
        (float(r["file_size_mb"]), float(r["us_mbps"]), float(r["ui_mbps"]), float(r["dmin_mbps"]))
        for r in agg
    }
    if len(param_sets) > 1:
        print(
            f"[WARNING] CSV contains mixed parameter sets {sorted(param_sets)}; "
            f"using ({f_mb}, {us}, {ui}, {dmin}) for theoretical curves."
        )

    cs_n, cs_mean, cs_std, cs_theo = [], [], [], []
    p2p_n, p2p_mean, p2p_std, p2p_theo = [], [], [], []

    print("\nSummary Table (Measured vs Theoretical Distribution Time)")
    print("=" * 92)
    print(
        f"{'N':>3} | {'CS Meas (s)':>11} | {'CS Theo (s)':>11} | {'CS Diff':>8} | "
        f"{'P2P Meas (s)':>12} | {'P2P Theo (s)':>12} | {'P2P Diff':>8}"
    )
    print("-" * 92)

    for n in peer_counts:
        ct = d_cs_theory(n, f_mb, us, dmin)
        pt = d_p2p_theory(n, f_mb, us, ui, dmin)

        if n in cs_map:
            cm = float(cs_map[n]["mean_sec"])
            cs_s = float(cs_map[n]["std_sec"])
            cs_n.append(n)
            cs_mean.append(cm)
            cs_std.append(cs_s)
            cs_theo.append(ct)
            cs_m_str, cs_d_str = f"{cm:11.2f}", f"{pct_diff(cm, ct):+7.1f}%"
        else:
            cs_m_str, cs_d_str = f"{'-':>11}", f"{'-':>8}"

        if n in p2p_map:
            pm = float(p2p_map[n]["mean_sec"])
            ps_s = float(p2p_map[n]["std_sec"])
            p2p_n.append(n)
            p2p_mean.append(pm)
            p2p_std.append(ps_s)
            p2p_theo.append(pt)
            p2p_m_str, p2p_d_str = f"{pm:12.2f}", f"{pct_diff(pm, pt):+7.1f}%"
        else:
            p2p_m_str, p2p_d_str = f"{'-':>12}", f"{'-':>8}"

        print(f"{n:>3} | {cs_m_str} | {ct:11.2f} | {cs_d_str} | {p2p_m_str} | {pt:12.2f} | {p2p_d_str}")

    print("=" * 92)
    print(f"Params: F = {f_mb:.1f} MB ({f_mb * 8:.1f} Mbit), u_s = {us} Mbps, u_i = {ui} Mbps, d_min = {dmin} Mbps\n")

    # Plot 4 curves with matching colors (solid measured + error bars, dashed theoretical).
    fig, ax = plt.subplots(figsize=(8.5, 5.2))
    cs_color = "#1f77b4"
    p2p_color = "#d62728"

    if cs_n:
        ax.errorbar(
            cs_n,
            cs_mean,
            yerr=cs_std,
            color=cs_color,
            linestyle="-",
            marker="o",
            capsize=4,
            linewidth=2.0,
            label="Client-Server (Measured)",
        )
        ax.plot(
            cs_n,
            cs_theo,
            color=cs_color,
            linestyle="--",
            linewidth=1.8,
            label="Client-Server (Theoretical)",
        )

    if p2p_n:
        ax.errorbar(
            p2p_n,
            p2p_mean,
            yerr=p2p_std,
            color=p2p_color,
            linestyle="-",
            marker="s",
            capsize=4,
            linewidth=2.0,
            label="P2P (Measured)",
        )
        ax.plot(
            p2p_n,
            p2p_theo,
            color=p2p_color,
            linestyle="--",
            linewidth=1.8,
            label="P2P (Theoretical)",
        )

    ax.set_xlabel("Number of Peers (N)", fontsize=11)
    ax.set_ylabel("File Distribution Time (seconds)", fontsize=11)
    ax.set_title(
        f"File Distribution Time: Client-Server vs P2P\n"
        f"(F={f_mb:g} MB, u_s={us:g} Mbps, u_i={ui:g} Mbps, d_min={dmin:g} Mbps)",
        fontsize=12,
    )
    ax.set_xticks(peer_counts)
    ax.set_ylim(bottom=0)
    ax.grid(True, linestyle=":", alpha=0.6)
    ax.legend(fontsize=10)
    fig.tight_layout()

    out_dir = os.path.dirname(os.path.abspath(output_png))
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
    fig.savefig(output_png, dpi=300)
    plt.close(fig)
    print(f"Saved plot to {output_png} (300 DPI)")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Plot CS vs P2P benchmark results against theory")
    parser.add_argument("--input", default="results/benchmark.csv", help="Path to benchmark CSV")
    parser.add_argument("--output", default="results/comparison_plot.png", help="Output PNG path")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    build_report(args.input, args.output)


if __name__ == "__main__":
    main()
