"""LOO vs. GNNExplainer fidelity summary behind Results Fig. fig:loo_comparison.

Rewritten 2026-11-12 (results_review.md R1/R2). Reads one paired CSV per KPI, written by
Explainer.validate_fidelity_comparison() under the equal-size protocol (both methods: top-10
non-viewpoint nodes + viewpoint + induced arcs) via thesis_scripts/rerun_fidelity_and_agreement.py:
    files/explainer_outputs/<db>/fidelity_validation/fidelity_validation_paired_<task_id>.csv
Characterization and edge sparsity come from the same paired pass, per execution. Node sparsity
is identical for both methods by construction, so it is reported but not plotted.

Usage: python3 thesis_scripts/fidelity_comparison_summary.py
"""
import os

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from scipy import stats

OUT_DIR = "thesis_parts/figures_tables"
KPIS = [
    ("Order Management / Orders → PayOrder", "order_management", "TimeFrom_Orders_to_PayOrder"),
    ("Logistics / CustomerOrder → Depart", "logistics", "TimeFrom_CustomerOrder_to_Depart"),
    ("Logistics / CustomerOrder → LoadToVehicle", "logistics", "TimeFrom_CustomerOrder_to_LoadToVehicle"),
]
METRICS = [("characterization", "Characterization"), ("edge_sparsity", "Edge sparsity")]


def load_summary():
    rows = []
    for label, db, task in KPIS:
        p = pd.read_csv(f"files/explainer_outputs/{db}/fidelity_validation/"
                        f"fidelity_validation_paired_{task}.csv")
        for m, _ in METRICS + [("node_sparsity", ""), ("fidelity_plus", ""), ("fidelity_minus", "")]:
            loo, gnn = p[f"loo_{m}"].astype(float), p[f"gnn_{m}"].astype(float)
            diff = (loo - gnn).dropna()
            pw = stats.wilcoxon(diff).pvalue if (diff != 0).any() else float("nan")
            rows.append({"kpi": label, "metric": m, "n": len(p),
                         "loo_mean": loo.mean(), "loo_sem": loo.sem(),
                         "gnn_mean": gnn.mean(), "gnn_sem": gnn.sem(),
                         "mean_diff": diff.mean(), "wilcoxon_p": pw})
        rows.append({"kpi": label, "metric": "n_arcs", "n": len(p),
                     "loo_mean": p.loo_n_arcs.mean(), "gnn_mean": p.gnn_n_arcs.mean()})
    return pd.DataFrame(rows)


def render(df):
    fig, axes = plt.subplots(1, len(KPIS), figsize=(5.2 * len(KPIS), 4.6), sharey=True)
    width = 0.36
    for ax, (label, _, _) in zip(axes, KPIS):
        sub = df[(df.kpi == label)].set_index("metric")
        x = np.arange(len(METRICS))
        for k, (meth, col) in enumerate([("loo", "#4e79a7"), ("gnn", "#e15759")]):
            ax.bar(x + (k - 0.5) * width, [sub.loc[m, f"{meth}_mean"] for m, _ in METRICS], width,
                   yerr=[sub.loc[m, f"{meth}_sem"] for m, _ in METRICS], capsize=3, color=col,
                   label="LOO" if meth == "loo" else "GNNExplainer")
        for i, (m, _) in enumerate(METRICS):
            p = sub.loc[m, "wilcoxon_p"]
            ax.text(i, 1.02, f"p={p:.1e}" if p == p else "", ha="center", fontsize=8)
        ax.set_xticks(x)
        ax.set_xticklabels([t for _, t in METRICS])
        ax.set_ylim(0, 1.1)
        ax.set_title(f"{label}\n(n={int(sub.loc['characterization', 'n'])} executions)", fontsize=10)
        ax.grid(True, axis="y", alpha=0.3)
    axes[0].set_ylabel("Mean score (0-1), ± s.e.")
    axes[0].legend(fontsize=9, loc="lower left")
    plt.tight_layout()
    png = os.path.join(OUT_DIR, "fidelity_comparison_summary.png")
    plt.savefig(png, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"Saved {png}")


def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    df = load_summary()
    df.to_csv(os.path.join(OUT_DIR, "fidelity_comparison_summary.csv"), index=False)
    print(df.round(4).to_string(index=False))
    render(df)


if __name__ == "__main__":
    main()
