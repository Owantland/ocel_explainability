"""LOO vs. Shapley agreement behind Results Fig. fig:loo_shapley_comp.

Rewritten 2026-11-12 (results_review.md R2/R3). Reads the per-order CSVs written by
thesis_scripts/rerun_fidelity_and_agreement.py --part agreement:
    files/explainer_outputs/<db>/shapley/<task_id>/loo_vs_shapley_<order_id>.csv
Each order contributes its top-10 LOO elements. The primary statistic is the PER-ORDER
Spearman rho (median and IQR across orders), since elements of one order share its baseline
and scale and are not independent. The pooled rho over all element pairs is reported as
descriptive only (no p-value).

Usage: python3 thesis_scripts/loo_vs_shapley_agreement.py
"""
import glob
import os

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from scipy.stats import spearmanr

OUT_DIR = "thesis_parts/figures_tables"
KPIS = [
    ("Order Management / Orders → PayOrder", "order_management", "TimeFrom_Orders_to_PayOrder"),
    ("Logistics / CustomerOrder → Depart", "logistics", "TimeFrom_CustomerOrder_to_Depart"),
    ("Logistics / CustomerOrder → LoadToVehicle", "logistics", "TimeFrom_CustomerOrder_to_LoadToVehicle"),
]


def load_all():
    frames = []
    for label, db, task in KPIS:
        for path in sorted(glob.glob(f"files/explainer_outputs/{db}/shapley/{task}/loo_vs_shapley_*.csv")):
            d = pd.read_csv(path)
            d.insert(0, "order_id", os.path.basename(path)[len("loo_vs_shapley_"):-4])
            d.insert(0, "kpi", label)
            frames.append(d)
    return pd.concat(frames, ignore_index=True)


def per_order_rho(df):
    rows = []
    for (kpi, oid), s in df.groupby(["kpi", "order_id"], sort=False):
        if s.loo_signed_shift.nunique() > 1 and s.shapley_value.nunique() > 1:
            rows.append({"kpi": kpi, "order_id": oid, "n_elements": len(s),
                         "rho": spearmanr(s.loo_signed_shift, s.shapley_value).statistic})
    return pd.DataFrame(rows)


def summary(df, po):
    out = []
    for label, _, _ in KPIS:
        s, r = df[df.kpi == label], po[po.kpi == label].rho
        out.append({"kpi": label, "n_orders": s.order_id.nunique(), "n_pairs": len(s),
                    "rho_median": r.median(), "rho_q1": r.quantile(.25), "rho_q3": r.quantile(.75),
                    "rho_min": r.min(), "rho_pooled": spearmanr(s.loo_signed_shift, s.shapley_value).statistic})
    return pd.DataFrame(out)


def render(df, po, sm):
    fig, axes = plt.subplots(1, len(KPIS) + 1, figsize=(5 * (len(KPIS) + 1), 4.8))
    for ax, (label, _, _) in zip(axes, KPIS):
        s, row = df[df.kpi == label], sm.set_index("kpi").loc[label]
        ax.scatter(s.loo_signed_shift, s.shapley_value, alpha=0.6, s=18, edgecolor="black",
                   linewidth=0.3, color="#4e79a7")
        lim = np.nanmax(np.abs(s[["loo_signed_shift", "shapley_value"]].values)) * 1.05
        ax.plot([-lim, lim], [-lim, lim], color="gray", linewidth=0.6, linestyle=":")
        ax.axhline(0, color="gray", linewidth=0.5); ax.axvline(0, color="gray", linewidth=0.5)
        ax.set_xlabel("LOO signed shift (hours)"); ax.set_ylabel("Shapley value (hours)")
        ax.set_title(f"{label}\nper-execution ρ median {row.rho_median:.2f} "
                     f"[IQR {row.rho_q1:.2f}–{row.rho_q3:.2f}], {int(row.n_orders)} executions", fontsize=9)
        ax.grid(True, alpha=0.3)
    ax = axes[-1]
    labels = [l for l, _, _ in KPIS]
    ax.boxplot([po[po.kpi == l].rho.values for l in labels], showfliers=False)
    for i, l in enumerate(labels, 1):
        v = po[po.kpi == l].rho.values
        ax.scatter(np.random.default_rng(0).normal(i, 0.05, len(v)), v, s=14, alpha=0.7, color="#e15759")
    ax.set_xticks(range(1, len(labels) + 1))
    ax.set_xticklabels([l.split(" / ")[1] for l in labels], fontsize=8, rotation=15)
    ax.set_ylabel("Spearman's ρ per execution"); ax.set_ylim(-1.05, 1.05)
    ax.set_title("Per-execution rank agreement", fontsize=10); ax.grid(True, axis="y", alpha=0.3)
    plt.tight_layout()
    png = os.path.join(OUT_DIR, "loo_vs_shapley_agreement.png")
    plt.savefig(png, dpi=150, bbox_inches="tight"); plt.close()
    print(f"Saved {png}")


def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    df = load_all(); po = per_order_rho(df); sm = summary(df, po)
    df.to_csv(os.path.join(OUT_DIR, "loo_vs_shapley_agreement.csv"), index=False)
    po.to_csv(os.path.join(OUT_DIR, "loo_vs_shapley_agreement_per_order.csv"), index=False)
    sm.to_csv(os.path.join(OUT_DIR, "loo_vs_shapley_agreement_summary.csv"), index=False)
    print(sm.round(3).to_string(index=False))
    render(df, po, sm)


if __name__ == "__main__":
    main()
