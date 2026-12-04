"""Promotes the 4 per-KPI "global" LOO+Shapley aggregate bar charts to thesis figures.

Each chart is a single, full-size, ranked list (not the compact 4-panel-per-dataset
style of loo_shapley_aggregate_showcase.py) of every node identity whose presence
shifted the model's prediction, pooled across n_traces last-event traces for one KPI.
This is the "holistic aggregate view" / "helicopter view" figure set added in response
to deleonis_comment.txt's comment A.

The underlying computation already exists and was already run: explain_aggregate_
shapley() (the thesis's PRIMARY LOO+Shapley method, NOT aggregate_explanation_bars.py's
explain_gnn_primary_aggregate(), which is GNNExplainer-driven and comparison-only --
see loo_shapley_aggregate_showcase.py's docstring for the same warning) already writes
an "aggregate_explanation_bars.png"/".csv" pair per KPI, via loo_shapley_aggregate_
showcase.py's own --collect step, to:
    files/explainer_outputs/<database>/aggregate_shapley_<task_id>/

This script does NOT re-run that (expensive, ~81s/KPI) computation. It only:
  1. Reloads each KPI's already-computed per-label means from its CSV (mean_signed_
     shift column -- std/count aren't used by the plot itself, see
     plot_aggregate_explanation_bars()'s docstring, so a single-value list per label
     reproduces an identical render without needing the raw per-trace values).
  2. Re-renders via plot_aggregate_explanation_bars() -- picking up whatever layout
     fixes are current in explainer.py (e.g. the wider negative-side margin fix that
     resolved a value-label/category-label collision on the widest bar, found when
     these figures were first promoted).
  3. Copies the result into thesis_parts/figures_tables/ (staging) and thesis_parts/
     latex_template/figures/ (what the actual PDF build reads -- these two are NOT
     auto-synced in this repo, confirmed by their pre-existing divergence for other
     figures; both need the file).

2026-11-13: each KPI now gets its own Explainer through the same kpi_event/graph_dir
overrides the dashboard uses (dashboard/kpis.py), so the ">1 std = large shift" bold edge
uses that KPI's own target_std (previously whatever KPI config.yml pointed at, wrong for 2
of the 4). The CSV's std_shift/count are passed through, so each bar carries a +-1 std
whisker across the (up to 3) traces its Shapley value was averaged over, and the title
says "Holistic" (the thesis's name for this final-prefix view; "Global" is reserved for
the all-prefix view).

Usage: python3 promote_aggregate_shapley_global_figures.py
"""
import os
import shutil

import pandas as pd

import explainer as exp

HETERO = "files/hetero_structures"
# (database, cant, kpi_event, graph_dir, source dir, thesis figure name); graph_dir as in dashboard/kpis.py
JOBS = [
    ("order_management", 2000, "PayOrder", f"{HETERO}/order_management/2000",
     "files/explainer_outputs/order_management/aggregate_shapley_TimeFrom_Orders_to_PayOrder",
     "aggregate_shapley_global_om_payorder.png"),
    ("order_management", 2000, "PackageDelivered", f"{HETERO}/order_management/_packagedelivered_graphs_backup",
     "files/explainer_outputs/order_management/aggregate_shapley_TimeFrom_Orders_to_PackageDelivered",
     "aggregate_shapley_global_om_packagedelivered.png"),
    ("logistics", 1000, "Depart", f"{HETERO}/logistics/1000_customerorder_depart_backup",
     "files/explainer_outputs/logistics/aggregate_shapley_TimeFrom_CustomerOrder_to_Depart",
     "aggregate_shapley_global_logistics_depart.png"),
    ("logistics", 1000, "LoadToVehicle", f"{HETERO}/logistics/1000_loadtovehicle_backup",
     "files/explainer_outputs/logistics/aggregate_shapley_TimeFrom_CustomerOrder_to_LoadToVehicle",
     "aggregate_shapley_global_logistics_loadtovehicle.png"),
]

STAGING_DIR = "thesis_parts/figures_tables"
BUILD_DIR = "thesis_parts/latex_template/figures"


def main():
    os.makedirs(STAGING_DIR, exist_ok=True)
    for database, cant, kpi_event, graph_dir, save_dir, out_name in JOBS:
        # Only target_std (the bold-edge threshold) is needed from the Explainer, so the
        # light test-only load suffices; no checkpoint weights are used for rendering.
        e = exp.Explainer(database, cant, kpi_event=kpi_event, graph_dir=graph_dir,
                          test_only=True)

        csv_path = os.path.join(save_dir, "aggregate_explanation_bars.csv")
        df = pd.read_csv(csv_path)
        shifts = {row["label"]: [row["mean_signed_shift"]] for _, row in df.iterrows()}
        stds = dict(zip(df["label"], df["std_shift"]))
        counts = dict(zip(df["label"], df["count"]))
        # Same title wording as explain_aggregate_shapley(): each bar averages at most
        # `count` Shapley values, not all 50 traces of the LOO selection pool.
        max_count = int(df["count"].max())

        tmp_png = os.path.join(save_dir, "aggregate_explanation_bars.png")
        e.plot_aggregate_explanation_bars(
            shifts, tmp_png,
            "Holistic Shapley explanations for remaining time prediction",
            dataset_label=f"{database} / {kpi_event}", top_n=20,
            n_label=f"top-20 picked by LOO over n=50 executions; Shapley on ≤{max_count} "
                    f"executions per label;\nwhiskers = ±1 std across those executions",
            stds=stds, counts=counts,
        )

        staging_path = os.path.join(STAGING_DIR, out_name)
        build_path = os.path.join(BUILD_DIR, out_name)
        shutil.copy(tmp_png, staging_path)
        shutil.copy(tmp_png, build_path)
        print(f"Regenerated and promoted {out_name}")
        print(f"  -> {staging_path}")
        print(f"  -> {build_path}")


if __name__ == "__main__":
    main()
