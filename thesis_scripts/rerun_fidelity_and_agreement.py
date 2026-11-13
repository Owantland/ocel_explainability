"""Re-runs the two method-validation experiments behind Results Figs. fig:loo_comparison and
fig:loo_shapley_comp, per KPI (results_review.md R1-R3, 2026-11-12):

  fidelity   Explainer.validate_fidelity_comparison(n_traces=50, top_k=10): LOO vs
             GNNExplainer at EQUAL explanation size (top-10 non-viewpoint nodes + viewpoint +
             induced arcs for both). Writes
             <explainer_path>/fidelity_validation/fidelity_validation_paired_<task_id>.csv.
  agreement  Explainer.compare_loo_vs_shapley(order_id, top_k=10, n_samples=100) on the first
             --n-orders last-event test executions. Writes one CSV per order to
             <explainer_path>/shapley/<task_id>/loo_vs_shapley_<order_id>.csv, so KPIs of the
             same database no longer share a folder (R2), and enough orders for a per-order
             rank correlation (R3).

Read-only with respect to checkpoints and graph caches: loads each KPI with
Explainer(test_only=True, kpi_event=..., graph_dir=...), so config.yml and the live graph cache
are never swapped. Render the figures afterwards with fidelity_comparison_summary.py and
loo_vs_shapley_agreement.py.

Usage:
  PYTHONPATH=. python3 thesis_scripts/rerun_fidelity_and_agreement.py --kpi payorder --part fidelity
  PYTHONPATH=. python3 thesis_scripts/rerun_fidelity_and_agreement.py --kpi depart --part agreement --n-orders 20
"""
import argparse
import os
import time

import explainer as exp

H = "files/hetero_structures"
KPIS = {
    "payorder":      ("order_management", 2000, "PayOrder",      f"{H}/order_management/2000"),
    "depart":        ("logistics",        1000, "Depart",        f"{H}/logistics/1000_customerorder_depart_backup"),
    "loadtovehicle": ("logistics",        1000, "LoadToVehicle", f"{H}/logistics/1000_loadtovehicle_backup"),
}


def load(kpi):
    database, cant, kpi_event, graph_dir = KPIS[kpi]
    return exp.Explainer(database, cant, kpi_event=kpi_event, graph_dir=graph_dir, test_only=True)


def last_event_order_ids(e):
    vp = e.kpi_viewpoint
    return [int(g[vp]['id'][0].item()) for g in e.test_data if g[vp]['last_event'][0].item()]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--kpi", required=True, choices=sorted(KPIS))
    ap.add_argument("--part", required=True, choices=["fidelity", "agreement"])
    ap.add_argument("--n-orders", type=int, default=20)
    ap.add_argument("--n-traces", type=int, default=50)
    args = ap.parse_args()

    e = load(args.kpi)
    print(f"Loaded {e.task_id} ({len(e.test_data)} test prefixes)")
    t0 = time.time()

    if args.part == "fidelity":
        e.validate_fidelity_comparison(n_traces=args.n_traces, top_k=10)
    else:
        out = os.path.join(e.path_dict['explainer_path'], "shapley", e.task_id)
        os.makedirs(out, exist_ok=True)
        for oid in last_event_order_ids(e)[:args.n_orders]:
            if os.path.exists(os.path.join(out, f"loo_vs_shapley_{oid}.csv")):
                print(f"  order {oid}: already done, skipping")
                continue
            t = time.time()
            e.compare_loo_vs_shapley(oid, top_k=10, n_samples=100, save_dir=out)
            print(f"  order {oid}: {time.time() - t:.0f}s")

    print(f"Done in {time.time() - t0:.0f}s")


if __name__ == "__main__":
    main()
