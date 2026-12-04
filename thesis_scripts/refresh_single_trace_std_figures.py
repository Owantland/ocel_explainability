"""Re-collects the three single-trace Shapley showcases (Results Figures 5.10 nodes, 5.11
edges, 5.13 prefix evolution) with dashboard-style +-1 std whiskers, then re-tiles
Figure 5.12 (explanation subgraphs) from the same run.

Differences from refresh_logistics_thesis_figures.py:
  * No cache swapping. Each KPI's Explainer is built with the same kpi_event/graph_dir
    overrides the dashboard uses (dashboard/kpis.py), so the live caches and config.yml
    are never touched.
  * For Logistics/Depart, identifier decoding reads ocel.csv from the Depart graph_structures
    backup (the live folder holds LoadToVehicle's ocel.csv, whose prefix rows differ).
  * The worked examples are pinned to the order_ids and early-prefix depths already in the
    showcase JSONs (orders 1801/1935/959/911; early prefixes 4/4/24/29), so the figures keep
    illustrating the same executions the Results text refers to.
  * Each script seeds `random` (SEED=0) right before explain_trace_shapley(), so the
    permutation sampling is reproducible from now on.

Usage (one KPI per process, to keep memory bounded):
    PYTHONPATH=. python3 thesis_scripts/refresh_single_trace_std_figures.py --kpi payorder
    ... --kpi packagedelivered | depart | loadtovehicle
    PYTHONPATH=. python3 thesis_scripts/refresh_single_trace_std_figures.py --render
"""
import argparse
import json
import os
import subprocess
import sys

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import explainer as exp  # noqa: E402
import loo_shapley_trace_showcase as trace  # noqa: E402
import loo_shapley_edge_trace_showcase as edge  # noqa: E402
import loo_shapley_prefix_evolution_showcase as prefix  # noqa: E402

HETERO = "files/hetero_structures"
KPIS = {
    'payorder': dict(label="Order Management / Orders -> PayOrder", database='order_management',
                     cant=2000, kpi_event='PayOrder', graph_dir=f"{HETERO}/order_management/2000",
                     ocel_csv=None),
    'packagedelivered': dict(label="Order Management / Orders -> PackageDelivered",
                             database='order_management', cant=2000, kpi_event='PackageDelivered',
                             graph_dir=f"{HETERO}/order_management/_packagedelivered_graphs_backup",
                             ocel_csv=None),  # identical to the live order_management/2000 ocel.csv
    'depart': dict(label="Logistics / CustomerOrder -> Depart", database='logistics', cant=1000,
                   kpi_event='Depart', graph_dir=f"{HETERO}/logistics/1000_customerorder_depart_backup",
                   ocel_csv="files/graph_structures/logistics/1000_customerorder_depart_backup/ocel.csv"),
    'loadtovehicle': dict(label="Logistics / CustomerOrder -> LoadToVehicle", database='logistics',
                          cant=1000, kpi_event='LoadToVehicle',
                          graph_dir=f"{HETERO}/logistics/1000_loadtovehicle_backup", ocel_csv=None),
}


def _patch_explainer(k):
    """Make the showcase scripts' exp.Explainer(database, cant) build this KPI's Explainer."""
    original = exp.Explainer

    def factory(database, cant):
        assert (database, cant) == (k['database'], k['cant']), (database, cant)
        e = original(database, cant, kpi_event=k['kpi_event'], graph_dir=k['graph_dir'])
        if k['ocel_csv']:
            e._ocel_df = pd.read_csv(k['ocel_csv'])
        return e

    exp.Explainer = factory


def run_kpi(slug):
    k = KPIS[slug]
    with open(trace.DATA_PATH) as f:
        order_id = json.load(f)[k['label']]['order_id']
    with open(prefix.DATA_PATH) as f:
        early_n_events = json.load(f)[k['label']]['n_events']
    print(f"{slug}: order_id={order_id}, early prefix n_events={early_n_events}")

    _patch_explainer(k)
    # Same order as refresh_logistics_thesis_figures.py: node, then edge, then early prefix.
    trace.collect(k['label'], k['database'], k['cant'], order_id=order_id)
    edge.collect(k['label'], k['database'], k['cant'])
    prefix.collect(k['label'], k['database'], k['cant'], early_n_events)


def render():
    trace.render()
    edge.render()
    prefix.render()
    subprocess.run([sys.executable, "thesis_scripts/loo_shapley_subgraph_showcase.py"], check=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--kpi', choices=sorted(KPIS))
    parser.add_argument('--render', action='store_true')
    args = parser.parse_args()
    if args.kpi:
        run_kpi(args.kpi)
    elif args.render:
        render()
    else:
        raise SystemExit("Pass --kpi <slug> or --render")


if __name__ == '__main__':
    main()
