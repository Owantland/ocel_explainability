"""Retrains the Logistics HomoGNN and k-dim baselines with the HGT's own recipe and refreshes
the baseline-comparison and MAE-by-depth CSVs behind Results Figs. fig:baselines and
fig:depth_summary (results_review.md R5/R6, plan of 2026-11-12).

Why: the deployed Logistics baselines predate the HGT's AdamW promotion (5-6 Aug). They were
trained with Adam at lr 0.01 (Depart) / 0.001 (LoadToVehicle), while the HGT uses AdamW at
0.005 / 0.003. Homo_Reg_Modelling()/KDim_Reg_Modelling() now take the optimizer from
model_params.json (training.py _baseline_optimizer_cls), so a plain retrain uses the HGT's recipe.
The depth CSVs for Logistics were also stale (built 23/26 Jul by baselines.run(), which ignores the
kpi_event/graph_dir overrides). They are rebuilt here for all five KPIs, with a k-dim column.

Parts:
  retrain  Logistics Depart + LoadToVehicle: back up *_homo.* / *_kdim.* to
           Hetero/_pre_baseline_retrain_backup/, retrain both, run compare_to_baselines() into a
           temp dir and install its CSV as validation_1000/model_comparison_<KPI>.csv (old copy
           backed up next to it).
  depth    All five KPIs: write validation_<cant>/mae_by_depth_<task_id>.csv with columns
           depth_bin, HGT, HomoGNN, kdim, Mean, GBT (old copy backed up as *.pre_refresh.csv).

Outcome 2026-11-13: `retrain` failed (MPS memory leak: k-dim reached an 89 GB footprint) and was
abandoned; the deployed baselines were restored and their Adam configuration is disclosed in
Models. Only `depth` produced thesis data. `retrain` also needs training.py's
_baseline_optimizer_cls, which exists only on branch resweep-final-protocol (f4dc3e3), not on main.

HGT checkpoints are never touched. Usage:
  PYTHONPATH=. python3 thesis_scripts/refresh_logistics_baselines.py --part retrain
  PYTHONPATH=. python3 thesis_scripts/refresh_logistics_baselines.py --part depth
"""
import argparse
import gc
import glob
import os
import shutil
import time

import baselines as bl
import explainer as exp
import training as t

H = "files/hetero_structures"
LOGISTICS = [
    ("Depart", f"{H}/logistics/1000_customerorder_depart_backup"),
    ("LoadToVehicle", f"{H}/logistics/1000_loadtovehicle_backup"),
]
ALL_KPIS = [
    ("order_management", 2000, "PayOrder", f"{H}/order_management/2000"),
    ("order_management", 2000, "PackageDelivered", f"{H}/order_management/_packagedelivered_graphs_backup"),
    ("logistics", 1000, "Depart", f"{H}/logistics/1000_customerorder_depart_backup"),
    ("logistics", 1000, "LoadToVehicle", f"{H}/logistics/1000_loadtovehicle_backup"),
    ("cargo_pickup_iot", 2000, "EvaluateTruckExit", f"{H}/cargo_pickup_iot/2000"),
]
BINS = ['1-3', '4-6', '7-9', '10+']


def retrain():
    for kpi, gdir in LOGISTICS:
        m = t.Modelling("logistics", 1000, kpi_event=kpi, graph_dir=gdir)
        print(f"\n=== {m.task_id}: params {m.params}")
        base = m.model_path.replace(".pth", "")
        bdir = os.path.join(os.path.dirname(m.model_path), "_pre_baseline_retrain_backup")
        os.makedirs(bdir, exist_ok=True)
        for f in glob.glob(base + "_homo*") + glob.glob(base + "_kdim*"):
            dst = os.path.join(bdir, os.path.basename(f))
            if not os.path.exists(dst):
                shutil.copy2(f, dst)
                print(f"  backed up {os.path.basename(f)}")
        t0 = time.time(); m.Homo_Reg_Modelling(); print(f"  homo retrained in {time.time()-t0:.0f}s")
        t0 = time.time(); m.KDim_Reg_Modelling(); print(f"  kdim retrained in {time.time()-t0:.0f}s")
        del m; gc.collect()

        e = exp.Explainer("logistics", 1000, kpi_event=kpi, graph_dir=gdir)
        tmp = f"files/explainer_outputs/logistics/validation_1000/_retrain_tmp_{kpi}"
        e.compare_to_baselines(save_dir=tmp)
        dst = f"files/explainer_outputs/logistics/validation_1000/model_comparison_{kpi}.csv"
        bak = dst.replace(".csv", ".pre_retrain.csv")
        if os.path.exists(dst) and not os.path.exists(bak):
            shutil.copy2(dst, bak)
        shutil.copy2(os.path.join(tmp, "model_comparison.csv"), dst)
        print(f"  installed {dst}")
        del e; gc.collect()


def depth():
    for database, cant, kpi, gdir in ALL_KPIS:
        e = exp.Explainer(database, cant, kpi_event=kpi, graph_dir=gdir)
        print(f"\n=== {e.task_id}")
        pt = e.path_dict['pytorch_path']
        hgt_df, _ = bl.hgt_predictions(e)
        homo_df, _ = bl.homo_predictions(e)
        kdim_df, _ = bl.kdim_predictions(e)
        train_df = bl.load_raw_split(f"{pt}/train_graphs_sg.pt", e.kpi_viewpoint)
        test_df = bl.load_raw_split(f"{pt}/test_graphs_sg.pt", e.kpi_viewpoint)
        feat = [c for c in train_df.columns if c not in ('y_h', 'order_id', 'last_event')]
        mean = bl.MeanPredictor(); mean.fit(train_df['y_h'].values)
        gbt = bl.GBTPredictor(); gbt.fit(train_df[feat].values, train_df['y_h'].values)
        y, n_ev = test_df['y_h'].values, test_df['n_events'].values
        res = {
            'HGT': bl.depth_mae(hgt_df.true_h.values, hgt_df.hgt_pred_h.values, hgt_df.n_events.values),
            'HomoGNN': bl.depth_mae(homo_df.true_h.values, homo_df.homo_pred_h.values, homo_df.n_events.values),
            'kdim': bl.depth_mae(kdim_df.true_h.values, kdim_df.kdim_pred_h.values, kdim_df.n_events.values),
            'Mean': bl.depth_mae(y, mean.predict(len(test_df)), n_ev),
            'GBT': bl.depth_mae(y, gbt.predict(test_df[feat].values), n_ev),
        }
        import pandas as pd
        out = pd.DataFrame({'depth_bin': BINS, **{k: [v[b] for b in BINS] for k, v in res.items()}})
        n = pd.cut(n_ev, [0, 3, 6, 9, 10**6], labels=BINS).value_counts().reindex(BINS).values
        out['n_test_prefixes'] = n
        path = f"files/explainer_outputs/{database}/validation_{cant}/mae_by_depth_{e.task_id}.csv"
        bak = path.replace(".csv", ".pre_refresh.csv")
        if os.path.exists(path) and not os.path.exists(bak):
            shutil.copy2(path, bak)
        out.to_csv(path, index=False)
        print(out.round(1).to_string(index=False))
        del e; gc.collect()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--part", required=True, choices=["retrain", "depth"])
    a = ap.parse_args()
    retrain() if a.part == "retrain" else depth()
