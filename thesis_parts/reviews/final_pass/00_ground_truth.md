# Ground truth — the accepted state of the project

**Purpose.** The reference that every chapter review in this folder checks against. It records what
the deployed (accepted) models are, where each headline number comes from, and whether each figure in
the thesis was generated from those models.

**Review target:** commit `8628549` (branch `thesis-results-review-fixes`), 2026-11-13. Everything here
was read or recomputed read-only. The only compute was inference and the Mean/GBT fit of
`compare_to_baselines()` for PackageDelivered, written to the session scratchpad (see §3). Nothing was
retrained. The PackageDelivered HGT and HomoGNN cells are near-equal by coincidence: the old row was
scored on PayOrder's test set (§3).

**Accepted state.** These are the deployed checkpoints de Leoni approved. The Logistics baselines are
the pre-AdamW ones, and Models discloses that. The re-sweep (`f4dc3e3`, branch
`resweep-final-protocol`) is optional and is not reflected here.

---

## 1. Deployed models

Source: `files/models/<db>/<cant>/Hetero/`, which holds `model_params.json`, the `*.pth` checkpoints
and `*_training_log.csv`. Architecture was read from the state-dict shapes.

| KPI | HGT checkpoint (mtime) | hidden / layers / heads | lr / wd / optimizer | Training log: epochs, best epoch, best val MAE (z) |
|---|---|---|---|---|
| OM PayOrder | 2026-07-19 05:38 | 64 / 2 / 2 ✓ shapes | 1e-3 / 0 / Adam | 5, **1**, 0.4513 |
| OM PackageDelivered | 2026-07-07 03:50 | 64 / 2 / 2 ✓ | 1e-3 / 0 / Adam | 12, 2, 0.7371 |
| Logistics Depart | 2026-08-05 06:56 | 16 / 3 / 2 ✓ | 5e-3 / 1e-5 / AdamW | 15, 5, 0.6409 |
| Logistics LoadToVehicle | 2026-08-06 23:51 | 48 / 4 / 2 ✓ | 3e-3 / 1e-5 / AdamW | 11, **1**, 0.6435 |
| CargoPickup EvaluateTruckExit | 2026-10-13 20:25 | 24 / 2 / 2 ✓ | 1e-3 / 1e-5 / Adam | 23, 19, 0.2476 |

Best epoch + patience = logged epochs for every KPI (patience 4 for OM and Cargo, 10 for Logistics), so
the budgets in `tab:final_hyperparameters` are confirmed. **Two** deployed HGTs are epoch-1 checkpoints:
PayOrder, which Results discloses, and LoadToVehicle, which Results does not.

**Baselines.** Hidden size and layer count match the HGT in every case; this was checked on the
Logistics checkpoint shapes.

| KPI | HomoGNN: mtime, lr, epochs, best epoch | k-dim: mtime, lr, epochs, best epoch |
|---|---|---|
| PayOrder | 07-11, 1e-3, 8, 4 | 08-01, 1e-3, 7, 3 |
| PackageDelivered | 07-07, 1e-3, 18, 8 | 08-01, 1e-3, 7, 3 |
| Depart | 07-10, **1e-2**, 11, 1 | 08-01, **1e-2**, 12, 2 |
| LoadToVehicle | 07-26, 1e-3, 11, 1 | 08-01, 1e-3, 11, 1 |
| CargoPickup | 10-13, 1e-3, 11, 7 | 10-13, 1e-3, 10, 6 |

The failed retrain of 2026-11-13 left no trace in the deployed set. Depart's homo checkpoint was
restored from `Hetero/_pre_baseline_retrain_backup/`, and the failed one is parked in
`Hetero/_failed_retrain_2026-11-13/`.

---

## 2. Headline test metrics (all prefixes)

Source of the thesis figure: `thesis_parts/figures_tables/combined_baseline_comparison.csv` (10-14),
built by `combined_baseline_comparison.py` from:

| KPI | Source CSV (mtime) | Newer than its checkpoints? |
|---|---|---|
| PayOrder | `order_management/validation_2000/model_comparison.csv` (10-13) | ✓ |
| PackageDelivered | `…/model_comparison_PackageDelivered.csv` (08-01) | ✓ by date, **but scored on PayOrder's test set (§3)** |
| Depart | `logistics/validation_1000/model_comparison_Depart.csv` (08-07) | ✓ |
| LoadToVehicle | `…/model_comparison_LoadToVehicle.csv` (08-07) | ✓ |
| CargoPickup | `cargo_pickup_iot/validation_2000/model_comparison.csv` (10-13) | ✓ |

`model_comparison_PayOrder.csv` (07-07) predates the deployed PayOrder HGT (07-19) and is **not** used
by the figure. It should not be cited.

**Independent cross-check.** The per-depth MAEs rebuilt on 11-13 from the deployed checkpoints
(`mae_by_depth_<task>.csv`, script `refresh_logistics_baselines.py --part depth`) were weighted by
prefix count and compared with the table:

| KPI | HGT | HomoGNN | k-dim | Mean | GBT |
|---|---|---|---|---|---|
| PayOrder | 167.2 = 167.2 | 157.6 = 157.6 | 170.4 = 170.4 | 163.2 = 163.2 | 170.2 = 170.2 |
| PackageDelivered | **194.9 vs 196.8** | **196.3 vs 196.0** | **245.3 vs 167.5** | **248.9 vs 163.2** | **224.5 vs 168.8** |
| Depart | 112.0 = 112.0 | 112.7 = 112.7 | 120.4 = 120.4 | 141.3 = 141.3 | 125.1 = 125.1 |
| LoadToVehicle | 115.0 = 115.0 | 123.9 = 123.9 | 118.4 = 118.4 | 140.4 = 140.4 | 126.8 = 126.8 |
| CargoPickup | 13.3 = 13.3 | 28.7 = 28.7 | 58.3 = 58.3 | 86.0 = 86.0 | 24.1 = 24.1 |

Each cell reads depth-weighted vs table, in hours.

---

## 3. CRITICAL — the published PackageDelivered row was scored on PayOrder's test set

**The whole row is invalid, not only three models.**
- **Mean, GBT, k-dim.** In `model_comparison_PackageDelivered.csv` (08-01), the Mean-predictor row is
  identical to PayOrder's to 8 decimals (163.230179…). The GBT row equals the old PayOrder GBT row.
- **HGT and HomoGNN too.** Their test-target std, implied by RMSE and R² (std = RMSE/√(1−R²)), is
  **221.6 h, which is exactly PayOrder's test std**. The genuine PackageDelivered test split has a std
  of 378.9 h (2,964 prefixes). So the PackageDelivered checkpoints were scored against PayOrder's test
  graphs and labels, the live default cache at the time. This is the same class of bug as the
  earlier KPI-overwrite issue.
- **Not reproducible.** The July PackageDelivered cache no longer exists. The current cache
  `_packagedelivered_graphs_backup/` was rebuilt on 10-30 and is the one used by the depth figure,
  the global all-prefix analysis, the counterfactual examples and the dashboard.

**Recomputed row.** `Explainer('order_management', 2000, kpi_event='PackageDelivered',
graph_dir='…/_packagedelivered_graphs_backup').compare_to_baselines()` uses the deployed checkpoints
(inference only) plus a fresh Mean/GBT fit, at peak RSS 3.8 GB. Output:
`/private/tmp/claude-501/-Users-owantland-Documents-UPD-thesis-ocel-explainability/88b00557-7d9c-47c7-b7cf-16a01bf7d3a1/scratchpad/pd_compare/model_comparison.csv`.

| Model | MAE (95 % CI) | RMSE | R² | old (invalid) MAE / RMSE / R² |
|---|---|---|---|---|
| HGT | 194.9 (183.5–206.5) | 373.9 | 0.027 | 196.8 / 272.9 / −0.517 |
| HomoGNN | 196.3 (184.7–207.7) | 374.5 | 0.023 | 196.0 / 273.6 / −0.525 |
| k-dim | 245.3 (233.9–256.2) | 396.1 | −0.093 | 167.5 / 249.7 / −0.270 |
| Mean | 248.9 (236.9–260.8) | 411.5 | −0.179 | 163.2 / 238.2 / −0.155 |
| GBT | 224.5 (212.9–236.1) | 393.1 | −0.076 | 168.8 / 247.5 / −0.248 |

Every MAE matches the depth CSV rebuilt on 11-13 (weighted) to 0.1 h. Ranking: HGT ≈ HomoGNN
(overlapping CIs) < GBT < k-dim ≈ Mean.

**Consequences.**
- **Results l.81:** "on PackageDelivered it [Mean] is the best of the five models" is false; it is the
  worst.
- **Results l.82 and Conclusion l.9:** "k-dim … the best graph-based model on PackageDelivered" is
  false; it is the worst graph model.
- **Results l.83:** "170–222 hours for the other KPIs" becomes 170–379. "0.52 for CargoPickup_IoT
  against 0.65–0.89" also falls: PackageDelivered's normalized MAE is **0.51**, so CargoPickup's
  normalized error is comparable to PackageDelivered's and below PayOrder and Logistics (0.65–0.75).
- **Results l.93** ("HGT at or below k-dim in every bin") is correct and currently contradicts l.82.
- **Other places using the old numbers:**
  - `results_review.md` minor #25 ("196.8/221.6 = 0.89 ✓");
  - `docs/.../CARGOPICKUP_IOT_MAE_ANALYSIS.md`;
  - memory note `project_training_vs_hoeg_status` ("k-dim beats HGT on order_management").

---

## 4. Other numbers checked at source

| Number (where) | Source | Status |
|---|---|---|
| Train/val/test MAE 133.9/99.1/167.1 (PayOrder), 104.2/107.2/112.0 (Depart) | corrected `diagnose_train_val_gap.py` (results_review R4) | ✓ |
| Fidelity LOO vs GNNExplainer, 3 KPIs | `thesis_parts/figures_tables/fidelity_comparison_summary.csv` (11-12) | ✓ |
| LOO–Shapley ρ, 3 KPIs × 20 executions | `loo_vs_shapley_agreement_summary.csv`, `_per_order.csv` (11-12) | ✓ |
| Depart execution 871 example | `files/explainer_outputs/logistics/shapley/TimeFrom_CustomerOrder_to_Depart/loo_vs_shapley_871.csv` | ✓ |
| Depth bins, 5 KPIs | `mae_by_depth_<task>.csv` (11-13), `mae_by_depth_summary.csv` | ✓ |
| Global top-10 bars (Results l.230–233) | `thesis_parts/figures_tables/global_shapley_top10/*.csv` | ✓ all 14 values |
| Prefix counts 554/421/3109/3077/402 | `files/explainer_outputs/global_shapley_methods_table.csv` | ✓ |
| `tab:global_stability` and its ranges (l.261) | `files/explainer_outputs/global_shapley_sample_stability/summary.csv` | ✓ |
| `tab:faileddelivery_check`, l.266–291 | `files/explainer_outputs/order_management/faileddelivery_check/` (REPORT.md, 1_2, 2_2, 2_3, 2_1) | ✓, except "median 160 h into the order" (no saved output) |
| Order 1801: char. 0.565, Fid⁻ 80.0, pred 125.8, 35.5 % / 2.4 % | results_review verification + metrics table | ✓ |
| Counterfactual 1826, 31.4 h, candidates table | `cf_showcase_candidates_table.png` | ✓ |
| CargoPickup std 101.6 / 72.2 / 25.7 and normalized MAE 0.52 | CARGOPICKUP_IOT_MAE_ANALYSIS (results_review) | ✓ (not re-derived) |

---

## 5. Figure provenance (35 `\includegraphics` in Results)

"Copy" compares `latex_template/figures/X.png` with `thesis_parts/figures_tables/X.png`. "Source
date" is the date the figure was generated from data.

| Line | Figure | Source date | Inputs vs checkpoints | Copy | Status |
|---|---|---|---|---|---|
| 14 | hyperparameter_sweep_summary | 07-26 | sweep DBs (restored originals) | identical | current; describes the sweep, not the deployed models (text says so) |
| 27 | depart_ablation | 07-31 | sweep DB | identical | current, same caveat |
| 34 | loadtovehicle_ablation | 08-11 | sweep DB | identical | current, same caveat |
| 46 | training_curves_order_management | 08-07 | PayOrder HGT 07-19, homo 07-11 | identical | current |
| 59 | training_curves_logistics | 08-07 | Depart HGT 08-05, homo 07-10 | identical | current |
| 73 | combined_baseline_comparison_table | 10-14 | §2 | identical | **WRONG: the whole PackageDelivered row (§3)** |
| 87 | mae_by_depth_summary | 11-13 | deployed, all 5 | identical | current |
| 106 | fidelity_comparison_summary | 11-12 | deployed | identical | current |
| 115 | loo_vs_shapley_agreement | 11-12 | deployed | identical | current |
| 124 | loo_shapley_trace_showcase | 08-07 | after Depart/LTV retrains | identical | current |
| 131 | loo_shapley_edge_trace_showcase | 08-07 | " | identical | current |
| 143 | single_subgraph | 08-07 | " | identical | current |
| 152 | prefix_evolution | 08-07 | " | identical | current |
| 161 | loo_shapley_aggregate_showcase | 08-07 | " | identical | current |
| 172–193 | aggregate_shapley_global_{om×2, logistics×2} | 11-09 (bars 07-26 / 08-07) | bar CSVs newer than each checkpoint | identical | current |
| 208–225 | top10_grid_* (6) | 11-11 | global all-prefix runs (Oct–Nov) | identical | current |
| 298, 305 | gradient_shapley_comparison_{ixg, ig} | 07-26 | PayOrder only (order 1801), HGT 07-19 | identical | current |
| 314, 321 | feature_attribution_aggregate_* (2) | 07-26 | PayOrder only | identical | current |
| 331 | cf_showcase_union_graph | 11-02 → cropped 11-12 | PayOrder | cropped copy | current |
| 338–365 | cf_showcase_{dissimilarity, candidates, viewpoint_diff, event_type_diff} | figures_tables 10-30, LaTeX 08-13 | PayOrder | LaTeX copy = older, cropped | content checked for the candidates table: identical except 0.515 vs 0.516 (rounding). **Minor:** re-promote the 10-30 versions (cropped) so the LaTeX and staging copies agree |
| 373, 382 | explanation_quality_showcase_{graphs, metrics_table} | 07-31 / 08-13 | PayOrder | LaTeX newer (cropped 11-12) | current |

**Summary.** 34 of 35 figures were generated from the accepted models. One figure is wrong
(`combined_baseline_comparison_table`, the PackageDelivered row). No figure has unknown provenance.

---

## 6. Tables

| Table | Chapter | Origin | Status |
|---|---|---|---|
| `tab:final_hyperparameters` | Models | manual | ✓ matches `model_params.json`, the checkpoint shapes and the training logs (§1) |
| Dataset/event-count table | Models | manual | ✓ per models_review (counts exact); M3/M4 dismissed by you |
| Metrics/notation tables | Models / Preliminaries | manual | not numeric |
| Method comparison table | Related Works | manual (literature) | see 03_related_works.md |
| `tab:global_stability` | Results | `global_shapley_sample_stability/summary.csv` | ✓ |
| `tab:faileddelivery_check` | Results | `faileddelivery_check/` CSVs | ✓ |
