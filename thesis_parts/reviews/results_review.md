# Review — Chapter 5, Results

**File reviewed:** `thesis_parts/latex_template/chapters/results.tex`, working copy as of 2026-11-12 (297
lines). Line numbers refer to that file. **Nothing in the thesis was changed.**

Each claim was checked three ways:
1. **Against the data and code behind each figure.** For each of the 31 `\includegraphics`, the
   generating script in `thesis_scripts/` was traced to its input CSV, JSON or checkpoint. The numbers
   were recomputed read-only from those inputs, and the input dates were compared with the deployed
   checkpoints.
2. **Against the other chapters:** Models (after the 2026-11-12 fixes), Preliminaries, Conclusion,
   Introduction and Abstract.
3. **Against `references.bib`.**

**Status markers:** ✗ open, ◐ partly resolved, ✅ resolved.

> **Plan change, 2026-11-12 (evening).** The thesis is due on 16 Nov, and de Leoni has approved the
> current model results. The **deployed checkpoints are final**, and the re-sweep is an optional
> extra. Every **[RS]** item is now fixed against the current checkpoints instead of waiting.
> CargoPickup's `model_params.json` and the sweep DBs were restored from `_pre_resweep_backup`, and the
> re-sweep outputs are parked in `logs/resweep_2026-11/parked/`.

**[RS] marks findings the re-sweep will overwrite.** The re-sweep (`f4dc3e3`, crashed on 12 Nov,
four KPIs still to go) retrains every checkpoint, so every model-dependent figure and number has to be
regenerated afterwards anyway. Findings **without** [RS] are errors in the text or the method that
would survive a regeneration, and are worth fixing now.

## Summary

| Group | Count | Open |
|---|---|---|
| Major (R1–R10) | 10 | 0 |
| Minor (1–26) | 26 | 26 |
| Missing citations | 3 | 3 |

**Most of what this chapter checks is reproducible.** The baseline table, the CargoPickup scale
analysis, the fidelity and characterization values, the Spearman ρ and p values, the BringToLoadingBay
means, the learning-curve epochs, the counterfactual candidate table and the order-1801 metrics all
match their source data exactly. The problems fall into four groups:
- **One unit bug.** The train/val/test MAEs in l.51 and l.65 include the target mean (R4).
- **A confounded method comparison.** LOO and GNNExplainer are compared at different explanation sizes
  (R1). The "Logistics" numbers mix two KPIs (R2), and the agreement test's sample size is misstated
  (R3).
- **Text written before the k-dim baseline and the AdamW retrain.** The baseline ranking (R5) and the
  depth analysis (R6) no longer match the figures and data they cite.
- **Scope mismatches with other chapters.** The aggregate view does not match Models §4.3.1 (R7).
  CargoPickup is missing from every explainability result (R8). The counterfactual band does not match
  Models §4.3.3 (R10).

| Item | Lines | Topic | [RS] | Status |
|---|---|---|---|---|
| R1 | 107–111 | LOO vs GNNExplainer compared at unequal explanation sizes (10 nodes + 15 edges vs 5 nodes) | re-run 2026-11-12 | ✓ |
| R2 | 107–120 | "Logistics" fidelity numbers are LoadToVehicle; the LOO–Shapley agreement is Depart | re-run 2026-11-12 | ✓ |
| R3 | 120 | "each over 50 sampled orders" is really 5 orders × 10 elements; the p-values assume independence | re-run 2026-11-12 | ✓ |
| R4 | 51, 65 | Train/val/test MAEs are inflated by the target mean (a script bug) | — | ✅ |
| R5 | 81–82 | Baseline ranking predates the k-dim column; the LoadToVehicle CIs do not overlap | partly | ✅ |
| R6 | 88–93 | Depth figure's Logistics series are from pre-AdamW checkpoints | refreshed 2026-11-13 | ✓ |
| R7 | 159–198 | Aggregate/global view ≠ Models §4.3.1 (all prefixes, flat + normalized); "hundreds of predictions" | — | ✅ |
| R8 | 100–297 | CargoPickup is absent from all explainability results; Conclusion says "four" models after "five KPIs" | — | ✅ |
| R9 | 11–41 | Sweep section: deployed ≠ winners (Models M1), "four KPIs", ablation = same grid, a 0.001 "difference" | — | ✅ |
| R10 | 255–257 | Counterfactual condition described as "lower than the query", not Models' Q₁ band; the union graph is unused | — | ✅ |

---

## Major findings

### R1. LOO vs GNNExplainer are compared at unequal explanation sizes (l.107–111). ✓ (resolved 2026-11-12)

**What the text says.** l.111: "LOO outperformed GNNExplainer on characterization across both
datasets … The reverse holds for node sparsity, where GNNExplainer's more selective masks score higher
… Overall, LOO's exhaustive search identifies a more impactful, but proportionally larger, set of
important elements."

**What the code does.** The two methods are not given explanations of the same size.
- **LOO:** `validate_fidelity_comparison()` (`explainer.py:4617–4619`) evaluates it with
  `node_top_k=10, edge_top_k=15`.
- **GNNExplainer:** the same function (`explainer.py:4629–4636`) evaluates it with `top_k=5` nodes and
  only the edges induced between them. The script calls it with `top_k=5`
  (`refresh_logistics_thesis_figures.py:77`).
- **The sparsity panel is no better.** It reads LOO sparsity from `aggregate_metrics.csv` (10 nodes,
  `explainer.py:1423`) and GNNExplainer sparsity from `aggregate_gnnprimary_metrics.csv` (5 nodes,
  `explain_gnn_primary_aggregate(top_k=5)`). It is also drawn from a different set of traces than
  the characterization panel (`fidelity_comparison_summary.py:13–19`).

**Consequences:**
- **The sparsity gap is set by the configuration, not by the method.** Half as many nodes means higher
  sparsity by construction, so "GNNExplainer's more selective masks" is not what is being measured.
- **The characterization gap is confounded too.** A larger explanation raises Fidelity⁺ (more is
  removed) and lowers Fidelity⁻ (more is kept). LOO's advantage (0.815 vs 0.685; 0.975 vs 0.757) may be
  partly or wholly an effect of size.
- **This undermines the chapter's stated justification** for demoting GNNExplainer.

**The numbers themselves reproduce** from `fidelity_validation_paired.csv` and the two aggregate CSVs.
OM: 0.815 / 0.685 / 0.645 / 0.807, n = 47. Logistics: 0.975 / 0.757 / 0.868 / 0.929, n = 50.

**Fix (preferred).** Re-run `validate_fidelity_comparison()` with both methods at the same size: top-10
nodes plus the viewpoint for both, and either both on induced edges or both on top-15 edges. Read
sparsity from that paired run, not from the two aggregate CSVs. Then rewrite l.111 from the new numbers.

**Fix (if it is not re-run).** Disclose the asymmetry and drop the sparsity interpretation:
```latex
Note that the two explanations are not of equal size: LOO's explanation contains the ten highest-ranked nodes and fifteen highest-ranked arcs, whereas GNNExplainer's contains its five highest-ranked nodes and the arcs between them. GNNExplainer's higher sparsity is therefore a direct consequence of this configuration rather than of a more selective mask, and part of LOO's characterization advantage may likewise stem from its larger explanation.
```

### R2. "Logistics" means two different KPIs (l.107–120). ✓ (resolved 2026-11-12) (PLAUSIBLE, strong evidence)

**What the text says.** "Logistics LOO 0.975 vs. GNNExplainer 0.757 …" (l.111) and "Logistics reported
a value of 0.83" (l.120), as if both described one model.

**What the data shows:**
- **The fidelity outputs are not labelled by KPI.** `refresh_logistics_thesis_figures.py:42–45,62–77`
  runs `explain_gnn_primary_aggregate()` and `validate_fidelity_comparison()` for **Depart, then
  LoadToVehicle**. Both runs write to the same unsuffixed paths:
  - `files/explainer_outputs/logistics/fidelity_validation/fidelity_validation_paired.csv`
  - `.../aggregate/aggregate_metrics.csv`
  - `.../aggregate_gnnprimary/aggregate_gnnprimary_metrics.csv`
- **Only one run survives.** The on-disk files carry a single timestamp each (7 Aug, 09:55 / 10:40 /
  10:46), so the second run, **LoadToVehicle**, overwrote Depart.
- **The LOO–Shapley agreement data is Depart.** The script restricts it to Depart (l.79,
  `LOO_VS_SHAPLEY_DEPART_ORDERS`).
- **Fig. `fig:loo_comparison` therefore shows LoadToVehicle, and Fig. `fig:loo_shapley_comp` shows
  Depart.** The text calls both "Logistics".

**Fix:**
- Name the KPI in both captions and in the text: "Logistics (CustomerOrder $\to$ LoadToVehicle)" and
  "Logistics (CustomerOrder $\to$ Depart)".
- Better: write the fidelity outputs to KPI-suffixed paths, as `model_comparison_<KPI>.csv` already
  is, and run both figures on the same KPI.
- The OM side is PayOrder in both figures (config default) ✓.

### R3. The LOO–Shapley agreement is 5 orders, not 50 (l.120). ✓ (resolved 2026-11-12)

**What the text says.** "Order Management reported a Spearman's ρ value of 0.92 (p=2.8e-21), and
Logistics reported a value of 0.83 (p=1.7e-13), each over 50 sampled orders."

**What the data shows** (`thesis_parts/figures_tables/loo_vs_shapley_agreement.csv`):
- **Each dataset has 50 rows, but they come from 5 orders.** OM uses orders from
  `files/explainer_outputs/order_management/shapley/` and Logistics uses 863, 864, 867, 870 and 874.
  Each order contributes its top-10 elements.
- **ρ and p reproduce exactly** (0.921 / 2.8e-21 and 0.825 / 1.7e-13). But they treat 50 pooled
  points as independent, while 10 of them share each order's baseline and scale. Pooling across orders
  also inflates ρ, because large-shift orders dominate both axes. The p-values are therefore far too
  small.
- **BringToLoadingBay.** The means reproduce: (−17.3 h LOO, −31.3 h Shapley over 7 occurrences). But
  those 7 occurrences span 5 orders, and the gap comes almost entirely from **one** row: order 864,
  with −118.8 h vs −217.1 h. The other six rows differ by 1 h or less. The redundancy argument holds for
  that order, but "across the 7 instances" makes it sound general.

**Fix:**
```latex
… Order Management reported a Spearman's $\rho$ of 0.92 and Logistics (CustomerOrder $\to$ Depart) a value of 0.83, each computed over the ten highest-ranked elements of five sampled executions (50 element pairs per dataset). Because the pairs within an execution are not independent, the associated p-values ($2.8\times10^{-21}$ and $1.7\times10^{-13}$) overstate the evidence and should be read as descriptive; the per-execution rank correlations are reported in … .
```
- Better: report the median per-order ρ, or ρ over a larger number of orders.
- Reword the BringToLoadingBay sentence to say the gap is driven by order 864, where the event recurs.

### R4. The train/val/test MAEs include the target mean (l.51, l.65). ✅

> **Resolved 2026-11-12:**
> - l.51 now says 133.9 / 99.1 / 167.1 h, and l.65 says 104.2 / 107.2 / 112.0 h.
> - l.52 adds that the model beats the mean predictor on both train and validation.
> - `diagnose_train_val_gap.py` `denorm_hours` no longer adds the mean.
> - Both archived docs carry a correction note.
> - [RS]: re-run the fixed script after the retrain.

**What the text says:**
- **PayOrder (l.51):** "train MAE (388.0 hours) is genuinely higher than validation MAE (353.2 hours),
  with test MAE the worst of the three (421.2 hours)".
- **Depart (l.65):** "Train, validation and test MAE are all within about 8 hours of each other
  (432.1h/435.1h/439.9h)".

**What the code does.** `thesis_scripts/diagnose_train_val_gap.py:18–19` converts an MAE to hours with
```python
def denorm_hours(v, mean, std):
    return (v * std + mean) / 3600.0
```
That is the de-normalization for a *value*. An *error* only scales by the standard deviation, so every
reported MAE is shifted up by the target mean: 254.1 h for PayOrder and 327.9 h for Depart (from each
`_norm.json`).

**Corrected values** (subtract the mean):

| KPI | Train | Val | Test | Check |
|---|---|---|---|---|
| PayOrder | **133.9 h** | **99.1 h** | **167.1 h** | test = HGT all-prefix MAE 167.2 h in `combined_baseline_comparison.csv` ✓ |
| Depart | **104.2 h** | **107.2 h** | **112.0 h** | test = HGT all-prefix MAE 112.0 h ✓ |

**The conclusions survive.** A constant offset preserves the ordering: PayOrder is still train > val <
test, and Depart's three values are still within about 8 h of each other. The corrected numbers are
actually more persuasive. The PayOrder model beats the constant mean predictor on both train (133.9 vs
158.1 h) and validation (99.1 vs 105.7 h), which l.52 can now say directly.

**Fix:**
- At l.51, use 133.9 / 99.1 / 167.1 h. At l.65, use 104.2 / 107.2 / 112.0 h.
- Fix `denorm_hours` (drop `+ mean`).
- Correct the same numbers in `docs/archive/PAYORDER_TRAIN_VAL_GAP_INVESTIGATION.md` and
  `DE_LEONI_PREDICTIVE_MODEL_VERIFICATION.md`.
- [RS]: after the retrain, re-run the fixed script.

### R5. The baseline discussion predates the k-dim column (l.81–82). ✅ (numbers still [RS])

> **Resolved 2026-11-12:**
> - l.81–82 are replaced by the suggested five-model ranking, including the k-dim sentence and the
>   non-overlapping LoadToVehicle CIs.
> - Conclusion l.9 now says the CIs overlap on three of the four KPIs, with a clear HGT advantage only
>   on LoadToVehicle, and that k-dim is best on PackageDelivered.
> - [RS]: re-check every number after the retrain.

**The figure has five models** (HGT, HomoGNN, k-dim GNN, Mean, GBT;
`combined_baseline_comparison.py:89`). l.81–82 were written for four. Checked against
`thesis_parts/figures_tables/combined_baseline_comparison.csv` (all-prefix test MAE, hours):

| KPI | HGT | Homo | k-dim | Mean | GBT |
|---|---|---|---|---|---|
| PayOrder | 167.2 | **157.6** | 170.4 | 163.2 | 170.2 |
| PackageDelivered | 196.8 | 196.0 | 167.5 | **163.2** | 168.8 |
| Depart | **112.0** | 112.7 | 120.4 | 141.3 | 125.1 |
| LoadToVehicle | **115.0** | 123.9 | 118.4 | 140.4 | 126.8 |
| CargoPickup | **13.3** | 28.7 | 58.3 | 86.0 | 24.1 |

**Claims that are now false:**
- **"its MAE of 86.0 hours is more than three times any other model's":** k-dim is 58.3 h (×1.5).
- **"[GBT] is the single worst-performing model on PayOrder":** k-dim is 170.4 vs GBT 170.2, a tie.
- **"the second-best (behind only the mean predictor) on PackageDelivered":** k-dim is second
  (167.5); GBT is third.
- **"it is in fact the single best-performing model of the four on … PackageDelivered":** there are
  now five models (the mean is still best ✓).
- **"for Order Management and Logistics, neither model can be identified as truly better … overlapping
  estimate ranges" (l.82):** false for **LoadToVehicle**. HGT is 115.0 [113.2, 116.9] and HomoGNN is
  123.9 [122.1, 125.9], so the CIs do not overlap and HGT is clearly better. Conclusion l.9 repeats the
  claim ("overlapping confidence intervals across those four KPIs").

**Never discussed:** the k-dim results themselves.
- On PackageDelivered, k-dim **clearly beats HGT**: 167.5 [159.9, 174.6] vs 196.8 [189.2, 204.2].
- It is the worst graph model on CargoPickup (58.3 h).
- These are the comparison that Related Works l.57 and Models §4.2.4 promise.

**Fix.** Replace l.81–82 with a ranking that includes k-dim, and add a k-dim sentence:
```latex
As expected, the mean predictor is the worst model on the two Logistics KPIs and on CargoPickup\_IoT, where its MAE of 86.0 hours is about 1.5 times that of the next-worst model, the k-dimensional GNN (58.3 hours). On the two Order Management KPIs, however, it is competitive: on PayOrder it is beaten only by the homogeneous GNN, and on PackageDelivered it is the best of the five models. GBT is likewise inconsistent across KPIs, ranging from tied-worst on PayOrder to second-best on CargoPickup\_IoT, behind only the heterogeneous model.

Comparing the graph-based models, the heterogeneous and homogeneous models are statistically indistinguishable on PayOrder, PackageDelivered and Depart, whose confidence intervals overlap, while on LoadToVehicle the heterogeneous model is clearly better (115.0 versus 123.9 hours, non-overlapping intervals). Smit et al.'s k-dimensional GNN \cite{smit2024} is the best graph-based model on PackageDelivered (167.5 versus 196.8 hours for the HGT), but trails the HGT on both Logistics KPIs and is the weakest graph-based model on CargoPickup\_IoT. No single graph architecture therefore dominates, echoing the results obtained in previous works. CargoPickup\_IoT is a clear exception: there, the heterogeneous model's error (13.3 hours) is less than half the homogeneous model's (28.7 hours).
```
- Update Conclusion l.9 to match ("…on three of the four Order Management and Logistics KPIs").
- [RS]: re-check every number after the retrain. The structure of the paragraph stays.

### R6. The depth figure's Logistics series are pre-AdamW (l.88–93). ✓ (resolved 2026-11-13)

**What the data shows:**
- `mae_by_depth_summary.py` reads `mae_by_depth_TimeFrom_CustomerOrder_to_Depart.csv` (23 Jul) and
  `…_LoadToVehicle.csv` (26 Jul). The deployed Depart and LoadToVehicle checkpoints are from **5 and 6
  Aug** (the AdamW fix). `refresh_logistics_thesis_figures.py` was meant to refresh these files, but
  they were never rewritten.
- **Internal proof.** In the CSV, every LoadToVehicle HGT bin is 135.0, 150.9, 153.9 or 137.6 h,
  which is **above** that model's all-prefix MAE of 115.0 h. That is impossible if both came from the
  same checkpoint.
- **Claims that rest on the old models:**
  - l.92: "[LoadToVehicle] is the only model that increases across the prefix depth";
  - l.93: HGT is worse than homogeneous across depths on Depart and LoadToVehicle.
- **Two further points:**
  - **The depth figure has no k-dim series,** although Models now lists it as a baseline.
  - **The bins are too coarse for Logistics.** They are 1–3 / 4–6 / 7–9 / 10+, but Logistics traces
    average about 62 events, so almost every Logistics prefix falls into "10+".

**Fix:**
- Regenerate the Logistics depth CSVs from the deployed checkpoints (`run_pipeline` validate stage,
  with KPI-suffixed outputs), add k-dim, and use finer or quantile-based bins.
- Then rewrite l.92–93 from the new figure.
- Because this lands after the re-sweep in any case, do it once, post-retrain.
- **Meanwhile, at minimum, delete the LoadToVehicle sentence at l.92.** ✅ *Deleted 2026-11-12. The rest of l.92–93 still rests on the stale data; regenerate after the re-sweep.*

### R7. The aggregate view does not match Models §4.3.1 (l.159–198). ✅

> **Resolved 2026-11-12 (option 1).**
> - Block A of `global_shapley_results_draft.tex` is inserted as §5.2.1.x "Global view over all
>   prefixes" (`sec:results_global_allprefix`), with its 6 figures, `tab:global_stability` and
>   `tab:faileddelivery_check`. Block B is in the Conclusion's limitations paragraph.
> - The draft's `% REVIEW` decisions were resolved with the defaults: the Depart bar is left
>   uninterpreted, the term "duration-normalized" is kept, and all six figures are kept.
> - "pools hundreds of predictions" is now "pool the explanations of 50 executions per KPI".
> - The last-event figures are now described as final prefixes of 50 test executions.

**What Models now says (l.181, M10 fix):** LOO is run on **every prefix** of the sample. Shifts are
pooled per `def:global_pool`. The top k labels are re-quantified with Shapley. Two variants are
reported: flat and normalized by total duration.

**What Results shows:**
- **Figs. `fig:agg_shapley_showcase` and `fig:agg_shapley_global_*`:** 50 **last-event** test traces,
  flat values only (`promote_aggregate_shapley_global_figures.py:5–6`).
- **The described analysis exists but is not in the thesis.** The all-prefix, flat-vs-norm_total
  analysis that Models describes is in `thesis_parts/reviews/global_shapley_results_draft.tex`, still
  not integrated. This is also the supervisor-scoped comparison (memory, 28 Oct / 2 Nov).
- **l.198 overclaims.** It says the global figures "pool hundreds of predictions"; 50 last-event
  traces are 50 predictions. It also calls them "a genuine overview of the model's behavior as a
  whole", although last-event prefixes are a small, specific slice of all prefixes.

**Fix (pick one):**
1. **Integrate the global draft** as a §5.2.1 subsubsection, replacing or following the four
   last-event figures. This makes Models l.181 true.
2. **Narrow Models l.181** to the last-event, flat-only version actually shown.

Either way, change l.198's "pools hundreds of predictions" to "pools the explanations of 50 last-event
test predictions".

### R8. CargoPickup is missing from every explainability result (l.100–297). ✅

> **Resolved 2026-11-12.**
> - CargoPickup is now in the all-prefix global view (R7).
> - A scope sentence at l.101 says the worked examples and method comparisons use OM and Logistics.
> - Conclusion l.12 no longer says "all four".
> - The Abstract's "tested on five" is now accurate.

**What the chapter shows:** every figure from `fig:loo_comparison` onwards covers OM and Logistics
only. The global figures and prefix evolution cover 4 KPIs, and fidelity and agreement cover 2
datasets.

**What the other chapters say:**
- **Abstract l.6:** "The framework was tested on five different regression models".
- **Introduction l.19:** five models.
- **Conclusion l.9–12:** "five KPIs in total", and then immediately "The proposed explainability
  framework was then applied to all four KPI-specific regression models."

**The data partly exists already:**
- `thesis_parts/figures_tables/global_shapley_top10/top10_grid_iot_evaluatetruckexit_features.csv`;
- the CargoPickup global Shapley runs (memory, 26 Oct – 6 Nov);
- the dashboard bundle covers all 5 KPIs.

**Fix (pick one):**
- **Add CargoPickup** to the global figures and to the fidelity summary (a 3-panel figure).
- **Or state the scope explicitly** at l.101, and fix the Conclusion's "four" and the Abstract's
  "tested on five":
```latex
The explainability results below are reported for the four Order Management and Logistics KPIs; CargoPickup\_IoT, added at a later stage of this work, is used only for the predictive comparison above.
```

### R9. Sweep section (l.11–41). ✅

> **Resolved 2026-11-12, on the deployed models.**
> - Models §4.2.3 has a new `sec:models_sweep` paragraph: the grid ranges, deployed ≠ winner for OM
>   (the 64 / 10⁻³ defaults; "no weight decay was used", stated neutrally), Logistics re-tuned under
>   AdamW, and CargoPickup = the winner.
> - Results l.19 now names the four plotted KPIs and points to the table for CargoPickup.
> - Results l.21 says 24 / 256 are the sweep winners and refers to `sec:models_sweep`.
> - l.39 describes the ablation as the same grid grouped by depth, with LoadToVehicle as a tie
>   (0.642 vs 0.641).
> - Caption "HTG" → HGT; "Normalized Val MAE" → "Standardized validation MAE".

**Overlaps with Models M1.** Everything here gets rewritten after the re-sweep. Points to carry into
that rewrite:
- **Not the deployed values (l.21).** "PackageDelivered … 24 hidden dimensions … PayOrder … 256" are
  the sweep DB winners (`hyperparameter_sweep_summary.csv` reproduces 24 / 0.01 and 256 / 0.001), not
  the deployed 64 / 0.001 (Models M1). PackageDelivered's winner uses **lr 0.01**, which sits awkwardly
  with the paragraph's "0.001 is much more stable" story.
- **Five KPIs, not four (l.19).** "four KPIs": CargoPickup was swept too (and has just been re-swept).
- **The ablation is not a separate run (l.39).** "the initial sweeps performed over all possible
  hidden channels and learning rates" is the *same* grid DB grouped by layer count (23 and 25 trials;
  `num_layers_ablation_logistics_loadtovehicle.py:22`). It is not a separate earlier ablation.
- **The LoadToVehicle "difference" is a tie.** "the ablation analysis shows … 3 [layers] having the
  best results … the complete sweep eventually selected 4": the best trial at 4 layers is 0.641, and
  the best at 3 is 0.642. Medians favour 3 (0.683 vs 0.721 ✓), but the selection is on the minimum, so
  this is a 0.001 tie, not a contradiction.
- **Label the axis.** All values are standardized validation MAE (the caption's "Normalized Val
  MAE"). Say "in units of the training-set standard deviation".

### R10. Counterfactual condition vs Models §4.3.3 (l.255–257). ✅

> **Text fixed 2026-11-12:**
> - l.255 now describes the lower band (below Q₁ of the candidate pool, with a depth similar to
>   graph~1) and points to Section~\ref{sec:model_counterfactual}.
> - l.257 now says "no minimum difference $\Delta_{\min}$ … the most similar graphs within that band".
> - **Union graph adopted 2026-11-12 (your decision: the preferred view, and the two separate graphs
>   are no longer an option).**
>   - `fig:cf_query_graph` and `fig:cf_graph` are replaced by one figure, `fig:cf_union`
>     (`figures/cf_showcase_union_graph.png`, copied from `figures_tables/`).
>   - The text now explains the union view (event alignment, role-based object merging, colour key).
>   - It quotes 28 shared / 3 query-only / 5 CF-only nodes, from the figure's own header.
>   - ✅ *(2026-11-12)* The title is cropped from the thesis copy, removing the 125.7 vs 125.8 h
>     mismatch; the staging copy in `figures_tables/` keeps it. The old `cf_showcase_query_graph.png`
>     and `cf_showcase_counterfactual_graph.png` are deleted from `latex_template/figures/`.

**The text describes a simpler filter than the method.**
- **l.255:** "the condition is that graph 2's remaining time prediction is lower than the remaining
  time predicted for the graph 1".
- **l.257:** "the candidate set simply consists of the most similar graphs among those with a lower
  predicted remaining time".
- **Models §4.3.3 (M7 fix) and `find_counterfactuals`:** the filter is the band B(p′). Candidates
  must be predicted below Q₁ of the pool, or below the query if the query is already ≤ Q₁, and must
  match the query's depth within κ.

**The values shown are correct.** Query 125.8 h (`loo_shapley_trace_showcase_data.json`, order 1801,
12 events); counterfactual 31.4 h; candidates 1966 / 65.9 h and 1822 / 37.3 h; D = 0.704 / 0.793 /
0.844; feat 0.433 of 0.704 ✓.

**The union graph is unused.** De Leoni asked for a single-panel union/diff graph, and it was built
(`cf_showcase_union_graph.png`, `cf_showcase_diff_graph.png` in `figures_tables/`, PR #2 merged). The
chapter still shows two separate graphs (Figs. `fig:cf_query_graph`, `fig:cf_graph`).

**Fix.** At l.255–257:
```latex
… the condition is that graph~2 lies in the lower band of predicted remaining times (below the first quartile of the candidate pool, Section~\ref{sec:model_counterfactual}) and has a depth similar to graph~1. … In this example no minimum difference $\Delta_{\min}$ was enforced (default 0 hours), so the candidates are the most similar graphs within that band.
```
Consider replacing Figs. `fig:cf_query_graph` and `fig:cf_graph` with `cf_showcase_union_graph.png`
(one figure, status-coloured nodes).

---

## Minor items

| # | Line | Current | Suggested |
|---|---|---|---|
| 1 | 9 | "It begin by showing" | "It begins by showing" |
| 2 | 15 | "for the HTG model"; "Normalized Val MAE" | "HGT"; "Standardized validation MAE" |
| 3 | 19 | "the four KPIs chosen" | "five" (R9). The figure's label convention ("Orders -> PayOrder") should be stated once in the caption, not in the text. |
| 4 | 21, 41, 53, 82, 92, 266 | "It's", "it's", "don't", "what's" | No contractions. |
| 5 | throughout | "Fig. \ref" (22×), "Figs." | `Figure~\ref{…}` (or `Fig.~\ref`) consistently; never a bare space before `\ref`. "Fig. A and Fig. B" → "Figures A and B". |
| 6 | 53 | "HomoGNN's all-prefix MAE is slightly lower (157.5 hours…)" | 157.6 (the CSV has 157.594). |
| 7 | 53 | "The homogeneous implementation, which is allowed to train for longer" | Both have the same epoch and patience budget. The homo run is longer because its best epoch came later (4 vs 1; `training_curves_summary.csv`). Also disclose that the deployed PayOrder HGT is its **epoch-1** checkpoint (`hyperparameter_audit.md`); that explains "plateaus early" at l.67. |
| 8 | 81–93 | KPI names: "Time from CustomerOrder to Depart" vs "Elapsed time from …" (§5.1) vs "Orders $\to$ PayOrder" (§5.2) | One convention throughout the chapter. |
| 9 | 88 | Caption "Test MAE for each regression model across prefix depth." | Name the bins and units, and include k-dim (R6). |
| 10 | 107 | Caption "for KPIs of each dataset" | Name the KPIs (R2). |
| 11 | 111 | "a series of tests were performed to validate a change in the way this part of the methodology generated its results" | Vague. "LOO was compared against GNNExplainer as the identification step (Section~\ref{sec:dataset_perturb})." |
| 12 | 111 | "Logistics' characterization score is, in fact, the higher of the two datasets rather than the lower one" | Drop "rather than the lower one"; nothing earlier sets up that expectation. |
| 13 | 120 | "across the 7 instances where it appears" | "7 occurrences in 5 executions; the gap is driven by order 864" (R3). |
| 14 | 136 | "a trace from the bottom quintile by remaining time" | The code picks the **80th percentile** of true remaining time, i.e. the top quintile (`loo_shapley_trace_showcase.py:77`), consistent with the "slow trace" label. |
| 15 | 136 | "characterization 0.565 against an aggregate LOO characterization of 0.815" | Say the 0.815 is the mean over 47 OM PayOrder test executions (`fidelity_validation_paired.csv`), with the same 10-node / 15-arc explanation size, so the two are comparable ✓. |
| 16 | 153 | "for each of the four KPIs" | OK if R8 is resolved by stating the scope. Otherwise add CargoPickup. |
| 17 | 162, 173–194 | "(50 traces)" | "(50 last-event test executions)" (R7). |
| 18 | 166 | "the most important features of a given type (nodes, edges and their associated feature values)" | "the most important elements of each kind (nodes, edges and node features)". |
| 19 | 220 | "Gradients $\cdot$ Input" | "Gradient $\cdot$ Input" (l.204 and l.215 use the singular). |
| 20 | 231 | "the most impactful features of the nodes over the entire prefix set" | The aggregate gradient analysis uses last-event test graphs only (`explainer.py:3502–3505`; Models minor #21). |
| 21 | 255 | "predicted for the graph 1" | "predicted for graph~1". |
| 22 | 290 | "(fidelity +)", "(fidelity -)" | `$Fidelity^+$`, `$Fidelity^-$` (Preliminaries notation). Also: Fidelity⁻ = 80.0 h means the explanation alone moves the prediction by 80 h out of 125.8 h. Say so, since it explains the low characterization. |
| 23 | 290 | "more than half of the existing nodes and almost all edges" | ✓ (64.5 % / 97.6 %), but these follow from the fixed 10-node / 15-arc size (R1), not from a selection. Say "with the explanation fixed at ten nodes and fifteen arcs, it covers…". |
| 24 | figures | `explanation_quality_showcase_metrics_table.png`, `cf_showcase_*.png` | The thesis copies are hand-cropped versions of the staging PNGs, and the metrics table keeps a clipped sliver of the title at its top edge. Re-crop, or export without titles. |
| 25 | 83 | "0.65–0.89 for the other KPIs" | 0.65 / 0.68 / 0.75 are in `CARGOPICKUP_IOT_MAE_ANALYSIS.md` ✓. The 0.89 (PackageDelivered) is **not** in that table, so verify it or cite its source. |
| 26 | 282 | `\subsection{Explanation metrics}` is indented at the section level | Cosmetic; it is still a subsection of §5.2 ✓. |

> **Minor items, second pass 2026-11-12:** fixed: 1, 2, 3, 4, 5 (all `Fig.` → `Figure~`), 6, 7, 14, 17, 18, 19, 20, 21, 22, 23, 24. #25 verified: PackageDelivered MAE/std = 196.8 / 221.6 = 0.89 ✓ (std from RMSE and R²). Fixed with the R1–R3 rewrite: 10, 11, 12, 13, 15. Fixed with R6: 9. Still pending: none of 1–26 except 8 (KPI naming) and 8 (KPI naming, not unified).

## Missing citations

The chapter has a single `\cite` (`smit2024`, l.78).

| Where | What | Key (all already in the bib) |
|---|---|---|
| l.107 / l.111, first GNNExplainer mention | GNNExplainer | `ying2019` |
| l.120, Shapley values | Shapley sampling | `castro2009` (or `lundberg2017`) |
| l.290, characterization and sparsity | Metric sources | `nandan2025`, `stevens2022` (or cite `def:fidelity`/`def:sparsity`) |

## Cross-chapter consistency

| Claim elsewhere | Results | Status |
|---|---|---|
| Models §4.2.4: four baselines incl. k-dim | Figure has 5 columns; l.81–82 now discuss k-dim | ✅ R5 (fixed) |
| Models §4.3.1 l.181: aggregate = all prefixes, flat + normalized | last-event, flat only | ✗ R7 |
| Models §4.3.3: CF band B(p′) below Q₁, depth gate κ | now the lower band + depth | ✅ R10 (text) |
| Models minor #21: aggregate gradient = last-event only | "entire prefix set" (l.231) | ✗ minor 20 |
| Models table `tab:final_hyperparameters` (OM 64) | l.21 reports 24 / 256 | ✗ R9 / Models M1 |
| Preliminaries `def:fidelity`: characterization = F⁺/(F⁺+F⁻), 10 nodes + v + 15 arcs | Metrics table formula ✓; LOO side ✓; GNNExplainer side uses 5 nodes | ◐ R1 |
| Preliminaries `def:ocel_kpi`: remaining-time label | All MAEs are remaining-time errors ✓ | ✓ |
| Abstract l.6, Introduction l.19: framework tested on five models | Explainability shown for four | ✗ R8 |
| Conclusion l.9: overlapping CIs across all four OM/Logistics KPIs | LoadToVehicle CIs do not overlap | ✅ R5 (fixed) |
| Conclusion l.12: "all four KPI-specific regression models" | After "five KPIs" in l.9 | ✗ R8 |
| Conclusion l.18: models not shown to beat SOTA | §5.1.4 ✓ | ✓ |

## Checked and correct (not flagged)

- **Baselines:** every all-prefix MAE, CI and R² quoted in l.81–83 matches
  `combined_baseline_comparison.csv`. CargoPickup: 13.3 vs 28.7 h; R² 0.085 vs 0.304 / 0.281.
- **CargoPickup scale argument (l.83):** test std 25.7 h, train → val → test 101.6 → 72.2 → 25.7 h,
  and MAE/std 0.517 all match `CARGOPICKUP_IOT_MAE_ANALYSIS.md`.
- **Learning curves:**
  - PayOrder: HGT best val 0.451 at epoch 1, train loss above val throughout ✓; homo minimum at epoch
    4 ✓.
  - Depart: HGT best at epoch 5 of 15 and homo at 1 of 11, i.e. patience 10 past the selected epoch ✓.
- **Fidelity values:** characterization and node-sparsity values (l.111) reproduce exactly (but see R1
  and R2).
- **Agreement statistics:** ρ, p and the BringToLoadingBay means (l.120) reproduce exactly (but see R3).
- **Prefix evolution (l.157):** order 1801's ConfirmOrder goes from +10.4 h at the 4-event prefix (the
  largest positive driver) to −10.1 h at the last event ✓.
- **Counterfactual numbers (l.257, Fig. `fig:cf_candidates`)** ✓; the dissimilarity is driven by
  features (0.433 of 0.704) ✓.
- **Order 1801 metrics (l.290):** Fidelity⁺ 103.97 h, Fidelity⁻ 80.00 h, characterization 0.565 =
  103.97 / 183.97 ✓, sparsity 64.5 % / 97.6 % ✓.
- **Sweep winners in l.21 and l.41 and the ablation medians in l.39** match the sweep DBs (but see R9).
- **All figure files exist,** and all `\ref`s and the single `\cite` resolve.

## Figure provenance (for the post-re-sweep regeneration)

| Figures | Script | Data date | Depends on checkpoint |
|---|---|---|---|
| `hyperparameter_sweep_summary`, `depart_ablation`, `loadtovehicle_ablation` | `hyperparameter_sweep_summary.py`, `num_layers_ablation_logistics*.py` | Jul 26 – Aug 11 | sweep DBs [RS] |
| `training_curves_*` | `training_curves_summary.py` | Aug 7 | training logs [RS] |
| `combined_baseline_comparison_table` | `combined_baseline_comparison.py` | Oct 13 | all checkpoints [RS] |
| `mae_by_depth_summary` | `mae_by_depth_summary.py` | all 5 KPIs rebuilt 2026-11-13 from deployed checkpoints, k-dim column added | ✓ R6 |
| `fidelity_comparison_summary`, `loo_vs_shapley_agreement` | `fidelity_comparison_summary.py`, `loo_vs_shapley_agreement.py` | OM Jul 16–20, Logistics Aug 7 | [RS] R1–R3 |
| trace, edge, subgraph, prefix and aggregate showcases | `loo_shapley_*_showcase.py` | Aug 7 | [RS] |
| `aggregate_shapley_global_*` | `promote_aggregate_shapley_global_figures.py` | Nov 9 (re-render of older CSVs) | [RS] |
| gradient (4 figures) | `gradient_shapley_comparison_showcase.py`, `feature_attribution_aggregate_*` | Jul 26 (OM only) | [RS] |
| `cf_showcase_*`, `explanation_quality_*` | `counterfactual_showcase.py`, `explanation_quality_showcase.py` | thesis copies are hand-cropped (minor 24) | [RS] |

`refresh_logistics_thesis_figures.py` is the existing driver for re-running the Logistics figures. It
needs two changes first: KPI-suffixed outputs (R2) and a fixed depth-CSV refresh (R6).

## Priority for revision

1. **R4:** wrong numbers with a known, trivial correction. Fix the script too.
2. **R5:** the baseline paragraph is factually wrong against its own figure, and the Conclusion inherits
   the error.
3. **R1 + R2 + R3:** the method-comparison evidence. Disclose now; re-run at equal size, per KPI, with
   more orders, during the post-re-sweep regeneration.
4. **R8 + R7:** decide the scope (CargoPickup; whether to integrate the global draft) and align Models,
   Conclusion and Abstract.
5. **R10:** a one-sentence fix, and optionally the union graph.
6. **R6 + R9:** regenerate after the re-sweep. Until then, delete l.92's LoadToVehicle sentence.
7. **Minor items and citations.**

## Compile check

The R1, R3, R5, R8 and R10 snippets were appended to a scratchpad copy of `results.tex` and built with
`latexmk -xelatex`, with `…` replaced by `\ldots{}`:
- exit 0, with no LaTeX errors, undefined references or undefined citations;
- one new overfull box (17 pt) in the R8 sentence: XeLaTeX cannot hyphenate `CargoPickup\_IoT` at that
  line break. Rephrase, or write `CargoPickup\_\allowbreak IoT`, when inserting it;
- a 10 pt overfull box at l.81–84 that is already present in the unmodified chapter (the "Time from …"
  KPI names in R5's paragraph). R5's replacement removes it.

> **R1–R3 resolution, 2026-11-12.** Re-run on the deployed checkpoints (`logs/rerun_fidelity_2026-11/`, all 6 jobs rc=0, max RSS ≤ 4.7 GB).
> - Equal-size protocol (top-10 non-viewpoint nodes + viewpoint + induced arcs), per KPI, final prefixes of 50 test executions (PayOrder 47: 3 skipped, empty edge type). Source: `thesis_parts/figures_tables/fidelity_comparison_summary.csv`. Characterization LOO > GNNExplainer on all three (0.837/0.789 p=0.037; 0.926/0.898 p=1.5e-4; 0.732/0.566 p=0.002). Edge sparsity mixed (0.745/0.751 p=0.51; 0.921/0.917 p=0.038; 0.929/0.961 p=1.9e-9).
> - Agreement: 20 executions × top-10 per KPI, per-order Spearman ρ (`loo_vs_shapley_agreement_summary.csv`): PayOrder 0.897 [0.836–0.939], Depart 0.800 [0.714–0.867], LoadToVehicle 0.745 [0.615–0.788], min −0.26; pooled 0.911/0.726/0.666 (descriptive).
> - BringToLoadingBay example: the old pooled-mean claim does not hold in the new data (medians ≈ 0; means driven by outliers). Replaced by Depart execution 871 (`shapley/TimeFrom_CustomerOrder_to_Depart/loo_vs_shapley_871.csv`): BringToLoadingBay LOO −10.5/−0.8 h vs Shapley −174.1/−30.7 h, LoadToVehicle −0.2 vs −130.5 h, ρ = 0.75.
> - l.136 and l.378 now compare 1801's 0.565 with the PayOrder LOO mean 0.837 and note the protocol difference (induced arcs vs fixed 15).

> **R6 resolution and baseline retrain outcome, 2026-11-13.**
> - **Retrain abandoned.** `refresh_logistics_baselines.py --part retrain` (`logs/baseline_retrain_2026-11/retrain.log`): Depart HomoGNN took 1637 s (43 s in Aug) and reached a best val MAE of 0.681, worse than the deployed 0.643. The k-dim fit then grew to an 89 GB memory footprint over about 4.7 h and was killed. This is the same leak as the re-sweep crash. The original Depart homo checkpoint was restored from `_pre_baseline_retrain_backup/`, and the new one was parked in `Hetero/_failed_retrain_2026-11-13/`. k-dim and LoadToVehicle were never overwritten. The `model_comparison_*.csv` files are unchanged, so the baseline numbers (l.81–82, Conclusion l.9) still hold.
> - **User decision: keep and disclose.** Models l.174/176 now say that the Logistics baselines use Adam at 0.01 (Depart) / 0.001 (LoadToVehicle), not the HGT's AdamW at 0.005 / 0.003. Verified from the training logs. Hidden size and layer count match the HGT (checked from the checkpoint shapes).
> - **Depth.** `--part depth` rebuilt `mae_by_depth_<task_id>.csv` for all 5 KPIs (HGT, HomoGNN, kdim, Mean, GBT, n_test_prefixes). Consistency check: LoadToVehicle HGT bins weighted by prefix count = 115.1 h vs an overall 115.0. `mae_by_depth_summary.py` now plots k-dim and the per-bin counts. l.92–93 have been rewritten. Two claims of the old text no longer hold: (a) "HGT worse than homo across depths" for LoadToVehicle (the HGT is now best of the graph models in every bin) and for Depart (the homo is better only for depths 1–9, by 1.1–2.3 h); (b) "three of five KPIs improve with depth" (PayOrder shows no improvement). About 86 % of Logistics test prefixes fall in the 10+ bin.
