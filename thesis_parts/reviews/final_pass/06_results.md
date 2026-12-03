# Final-pass review — Chapter 5, Results

**File:** `thesis_parts/latex_template/chapters/results.tex` (384 lines). Line numbers refer to the
current working tree. They are unchanged from commit `8628549` (385 lines there), because every edit
replaced text within existing lines.

**Review history:**
- **Third re-review:** 2026-11-15, on the working tree, after Appendix A and minor 20. The chapter
  was read again in full (still 384 lines; line numbers valid).
  - **New:** minors 21–27, plus three additions to minor 16. None changes a reported result.
  - **Partly closed:** minor 8 (◐). l.101 now points to Appendix A, but its first sentence still
    says the worked examples use only the Order Management and Logistics KPIs.
  - **Re-verified:** the baseline paragraph (l.81–83, l.96) against `combined_baseline_comparison.csv`;
    the l.291 residuals (−132.0, −95.9 h) and the coincident −15.9 h model-matched and swap values
    for FailedDelivery against `faileddelivery_check/REPORT.md` (both are genuine); the counterfactual
    candidates table, event-type table and aggregate showcase figure (opened).
- **First pass:** 2026-11-13, at commit `8628549`.
- **Second re-review (this version):** 2026-11-14, on the working tree, after the counterfactual
  example was replaced (change log at the end). The chapter was read again in full. Every line number
  is still valid: the swap edited l.332, 343 and 345 in place.
  - **New:** minors 17–19. All three come from the swap.
  - **Closed:** minor 5. The LaTeX and staging copies of the counterfactual figures now come from the
    same run.
- **Re-review:** 2026-11-13, on the working tree. The chapter was read again in full.
  Since the first pass it has changed only through:
  - must-fix items 1, 4 and 5 (C1, M2, M1);
  - minor 7, applied together with C1.

**Method.**
- **Numbers.** Every number in the text, captions and tables was compared with the ledger in
  `00_ground_truth.md`: the deployed checkpoints, the source CSVs and the figure provenance.
- **Re-review additions:**
  - every number in the rewritten l.81–83 and l.96 was re-derived from the re-rendered
    `combined_baseline_comparison.csv`;
  - the stability-table ranges at l.261 were re-derived from Table `tab:global_stability`;
  - the gradient figure (`gradient_shapley_comparison_inputxgradient.png`) was opened, to check the
    left/right description at l.310;
  - every description of a framework component was checked against today's fixes to the Abstract,
    Introduction, Preliminaries and Models.
- **Build.** Clean XeLaTeX build, 99 pp.

**Markers:** ✗ open, ◐ partly resolved, ✅ resolved. **[RS-opt]** means only the optional re-sweep
would change it.

**Figures 5.15–5.18 (holistic view) redrawn with std whiskers (2026-11-13, after the re-review).**
- **Re-render only, no recomputation.**
  - `promote_aggregate_shapley_global_figures.py` now passes the stored `std_shift`/`count` of each
    `aggregate_explanation_bars.csv` to `plot_aggregate_explanation_bars()`.
  - That function has new optional `stds`/`counts` arguments, which add ±1 std whiskers (none where
    n = 1) and "± … (n=…)" labels. Other callers are unchanged.
  - Bar values are identical to before.
- **Figure titles:** now "Holistic Shapley explanations… — <database> / <KPI>", which completes minor 13.
- **Thick-edge threshold:** each KPI's Explainer is now built with the dashboard's `kpi_event`/`graph_dir`
  overrides, so the >1 std thick edge uses that KPI's own target std. Before, two of the four KPIs used
  another KPI's.
- **Captions:** the four captions (l.173–194) now say what the whiskers are.
- **Notable spreads:** the two Logistics `BringToLoadingBay` bars have std larger than |mean|
  (Depart −39.2 ± 55.4 h, LoadToVehicle −107.8 ± 151.2 h, n = 3). The Results text does not interpret
  these bars.
- **Backups:** `files/explainer_outputs/_pre_std_backup_2026-11-13/holistic/`.

**Figures 5.10, 5.11 and 5.13 redrawn with std whiskers (2026-11-13, after the re-review).**
- **What changed.** The single-trace node, edge and prefix-evolution bar charts now show ±1 std of each
  element's marginal contribution across the 100 sampled permutations, in the dashboard's style. Their
  captions (l.125, 132, 153) say so.
- **Code.**
  - `explainer.py`: `shapley_edge_importance()` now accepts `return_std`, and `explain_trace_shapley()`
    returns `edge_shapley_std` alongside `node_shapley_std`.
  - The three showcase scripts store the std and draw it, and seed `random` (SEED=0) before each
    explanation.
  - New runner: `thesis_scripts/refresh_single_trace_std_figures.py`. It builds each KPI's Explainer with
    the dashboard's `graph_dir` overrides, so no cache swap is needed, and decodes Depart's identifiers from
    the Depart `ocel.csv` backup.
- **Inputs kept.** The orders (1801/1935/959/911) and early-prefix depths (4/4/24/29) are pinned to the
  previous values.
- **Figure 5.12** was re-tiled from the same run.
- **Backups:** `files/explainer_outputs/_pre_std_backup_2026-11-13/`. Logs: `logs/std_figures_2026-11/`.
- **What moved.**
  - Same labels and signs. Every bar is within sampling noise of the old figures (nodes ≤ 1.6 h; edges
    ≤ 6.4 h, against stds of 9–72 h).
  - The 8th PayOrder node bar is now Items i-886996 (+0.25 h) instead of Employees: Sales; both are ≈ 0.
  - In Depart's early prefix, near-zero container cr3280 replaced cr3281.
- **l.157 still holds:** ConfirmOrder is +10.3 ± 3.5 h on the early prefix and −10.0 ± 1.4 h at the last
  event.
- **Display caveat.** The panels for order 1801 now print pred = 125.7 h. The text (l.378) and the
  fidelity figure say 125.8 h. Since 2026-11-14 the counterfactual no longer uses order 1801. Both round the same model output (≈ 125.75 h); the
  difference is the floating-point variation between Explainer instances documented in `explainer.py`.
- **Build.** Clean, 97 pp, 7 overfull boxes.

## Summary

| Severity | Total | Open | Items |
|---|---|---|---|
| Critical | 1 | 0 | C1 ✅ (PackageDelivered baseline row; fixed 2026-11-13, must-fix item 1) |
| Major | 2 | 0 | M1 ✅, M2 ✅ (must-fix items 5 and 4) |
| Minor | 27 | 9 | 1–6, 8, 9 carried over (5 ✅ 2026-11-14, 7 ✅, 8 ◐ 2026-11-15); 10–16 new on re-review (10–13 ✅); 17–19 new on the 2026-11-14 re-review (counterfactual swap; all ✅ same day); 20 found building Appendix A (✅); 21–27 new on the 2026-11-15 re-review (all ✅ same day) |

- **Every number in the chapter now matches the accepted state.** That includes the corrected
  baseline paragraph, re-checked against the re-rendered table (ledger §3–5).
- **No critical or major item is open.**
- **2026-11-15 re-review: 7 new minors (21–27), no new numerical error.** The most substantive:
  - **minor 21:** PayOrder is called the "best performing" Order Management model, but by the
    chapter's own normalized MAE (0.75 vs 0.51) and R² (−0.32 vs 0.03) PackageDelivered is better;
  - **minor 24:** l.139 says the perturbation analysis covers feature values, which l.310 contradicts;
  - **minors 25 and 26:** two text–figure mismatches (Fig 5.14 shows only nodes; Fig 5.30 shows
    event-type counts, not event features).
- **2026-11-14: the counterfactual swap left one contradiction (minor 17).** l.136 still lists the
  counterfactual among the examples that reuse order 1801, but l.343 now says the example is order 1771.
  This is the most important open minor and a one-line fix. **Fixed 2026-11-14, together with
  minors 18 and 19.** Build: clean, 97 pp. The overfull count went from 7 to 9; the one in this chapter is
  a 0.69 pt vbox on the counterfactual figure page (p. 70), which is not visible.
- **The new minors are mostly the same overselling already fixed in other chapters:**
  - the counterfactual "driving the model's predictions" (minor 10);
  - "full" Shapley Values (minor 11).
- **Two scope and terminology issues are specific to this chapter:**
  - order 1801 is said to be reused by "every" single-trace figure, but several figures show one
    example per KPI (minor 12);
  - the final-prefix figures are captioned "Global" next to a separate "Global view over all
    prefixes" (minor 13).

---

## Critical

### C1. The PackageDelivered row of the baseline table was scored on PayOrder's test set (Figure `fig:baselines`, l.81–83). ✅ fixed 2026-11-13 (must-fix item 1)

**What was done.**
- **Data.** The recomputed CSV was installed (the old file is kept as `.pre_fix.csv`), and
  `combined_baseline_comparison.py` was re-run to re-render the table. The figure now shows HGT 194.9
  [183.5, 206.5], HomoGNN 196.3, k-dim 245.3, Mean 248.9 and GBT 224.5.
- **l.81.** The mean predictor is now described as the worst model on four of five KPIs; "Only on
  PayOrder is it competitive".
- **l.82.** "Smit et al.'s k-dimensional GNN trails the HGT on all five KPIs, and is the weakest
  graph-based model on PackageDelivered (245.3 versus 194.9 hours for the HGT) and on
  CargoPickup\_IoT."
- **l.83.** "170--379 hours"; "gives 0.52 for CargoPickup\_IoT, comparable to PackageDelivered (0.51)
  and below PayOrder and the two Logistics KPIs (0.65--0.75)".
- **l.96 (was minor 7).** "…performs comparably to the homogeneous GNN, and on PayOrder no better
  than the mean predictor."

**Re-verified on the re-review.**
- **The k-dim GNN trails the HGT on every KPI:** PayOrder 170.4 vs 167.2; PackageDelivered 245.3 vs
  194.9; Depart 120.4 vs 112.0; LoadToVehicle 118.4 vs 115.0; CargoPickup 58.3 vs 13.3.
- **Test-target standard deviations, RMSE/√(1−R²):** PayOrder 221.6; PackageDelivered 378.9;
  Depart 171.6; LoadToVehicle 169.7. That gives the "170–379" range.
- **Normalized MAE:** 0.75, 0.51, 0.65, 0.68 and 0.52.
- **The mean predictor is worst** on PackageDelivered, Depart, LoadToVehicle and CargoPickup.
- **HGT vs the homogeneous GNN:** the confidence intervals overlap on PayOrder, PackageDelivered and
  Depart.

**Outside the thesis (still to do, for consistency only):**
- annotate `results_review.md` minor #25 (its "0.89 ✓" was checked against the contaminated row);
- annotate `docs/archive/CARGOPICKUP_IOT_MAE_ANALYSIS.md`, which uses the same 0.89.

---

## Major

### M1. "Best hyperparameters" wording contradicted the sweep-vs-deployed explanation (l.51, l.67, l.74). ✅ fixed 2026-11-13 (must-fix item 5)

- **l.51:** "even with the deployed configuration its validation MAE does not fall below 0.45".
- **l.67:** "with the deployed hyperparameters".
- **l.74 caption:** "The HGT uses the deployed configuration of Table~\ref{tab:final_hyperparameters}."
- **Still open in Models.** Models l.6 and l.104 still say the sweep finds "the best" hyperparameters
  (Models minor 1 and N6).

### M2. "Each displayed bar is the mean of 8 Shapley Values" was not true for every bar (l.202, l.210, l.232). ✅ fixed 2026-11-13 (must-fix item 4)

- **l.202:** "the mean of up to 8 Shapley Values (fewer when the element occurs fewer than 8 times in
  the sample)".
- **l.210 caption:** "(up to 8) revisits".
- **l.232:** "…although these bars rest on only 4 and 7 revisits". The counts were confirmed in
  `global_shapley_top10/top10_grid_logistics_{depart,loadtovehicle}_features.csv`.

---

## Minor

### Carried over

| # | Status | Line | Issue | Fix |
|---|---|---|---|---|
| 1 | ✗ | 19, 21, 28, 35, 41 | **KPI naming is not unified** (was results_review minor 8). "Elapsed time from Orders to PayOrder" (l.21, 28, 35, 41), "Orders -> PayOrder" with an ASCII arrow (l.19), and "Orders $\to$ PayOrder" (l.111, captions) are all used, as well as bare "PayOrder"/"Depart". The KPI is *remaining* time, not elapsed (Models N3). | Use "Orders $\to$ PayOrder" (or the bare KPI name after first use) throughout, and drop "Elapsed time from". l.19: replace `->` with `$\to$`. Do it together with Models N3. |
| 2 | ✗ | 53, 65, 67 | **The LoadToVehicle HGT is also an epoch-1 checkpoint** (best epoch 1 of 11; ledger §1). It is not disclosed, while PayOrder's is (l.53). | One clause at l.67: "the deployed PayOrder and LoadToVehicle checkpoints are both from the first epoch". |
| 3 | ✗ | 289 | "failed deliveries happen late, at a median of 160 hours into the order" has no saved output. REPORT.md gives 166.2 h *from first failure to payment*, which is a different quantity. | Re-run `thesis_scripts/faileddelivery_pattern_check.py` and quote its value, or drop the number (should-fix item 14). |
| 4 | ✗ | 266 | "rank 1 to 11 in the flat view and 2 to 4 in the duration-normalized view" is still not re-verified. The PayOrder output directory has several variants (`…_revisit8_w2`, `_w3`, `_repro`, `_norm_total_w1`, `_distinct_…`), and which four make up the reported samples is not recorded. | Spot-check against the four sample directories the stability table was built from (`thesis_scripts/global_shapley_sample_stability.py` lists them; output in `files/explainer_outputs/global_shapley_sample_stability/`), and record their names in the ledger. |
| 5 | ✅ 2026-11-14 (superseded) | 331–368 | The LaTeX copies of the 4 counterfactual figures (08-13) are older than the staging copies (10-30). The candidates table's content is identical apart from 0.515 vs 0.516 (rounding). | Re-promote the 10-30 versions, cropped like the union graph (should-fix item 15). **Superseded:** all five counterfactual figures were regenerated for the order 1771/1944 pair, and the LaTeX and staging copies are identical, except that the breakdown chart in the LaTeX copy has its title cropped off, like the previous version. |
| 6 | ✗ | 53 | "HomoGNN's all-prefix MAE" is the only use of "HomoGNN" in the prose; elsewhere it is "the homogeneous model/GNN". | "The homogeneous model's all-prefix MAE". |
| 7 | ✅ | 96 | "comparably to, or … no better than, considerably simpler baselines" no longer held after C1. | Fixed with C1: "…comparably to the homogeneous GNN, and on PayOrder no better than the mean predictor." |
| 8 | ◐ 2026-11-15 | 101 | "The worked examples and method comparisons use the Order Management and Logistics KPIs". The gradient, counterfactual and metrics examples use only PayOrder (order 1801), and the method comparisons use three KPIs. | "The single-trace examples use order 1801 (PayOrder) and, where shown per KPI, the four Order Management and Logistics KPIs; the method comparisons use PayOrder, Depart and LoadToVehicle; CargoPickup\_IoT appears in the global view." See also minor 12. **2026-11-15:** l.101 now points to Appendix A (which covers CargoPickup\_IoT), but its first sentence is still imprecise; the gradient, counterfactual and metric examples use PayOrder only (counterfactual: order 1771). Fix: the first sentence only. |
| 9 | ✗ | 162 | Caption "for a collection of 50 traces": the aggregate uses the final prefixes of 50 test executions (cf. l.173). | Align the wording with the l.173 captions. |

### New on re-review

| # | Line | Issue | Fix |
|---|---|---|---|
| 10 ✅ fixed 2026-11-13 | 354 | **The counterfactual is presented as explaining the model's predictions.** "…those different features are identified in these tables and shown to the stakeholder so they may better understand what is driving the model's predictions." The tables list how a *similar real execution* differs. They do not show which of those differences the model responds to. This is the same issue fixed in the Abstract (M1), Introduction (minor 1), Preliminaries (minors 7 and 9) and Models (N8). l.343 ("the graph element that is driving the difference between the two similar graphs") refers to the dissimilarity and is fine. | "…so they can see in which features the two executions differ. Which of these differences the model actually responds to is shown by the factual explanations of the same execution." |
| 11 ✅ fixed 2026-11-13 | 198 | **"how consistent LOO is with full Shapley Values"**: the Shapley Values are sampled (ApproShapley; l.120 itself cites `castro2009`). The same word was removed from the Abstract, Introduction and Models today. | "how consistent LOO's ranking is with Shapley Values". |
| 12 ✅ fixed 2026-11-13 | 136 vs 144, 153, 139 | **The scope of order 1801.** l.136 says "Every single-trace figure in this section, as well as the gradient-based and counterfactual explanations…, reuses the same order (order 1801…)". But `fig:subgraph` is "one worked example per KPI", `fig:prefix_showcase` covers "each of the four KPIs", and l.139 applies the edge explanation "to the edges of prefixes in each dataset". Order 1801 can only be the PayOrder example. | "Every PayOrder single-trace example in this section, and the gradient-based, counterfactual and metric examples later in this chapter, reuse the same order (order 1801, …); the per-KPI panels of the other KPIs each show one execution of that KPI." This also settles minor 8. |
| 13 ✅ fixed 2026-11-13 (captions + figure titles) | 173, 180, 187, 194 vs 200 | **"Global" means two things.** The four holistic-view figures, built from *final prefixes*, are captioned "Global LOO+Shapley explanation…". The next subsection, §`sec:results_global_allprefix`, is the "Global view over all prefixes", with "global Shapley" captions (l.210, 218, 226). The Conclusion and Introduction use "global" for the latter. | Captions l.173–194: "Holistic LOO+Shapley explanation (final prefixes of 50 test executions)…", matching the subsection title "Holistic aggregate view". **Applied to all four captions.** Still open: the PNGs' own titles read "Global Shapley explanations for remaining time prediction — …". To finish this item, re-render them with "Holistic" in the title (`aggregate_shapley_global_*.png`, via the script that produced them). |
| 14 | 6 | **The chapter intro over-promises.** It says the chapter goes "from the initial dataset processing, through the model tuning…". No dataset-processing results are shown; they are in Models. | "…going from the model tuning, training and validation to the results of the proposed explainability framework…" |
| 15 | 299, 306, 315, 322, 310, 326; figure files | **Gradient-section labels.** <ul><li>All four captions say the features are quantified with "the LOO-Shapley method", but for features the gradient method does the *identification* and Shapley alone the quantification (Models l.196). LOO is not involved.</li><li>The left panel of both gradient figures is titled "LOO-Shapley (production method)", which is internal jargon.</li><li>The right axis says "raw, unitless", while Models (minor 20) says "standardized-label units".</li><li>l.326 says "the average impact their *presence* has". Features are always present; the impact is of their value.</li></ul> | <ul><li>Captions: "…and Shapley Values for quantifying the feature's impact…".</li><li>Re-render the figures with the panel title "Shapley Values (hours)" and the axis label "attribution (standardized-label units)", or keep the figures and change only the captions and Models minor 20 to match.</li><li>l.326: "the average impact of their values on the model's predicted output".</li></ul> |
| 16 ✅ fixed 2026-11-15 | 41, 343, 310; 345, 350 (2026-11-15) | **Grammar.** <ul><li>l.41: "once the number of layers were set" → "was set"</li><li>l.343: "broken down between 4 bar graphs, each showing a different value of the total dissimilarity value" → "broken down into its four components, one bar each"</li><li>l.310: "if they wished to compare" → "if they wish to compare"</li></ul> | As given. **Added 2026-11-15 (these three ✅ fixed 2026-11-15; the original three items ✅ fixed later the same day, as proposed):** <ul><li>l.345: "the chosen counterfactual subgraph is chosen from among" → "the counterfactual is selected from among"</li><li>l.345: "the other two most similar graphs": the table (Fig 5.28) lists all three candidates, rank 1 being the chosen one → "the three most similar graphs in the candidate set, the first being the one shown"</li><li>l.350 caption: missing final period.</li></ul> |
| 17 ✅ fixed 2026-11-14 | 136 vs 343 | **The scope of order 1801 is contradicted by the new counterfactual example.** l.136: "Every PayOrder single-trace example in this section, and the gradient-based, counterfactual and metric examples later in this chapter, reuse the same order (order 1801…)". Since 2026-11-14, l.343 says the counterfactual uses "the first five events of PayOrder order 1771 rather than the order~1801 running example". The two sentences contradict each other. | l.136: "…and the gradient-based and metric examples later in this chapter, reuse the same order (order 1801, …) … ; the counterfactual example uses a shorter prefix of another order so that its union graph stays legible." |
| 18 ✅ fixed 2026-11-14 (incl. the optional total weight / price sentence) | 345 | **"The only structural difference" overstates.** The swap of the third PickItem for ItemOutOfStock is the only difference *in nodes* (18 of 20 shared, 1 query-only, 1 CF-only). But the union graph (Fig 5.26) also has arcs found in only one graph. The CF's PickItem attaches to different Products/Items, and there is a CF-only Customers–Employees: Sales arc. Fig 5.27 shows non-zero `edge` and `struct` components (0.023 each). | "…and the only difference in nodes is that the query's third PickItem event is an ItemOutOfStock event in the counterfactual, with a handful of arcs rewired around it." Optionally add the two feature differences that drive `feat` (0.318), from Fig 5.29: the order's `total_weight` (+1.12) and `price` (+0.34). |
| 19 ✅ fixed 2026-11-14 | 359, 366 | **Counterfactual table captions.** <ul><li>Fig 5.29 shows *standardized* feature values (e.g. total_weight −0.577 vs 0.541), and the caption does not say so. A stakeholder reading the table would take them as raw values. The short example makes this more visible: two of the five features differ.</li><li>"The total delta of the values is shown in the final column": it is the per-feature difference (CF − query), not a total.</li><li>Fig 5.30: "The number of events of each type is shown for the designated graph". The table shows the counts for *both* graphs, plus the difference.</li></ul> | <ul><li>Fig 5.29: "…features of the Orders node of the two prefixes, in standardized units; the last column gives the difference (counterfactual − query)."</li><li>Fig 5.30: "…number of events of each type in the query and in the counterfactual, their difference, and the LOO estimate of each event type's impact on the query's prediction."</li></ul> |
| 20 ✅ fixed 2026-11-14 | 136, 378; Preliminaries l.444 | **"Fifteen arcs" is wrong; the order-1801 explanation has 5.** `evaluate_explanation_quality(..., edge_top_k=15)` can only keep arcs that `explain_trace_shapley` has Shapley-quantified, and those are its `top_k` arcs (5 for the order-1801 run, `explanation_quality_showcase.py` `top_k=5`). Check: the 1801 prefix has 208 arcs, and edge sparsity 97.6 % = 1 − 5/208 (15 arcs would give 92.8 %). Found 2026-11-14 while building Appendix A, whose explanations have 8 arcs (`top_k=8`). | l.378: "With the explanation fixed at ten nodes plus the viewpoint and five arcs (the arcs quantified with Shapley Values)…"; l.136: "…rather than the five arcs of the showcase"; Preliminaries l.446 likewise. All numbers stay the same; only the arc count in the wording changes. **Applied:** Preliminaries l.444 now says "the five highest-ranked arcs, i.e. the arcs whose impact was quantified with Shapley Values"; Results l.136 says "the five arcs of the showcase"; l.378 says "instead of a fixed five" and "the five arcs quantified with Shapley Values". Build clean, 121 pp. |


### New on the 2026-11-15 re-review

| # | Line | Issue | Fix |
|---|---|---|---|
| 21 ✅ fixed 2026-11-15 | 47, 51, 60, 64 | **"Best performing model" for PayOrder.** l.47/l.51 call Orders $\to$ PayOrder "the best performing regression model on the Order Management dataset". It is only better in raw hours (167.2 vs 194.9 h), which l.83 itself says cannot be compared across KPIs. Normalized by test std it is worse (0.75 vs 0.51), and so is R² (−0.317 vs 0.027; `combined_baseline_comparison.csv`). Depart vs LoadToVehicle (l.60, l.64) holds on every measure (112.0 vs 115.0 h, 0.65 vs 0.68, R² 0.304 vs 0.281), but should use the same wording. | l.47/l.51: "…for the Orders $\to$ PayOrder model, the Order Management KPI used for the running examples in this chapter"; l.60/l.64 likewise for Depart. |
| 22 ✅ fixed 2026-11-15 | 53 vs 82, Fig 5.6 | **Two values for the same HGT test MAE.** l.53 compares "157.6 hours versus 167.1 hours". 157.6 comes from the baseline table, where the HGT has 167.2 (167.18 h; l.82 also uses 167.2). 167.1 is the re-evaluation of l.51 (`diagnose_train_val_gap.py`), a different Explainer-instance run. | l.53: "(157.6 versus 167.2 hours, Figure~\ref{fig:baselines})". Keep 167.1 in the l.51 train/val/test triple. |
| 23 ✅ fixed 2026-11-15 | 41 | **Logistics sweep winners vs deployed configuration.** l.21 says the deployed Order Management models differ from the sweep winners; l.41 gives the Logistics winners ("higher learning rate", "lower learning rate and a hidden dimension value of 48") without saying that the deployed models were moved to AdamW with re-tuned learning rates (0.005 and 0.003; Models l.161, Table `tab:final_hyperparameters`). A reader comparing l.41 with the table sees learning rates that are in neither sweep value. | Add to l.41: "As described in Section~\ref{sec:models_sweep}, the deployed Logistics models keep the sweep's hidden size and number of layers, but use AdamW with re-tuned learning rates." |
| 24 ✅ fixed 2026-11-15 | 139 vs 310 | **Which elements the perturbation method covers.** l.139 (Perturbation subsection): "The presented analysis is applied to the three components of the input graph (nodes, edges and their associated feature values)". l.310: "node and edge importance are calculated exclusively through the use of the perturbation-based method [while] their associated feature values follow a different methodology" (gradient identification, Shapley quantification; Models l.196). | l.139: "The presented analysis is applied to the nodes and the edges of the input graph; feature values are covered by the gradient-based component (Section~\ref{…})." |
| 25 ✅ fixed 2026-11-15 | 166 vs Fig 5.14 | **The aggregate showcase text describes panels the figure does not have.** l.166: "measuring the impact of different node types…The graphs give a rundown of the most important elements of each kind (nodes, edges and node features)". Fig 5.14 has four panels (one per KPI) of node bars only: event types and object instances (e.g. `Customers=Riviera Robotics SAS`, `TransportDocument=td920`), not node types; there are no edge or feature panels. | "Figure~\ref{fig:agg_shapley_showcase} shows, for each KPI, the nodes (event types and object instances) with the largest mean impact over the chosen set of executions." If edge/feature aggregates are meant, point to the dashboard or to `fig:agg_input_gradients`/`fig:agg_integ_gradients` (features). |
| 26 ✅ fixed 2026-11-15 | 354 vs Fig 5.30 | **"The difference in feature values between … the Event nodes".** Fig 5.30 (and its fixed caption, l.366) shows the number of events of each type in both graphs, not event-node feature values. | "…show the difference in the feature values of the Orders node and in the number of events of each type, respectively." |
| 27 ✅ fixed 2026-11-15 | 299, 306, 310, 315, 322; Appendix A | **Naming of nodes and methods.** <ul><li>The four gradient captions say "the Order node"; l.310 and l.359 say "the Orders node" (the object type is `Orders`).</li><li>The gradient method is "Gradient $\cdot$ Input" in Results, Preliminaries (l.346–361) and Models (l.196), "Gradient×Input" in Related Works (l.106), and "InputXGradient" (Captum's class name) in the Appendix A prose (l.10, 81, 126, 246) and in the figure panels of both chapters.</li></ul> | "Orders node" in the four captions. Use "Gradient $\cdot$ Input" in all prose (Appendix A included), and say once, at l.310, that the figures label it InputXGradient. |

---

## Cross-chapter consistency

| Claim | Results | Elsewhere | Status |
|---|---|---|---|
| k-dim best on PackageDelivered | l.82 (fixed) | Conclusion l.9 (fixed) | ✓ C1 |
| HGT ≈ homogeneous GNN on 3 of 5, better on LoadToVehicle and CargoPickup | l.82 | Intro l.21 (fixed), Conclusion l.9 | ✓ |
| Deployed ≠ sweep winners | l.21, 51, 67, 74 ✓ | Models l.161 ✓; Models l.6, 104 ✗ (minor 1, N6) | ✓ here |
| Epoch-1 checkpoints | l.53 PayOrder only | ledger §1: LoadToVehicle too | ✗ minor 2 |
| Fidelity: 10 + v + 15 vs induced arcs | l.111, 136, 378 state both | Preliminaries l.446 (fixed) | ✓ |
| Shapley Values are sampled | l.120 ✓; l.198 ✓ (fixed) | Abstract, Intro, Models (fixed) | ✓ minor 11 |
| Counterfactual = retrieved similar execution | l.343–354 ✓ (fixed) | Abstract, Intro, Preliminaries, Models (fixed) | ✓ minor 10 |
| Counterfactual band (below Q₁ of the pool, lower direction) | l.343 | Models l.205, Preliminaries l.426 (fixed) | ✓ (2026-11-14: code checked, the pool is matched to ±2 events, Q₁ is computed within it, and the 5-event order 1944 qualifies) |
| Counterfactual is defined for any query prefix p′, not only the last | l.343 (5-event example) | Preliminaries l.419, Models l.205–207 | ✓ |
| Which examples reuse order 1801 | l.136 ✓ (fixed) vs l.343 | — | ✓ minor 17 |
| LOO vs GNNExplainer = equal-size metrics, not rankings | l.111 | Models l.188 (fixed), Related Works l.101 (fixed) | ✓ |
| "Global" = all-prefix view | §global ✓; l.173–194 captions and figure titles ✓ (fixed) | Conclusion l.21, Intro l.21 | ✓ minor 13 |
| Gradient figures: quantified by Shapley, not LOO | captions ✗ | Models l.196 | ✗ minor 15 |
| Global analysis exists | l.200–261 | Conclusion l.21 (fixed: no longer future work) | ✓ |
| KPI naming / remaining time | l.19–41 ✗ | Models N3, Preliminaries l.38 | ✗ minor 1 |
| Deployed Logistics lr ≠ sweep (AdamW re-tune) | l.41 ✓ (fixed) | Models l.161, Table final_hyperparameters | ✓ minor 23 |
| Features are not covered by the perturbation method | l.139 ✓ (fixed) | Models l.196 | ✓ minor 24 |
| Gradient method name | "Gradient $\cdot$ Input"; l.311 notes the figures' InputXGradient label | Prelim./Models/Related Works/Appendix A prose now all "Gradient $\cdot$ Input" | ✓ minor 27 |

## Verified (with sources)

- **Fidelity** (l.111): all 9 means and p-values, n = 47/50/50 →
  `fidelity_comparison_summary.csv`; the 3 skipped PayOrder traces → `logs/rerun_fidelity_2026-11/payorder_fidelity.log`.
- **Agreement** (l.120): medians, IQRs, min, "5 of 20 < 0.5", pooled ρ →
  `loo_vs_shapley_agreement_summary.csv` / `_per_order.csv`. Execution 871 → `loo_vs_shapley_871.csv`.
- **Depth** (l.92–93): every number → `mae_by_depth_summary.csv`; 86 % = 7409/8651 and 7413/8673.
- **Train/val/test MAEs and the mean-predictor comparison** (l.51–53, 65) → ledger §4.
- **Baselines, all five KPIs** (l.81–83, re-review) → re-rendered `combined_baseline_comparison.csv`;
  the PackageDelivered row comes from the installed recomputed CSV.
- **Global** (l.202–261): prefix counts, the 14 bar values, the stability table and its ranges →
  ledger §4. Re-review: the l.261 ranges (feature Jaccard 0.47–0.82, feature ρ 0.65–0.98, node
  Jaccard 0.05–0.36) were re-derived from the table itself. The `Depart` revisit counts (4 and 7) →
  `global_shapley_top10/*.csv`.
- **FailedDelivery** (l.266–291): the table, 13 executions, 15 % (0.146), 55/56, −18.5/−18.9, −15.9,
  medians 161/236, 312/285 and p = 2.8e-5 → `faileddelivery_check/`.
- **Prefix evolution** (l.157): ConfirmOrder +10 h early → −10 h last (PayOrder panel) ✓.
- **Order 1801** (l.378) → ledger §4.
- **Counterfactual, order 1771 → 1944** (l.332, 343, 345; re-review 2026-11-14):
  - 250.0 / 193.4 h, 20 union nodes, 18 shared, 1 + 1 unique → union-graph title.
  - Rank 1 of 3 at Δmin = 0, dissimilarity 0.363 = feat 0.318 + edge 0.023 + struct 0.023 → candidates table and breakdown chart.
  - PickItem 3 → 2, ItemOutOfStock 0 → 1 → event-type table.
  - Source: `files/explainer_outputs/order_management/order_1771_ev5_cf/`.
- **Third re-review (2026-11-15):**
  - Baselines (l.81–83, 96): mean predictor 163.2 h beats HGT 167.2, k-dim 170.4 and GBT 170.2 on
    PayOrder, and is beaten only by the homogeneous GNN 157.6 ✓; GBT tied-worst on PayOrder
    (170.2 vs 170.4) and second on CargoPickup (24.1 vs 13.3) ✓; R² 0.085 / 0.304 / 0.281 ✓.
  - l.291 matched residuals −132.0 (ReorderItem) and −95.9 h (ItemOutOfStock) → `2_2_model_effects.csv` ✓.
  - Table `tab:faileddelivery_check`: FailedDelivery's "Model, matched" (−15.9 [−39.5, 11.4]) and
    "Swap" (−15.9) are two different quantities that happen to coincide (REPORT.md l.40 and l.108) ✓.
  - Fig 5.28 candidates: 1944 (193.4 h, 0.363), 1954 (172.4 h, 0.617), 1930 (75.4 h, 0.687); four
    components feat/type/edge/struct, so "4 bar graphs" at l.343 is right ✓.
  - Fig 5.30: ItemOutOfStock 0 → 1, PickItem 3 → 2 ✓.
  - Fidelity (l.378): 11/31 nodes = 35.5 %, 5/208 arcs = 2.4 % ✓.
- **Gradient figure layout** (l.310): left = Shapley shift in hours, right = InputXGradient
  attribution. Checked by opening the figure (re-review) ✓.

### Change log — 2026-11-14: counterfactual example replaced (Fig 5.26–5.30)
- Fig 5.26 (union graph) was unreadable at order 1801's full prefix (36 nodes). The CF showcase now uses the **5-event prefix of PayOrder order 1771**. Its best counterfactual at Δmin = 0 is the 5-event prefix of order 1944: 250.0 h vs 193.4 h, dissimilarity 0.363, 20 union nodes, 18 shared, 1 query-only, 1 CF-only.
- **Why 1771 and not 1766.** 1766 (from `cf_union_examples/selection.csv`) was rejected because its top-ranked CF at Δmin = 0 (order 1937) is structurally identical, so the union graph would be all grey.
- **Other figures regenerated with it.** Figs 5.27–5.30 were regenerated from the same run, so the section stays one consistent pair. Feature dissimilarity still dominates (0.318 of 0.363), so the surrounding argument holds.
- **Text changes.** The caption, a sentence saying why a short prefix is used, and the 193.4/250.0 h and 18/20-node figures.
- **Script.** `thesis_scripts/counterfactual_showcase.py` now takes `--order-id/--n-events/--out-dir` and uses the PayOrder `kpi_event`/`graph_dir` overrides.
- **Backup.** The old PNGs are in `files/explainer_outputs/_pre_std_backup_2026-11-13/cf_showcase_order1801/`.

### Change log — 2026-11-14: Appendix A (further explanation examples)
- **What it adds.** A new `chapters/appendix_examples.tex`, wired into `dissertation.tex` through
  `\begin{appendices}`. It shows each of the four components (perturbation, gradient, counterfactual,
  metrics) on a further execution of every KPI, CargoPickup_IoT included.
- **Executions.** The median true remaining time among final prefixes, skipping the Results orders:
  - PayOrder 1974, PackageDelivered 1909, Depart 917, LoadToVehicle 915, CargoPickup 1978.
  - Counterfactual queries: 1974 (4 ev.), 1752, 864, 861, 1978. The Δmin = 0 top candidate must show
    differences on both sides; three KPIs fell back to the first test id that qualifies.
- **Gradient figures add a second row.** The top-ranked node's features, identified by |InputXGradient|
  and quantified with Shapley Values. The Logistics and CargoPickup viewpoints have a single feature.
- **Script.** `thesis_scripts/appendix_examples.py` (`--select/--collect/--render`, one KPI per process,
  seed 0, `top_k=8`). Outputs and `selection.json` / per-KPI `data.json` are in
  `figures_tables/appendix/`; logs in `logs/appendix_2026-11/`.
- **Results untouched.** The Results showcase JSONs and PNGs were verified byte-identical (md5).
- **Results l.101** now points to the appendix. That partly settles minor 8.
- **Build.** Clean, 121 pp (+24), 9 overfull boxes (unchanged), 20 short List of Figures entries.
- **Found along the way:**
  - minor 20 ("fifteen arcs");
  - `_decode_ocel_ids` labels CargoPickup's Pickupplan as `n_items`, a single-column viewpoint. The
    appendix script works around it; the dashboard is likely affected too.
  - the Explainer has no feature names for CargoPickup's Truck role one-hot.

### Change log — 2026-11-15: minors 21–27 fixed
- **21:** captions of `fig:learning_curves_om`/`_log` and l.51/l.64 now name the KPI ("for the Orders $\to$ PayOrder model, the Order Management KPI used for the running examples…"; "the CustomerOrder $\to$ Depart model, the first of the two Logistics KPIs") instead of "best performing".
- **22:** l.53 "157.6 hours versus 167.2 hours, Figure~\ref{fig:baselines}". l.51 keeps 167.1 (re-evaluation triple).
- **23:** l.41 adds that the deployed Logistics models keep the sweep's hidden size and layers but use AdamW with re-tuned learning rates.
- **24:** l.139 now covers nodes and edges only and points to the gradient component; new label `sec:results_gradient`.
- **25:** l.166 describes Fig 5.14 as per-KPI node bars (event types and object instances); feature aggregates → `sec:results_gradient`.
- **26:** l.354 "…the feature values of the Orders node and … the number of events of each type, respectively."
- **27:** "Orders node" in the two single-trace gradient captions; l.311 notes that the figures label Gradient $\cdot$ Input as InputXGradient (Captum's name); Appendix A prose (4 places) and Related Works l.106 now say "Gradient $\cdot$ Input". Figures unchanged.
- **16 (added items):** l.345 "the counterfactual is selected from among"; "the three most similar graphs in the candidate set, the first being the one shown above"; l.350 caption period.
- **Build:** clean, 121 pp, 0 errors, no undefined references, 7 overfull boxes (was 9).
- **Backups:** pre-edit copies in the session scratchpad (`results_pre_21_27.tex`, `appendix_pre_27.tex`).
- **16 (original items, later 2026-11-15):** l.41 "was set"; l.343 "broken down into its four components, one bar each"; l.310 "if they wish to compare". Build clean, 121 pp, 7 overfull.
