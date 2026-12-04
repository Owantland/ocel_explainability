# Final-pass review — Chapter 6, Conclusion

**File:** `thesis_parts/latex_template/chapters/conclusion.tex` at commit `8628549` (24 lines). Line
numbers refer to that version. **Nothing in the thesis was changed.** This chapter has not had a
review file of its own before.

**Re-review: 2026-11-15**, on the working tree (still 24 lines; line numbers valid). The chapter was
read again in full against the current Results (after minors 16–27), Appendix A and
`combined_baseline_comparison.csv`.
- **Status of the first pass:** C1 ✅ and M1 ✅ (must-fix items 2 and 3, applied 2026-11-13; l.9 and
  l.21 read as proposed). M2 and minors 1–4 are still open, unchanged in the text.
- **New:** one major (M3) and minors 5–11. Several come from material added after the first pass
  (Appendix A, Results minors 21–27), which the Conclusion does not yet reflect.
- **Build:** not affected (no edits).

**Method.** Every factual, quantitative or comparative claim was checked against the ledger
(`00_ground_truth.md`) and the final Results wording. Scope statements (KPIs, datasets, components)
were checked against Results l.101 and the Introduction.

## Summary

| Severity | Total | Open | Items |
|---|---|---|---|
| Critical | 1 | 0 | C1 ✅ (k-dim "best on PackageDelivered") |
| Major | 3 | 0 | M1 ✅ (global view listed as future work), M2 ✅ 2026-11-15 (method-validation results + scope incl. Appendix A), M3 ✅ 2026-11-15 (PayOrder model no better than the mean predictor) |
| Minor | 11 | 0 | 1–4 carried over (✅ 2026-11-15); 5–11 new on the 2026-11-15 re-review (all ✅ same day) |

**No critical or major item is open** (M2 and M3 fixed 2026-11-15). All 11 minors are fixed too (2026-11-15).
**The Conclusion has no open item.**

---

## Critical

### C1. "Smit et al.'s k-dimensional GNN is in turn the best graph-based model on PackageDelivered" (l.9). ✅ fixed 2026-11-13 (must-fix item 2; re-checked 2026-11-15, l.9 reads as proposed)

- **What the corrected numbers say.** It is false: the published PackageDelivered row was scored on
  PayOrder's test set (ledger §3; Results C1). On the PackageDelivered test split the k-dim GNN is
  the worst graph model (245.3 h vs HGT 194.9 h).
- **What still holds.** "overlapping confidence intervals on three of those four KPIs and a clear
  advantage only on LoadToVehicle" (PackageDelivered CIs 183.5–206.5 vs 184.7–207.7), and "no single
  architecture is a consistent winner" (HomoGNN better on PayOrder).
- **Fix.** Replace the clause with: "…and a clear advantage only on LoadToVehicle, while the homogeneous
  model is ahead on PayOrder, so no single architecture is a consistent winner; Smit et al.'s
  k-dimensional GNN trails the heterogeneous model on every KPI."
  - The last clause is true on all five aggregates after the fix: PayOrder 170.4 vs 167.2,
    PackageDelivered 245.3 vs 194.9, Depart 120.4 vs 112.0, LoadToVehicle 118.4 vs 115.0, CargoPickup
    58.3 vs 13.3.

---

## Major

### M1. Future work proposes "a global, cross-trace view … rather than the current local-only implementation" (l.21). ✅ fixed 2026-11-13 (must-fix item 3; l.21 now proposes process-level predictions, per-bar support and automatic checks against the log, and keeps HTGExplainer)

- **Why it is wrong.** The thesis now contains exactly that: the holistic last-event view (Results
  l.169–198) and the all-prefix global analysis with a stability check (`sec:results_global_allprefix`).
  l.18 of this chapter even discusses its stability.
- **Fix.** Replace it with a future-work item that the results actually motivate, for example:
  - showing per-bar support (number of executions) to the stakeholder, which Results l.261 recommends;
  - pairing global explanations with automatic checks against the log (Results l.293: "which the
    framework does not perform automatically");
  - keep the HTGExplainer/DGL sentence.

### M2. The method-validation results are not summarized (l.12). ✅ fixed 2026-11-15

- **What the text says.** "The experimental evaluation showed that LOO analysis could be used as an
  efficient way of identifying impactful elements…". The evidence (Results l.111–120) is not given.
- **What the evidence is.** At equal size, LOO's characterization is significantly higher than
  GNNExplainer's on all three KPIs tested. Its ranking agrees with full Shapley values (median
  per-execution ρ 0.75–0.90). LOO understates the magnitude of redundant elements, which is why the
  Shapley quantification step is kept.
- **Fix.** One sentence with these three facts.
- **Also l.12.** "with worked examples and method comparisons on the four Order Management and
  Logistics KPIs" → the method comparisons use **three** KPIs (PayOrder, Depart, LoadToVehicle), and
  the gradient, counterfactual and metrics examples use PayOrder only.
- **Update 2026-11-15 (Appendix A).** The scope clause is now also incomplete in the other direction:
  Appendix A shows every component on one execution of each of the five KPIs, CargoPickup\_IoT
  included. Suggested clause: "…with method comparisons on three KPIs (PayOrder, Depart,
  LoadToVehicle), worked examples of every component on all five KPIs (Chapter~\ref{chp:results} and
  Appendix~\ref{app:examples}), and a global analysis over all prefixes of all five."

### M3. The Conclusion never says that the PayOrder model is no better than the mean predictor (l.9, l.18). ✅ fixed 2026-11-15 (new the same day)

- **What the text says.** l.9 compares the HGT only with the other graph models; l.18 says the models
  "are not shown to outperform existing state-of-the-art approaches".
- **What Results shows.** On PayOrder the HGT's all-prefix MAE (167.2 h) is *worse* than the mean
  predictor's (163.2 h), with R² −0.32 (`combined_baseline_comparison.csv`; Results l.81, l.96).
  PayOrder is the KPI of every Results running example (order 1801, counterfactual 1771).
- **Why it matters.** Results l.98 justifies the framework's evaluation by the model making "working,
  non-trivial predictions". A reader of only the Conclusion would not learn that this does not hold on
  all-prefix MAE for the KPI used for most examples. "Not better than the state of the art" is much
  weaker than "not better than a constant".
- **Fix.** l.9, after "…so no single architecture is a consistent winner": "On PayOrder, none of the
  graph models is better than predicting the training mean." Optionally, at l.18: "…in particular, the
  explanations of PayOrder describe a model whose overall error is no lower than a constant
  predictor's; they show what that model responds to, not what drives the process." (The last-event
  MAE, 98.0 vs 150.0 h, is better than the mean's; it can be cited for balance.)

---

## Minor

| # | Line | Issue | Fix |
|---|---|---|---|
| 1 ✅ fixed 2026-11-15 | 12 | "Characterization and sparsity are shown to help the stakeholder understand how well the given explanation is at identifying…" (grammar) | "…how good the explanation is at identifying…" |
| 2 ✅ fixed 2026-11-15 | 15 | "identify key features in the process that can lead to reductions in the time": the counterfactual retrieves a similar *real* execution with a lower prediction; it does not establish what *leads to* a reduction | "…identify how a similar execution with a lower predicted remaining time differs from theirs" |
| 3 ✅ fixed 2026-11-15 | 18 | "HGExplainer and HTGExplainer … (specifically for link-prediction/recommender-systems tasks and a failed port from DGL into PyTorch respectively)" is hard to parse | Split it into two short sentences |
| 4 ✅ fixed 2026-11-15 | 18 | "it also has a high computational cost" (subject "Shapley Values" is plural) | "they also have" |

### New on the 2026-11-15 re-review

| # | Line | Issue | Fix |
|---|---|---|---|
| 5 ✅ fixed 2026-11-15 | 6 | **Counterfactual oversold in the opening paragraph.** "…as well as how changing different elements in the input can lead to other desired outputs." The counterfactual retrieves a similar *real* execution with a lower prediction; it does not show that changing an element leads to that output. Same issue as minor 2 (l.15), and as the fixes already applied in the Abstract (M1), Introduction (minor 1), Preliminaries (7, 9), Models (N8) and Results (minor 10). | "…as well as how a similar execution with a lower predicted remaining time differs from theirs." |
| 6 ✅ fixed 2026-11-15 | 12 | **Appendix A's findings on the gradient and metrics components are not reflected.** l.12: gradient methods "identify the most impactful elements", and the identifiers plus Shapley give "a comprehensive set of input elements". Appendix A (summary, l.244–249) finds that Gradient $\cdot$ Input and Integrated Gradients agree with Shapley on the sign of the larger feature effects but not always on small ones, and can disagree with each other (PackageDelivered, Depart); characterization ranges from 0.110 (CargoPickup\_IoT) to 1.000 (Depart). | Replace "comprehensive" with "a ranked set"; add: "The gradient methods agree with the Shapley Values on the larger feature effects but not always on small ones, and the explanation metrics vary widely between executions (characterization from 0.11 to 1.00 in Appendix~\ref{app:examples}), which is why they are shown with every explanation." |
| 7 ✅ fixed 2026-11-15 | 6, 9, 18 | **Missing citations.** <ul><li>l.6 "research has shown that process stakeholders will only adopt methodologies they feel they can trust": no citation (the Introduction, l.11–14, cites `mehdiyev2025` for adoption).</li><li>l.9 "Smit et al.'s k-dimensional GNN": no `\cite{smit2024}`.</li><li>l.18 "HGExplainer and HTGExplainer": no `\cite{mika2023}` / `\cite{li2023}` (li2023 appears only at l.21).</li></ul> | Add the citations, or cite the Introduction's source at l.6. |
| 8 ✅ fixed 2026-11-15 | 9 | **"the homogeneous model is ahead on PayOrder"** sits right after "overlapping confidence intervals on three of those four KPIs", and PayOrder is one of those three (HGT [159.3, 174.5] vs homogeneous [150.2, 164.5]). | "…while the homogeneous model has a lower error on PayOrder, in every depth bin, although its interval overlaps the heterogeneous model's". |
| 9 ✅ fixed 2026-11-15 | 18 | **KPI naming.** "Order Management's \"Orders to PayOrder\"" | "Order Management's Orders $\to$ PayOrder KPI" (Results minor 1, Models N3). |
| 10 ✅ fixed 2026-11-15 | 18 | **Two limitations stated in Results are missing.** <ul><li>LOO understates the magnitude of redundant elements (Results l.120), the reason Shapley quantification is kept. (Can go into the M2 sentence instead.)</li><li>Removing a single event node leaves the running activity counts in later event nodes untouched, so node bars may understate how much the model relies on an event (Results l.291).</li></ul> Also, the split-sensitivity limitation cites only PayOrder; CargoPickup\_IoT's test-target std shrinking 101.6 → 25.7 h (Results l.83) is a second, stronger instance. | One sentence for the removal-baseline caveat; add CargoPickup\_IoT as a second example of split sensitivity. |
| 11 ✅ fixed 2026-11-15 | 24 | **Closing sentence oversells.** "…the framework provides a comprehensive look at the driving forces behind the predictive model." The thesis's own evidence is more qualified: the explanations describe the model's associations, not the process (l.18), and their faithfulness varies (minor 6). | "…the framework shows which elements the model's predictions respond to and by how much, and how faithful each explanation is." |

---

## Cross-chapter consistency

| Claim | Conclusion | Source | Status |
|---|---|---|---|
| 3 datasets, 5 KPIs, one HGT per KPI | l.9 | Intro l.19, Abstract, Results ✓ | ✓ |
| HGT ≈ HomoGNN, CIs overlap on 3 of 4 OM/Logistics KPIs | l.9 | `combined_baseline_comparison.csv` + recomputed PackageDelivered | ✓ |
| k-dim best on PackageDelivered | l.9 | — | ✓ C1 fixed (k-dim trails HGT on every KPI) |
| PayOrder HGT worse than mean predictor | l.9, l.18 ✓ (fixed) | Results l.81, l.96; CSV 167.2 vs 163.2 | ✓ M3 |
| Scope of the worked examples | l.12 ✓ (fixed: 3 KPIs for comparisons, all 5 for examples) | Results l.101, Appendix A (all five) | ✓ M2 |
| Counterfactual = retrieved similar execution | l.6 ✓, l.15 ✓ (fixed) | Abstract, Intro, Prelim., Models, Results (fixed) | ✓ minors 2, 5 |
| Gradient methods vs Shapley | l.12 ✓ (fixed) | Appendix A summary | ✓ minor 6 |
| CargoPickup: HGT error < half of HomoGNN's; low MAE reflects narrow test spread | l.9 | 13.3 vs 28.7; std 25.7 | ✓ (see Results C1 for the normalized-MAE wording) |
| Global view is future work | l.21 | Results §global | ✓ M1 fixed |
| FailedDelivery: model cue, paid later in data | l.18 | `tab:faileddelivery_check`, Mann-Whitney p = 2.8e-5 | ✓ |
| Node-level global rankings sample-sensitive, features stable | l.18 | `tab:global_stability` | ✓ |
| PayOrder validation split less variable | l.18 | 135.8 vs 219.6 h (Results l.52) | ✓ |
| Models not better than state of the art | l.18 | Results l.96 | ✓ |

### Change log — 2026-11-15: M2 and M3 fixed
- **M3, l.9:** added "On PayOrder, moreover, none of the graph models is better than predicting the training mean over the entire prefix set (167.2 hours for the heterogeneous model against 163.2 hours for the mean predictor), although the heterogeneous model is clearly better on the last-event prefixes (98.0 versus 150.0 hours)." Source: `combined_baseline_comparison.csv` (MAE_all 167.18/163.23, MAE_last 97.96/149.99).
- **M3, l.18:** added "It does, however, qualify what the PayOrder examples show: they explain what a model whose overall error is no lower than a constant predictor's responds to, not what drives the process."
- **M2, l.12 scope:** "with method comparisons on three KPIs (PayOrder, Depart and LoadToVehicle), worked examples of every component on all five KPIs (Chapter~\ref{chp:results} and Appendix~\ref{app:examples}), and a global analysis over all prefixes of all five."
- **M2, l.12 evidence:** one sentence on LOO vs GNNExplainer (significantly higher characterization on all three KPIs at equal size), LOO–Shapley agreement (median per-execution ρ 0.75–0.90), and one on LOO understating redundant elements as the reason Shapley is kept. This also covers the first bullet of minor 10.
- **Build:** clean, 121 pp, 0 errors, no undefined references, 7 overfull boxes (unchanged).
- **Backup:** `conclusion_pre_M2_M3.tex` in the session scratchpad.

### Change log — 2026-11-15: minors 5–11 fixed
- **5, l.6:** "…as well as how a similar execution with a lower predicted remaining time differs from theirs."
- **6, l.12:** "a comprehensive set" → "a ranked set"; new sentence after the metrics sentence: gradient methods agree with Shapley on larger effects but not always on small ones; characterization 0.11–1.00 in Appendix A, which is why the metrics accompany every explanation.
- **7:** l.9 `\cite{smit2024}`; l.18 `\cite{mika2023}`, `\cite{li2023}`. l.6: no source in `references.bib` supports "research has shown that stakeholders will only adopt methodologies they feel they can trust" (the Introduction makes the same point uncited), so the claim was reworded instead of cited: "…since process stakeholders are unlikely to act on predictions they cannot understand or trust." **Add a citation here if a source is found.**
- **8, l.9:** "the homogeneous model has a lower error on PayOrder, in every depth bin, although its interval overlaps the heterogeneous model's".
- **9, l.18:** "Order Management's Orders $\to$ PayOrder".
- **10, l.18:** new sentence on the single-node removal leaving running activity counts untouched; CargoPickup\_IoT added as a stronger split-sensitivity instance (target std 101.6 h train → 25.7 h test, Results l.83). The LOO-redundancy bullet was covered by M2.
- **11, l.24:** "…the framework shows which elements the model's predictions respond to and by how much, and how faithful each explanation is."
- **Build:** clean, 121 pp, 0 errors, no undefined citations/references, 7 overfull boxes (unchanged).
- **Backup:** `conclusion_pre_minors_5_11.tex` in the session scratchpad.

### Change log — 2026-11-15: minors 1–4 fixed
- **1, l.12:** "how well the given explanation is at" → "how good the given explanation is at".
- **2, l.15:** the counterfactual "retrieves a similar real execution with a lower predicted remaining time"; the stakeholder can "identify how a similar execution with a lower predicted remaining time differs from theirs, and which of those differences are worth examining further with the factual explanations". The first sentence's "identify changes in the process that can lead to a desired change" was oversold too and was rewritten with it.
- **3, l.18:** split into three sentences, worded as in Related Works (l.132, l.161): HGExplainer has no open-source implementation and targets link prediction / recommender systems; HTGExplainer is DGL-based and the port to PyTorch Geometric was unsuccessful.
- **4, l.18:** "it also has" → "they also have".
- **Build:** clean, 121 pp, 0 errors, no undefined citations/references, 7 overfull boxes.
- **Backup:** `conclusion_pre_minors_1_4.tex` in the session scratchpad.
