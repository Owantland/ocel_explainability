# Final-pass review — Chapter 4, Models

**File:** `thesis_parts/latex_template/chapters/models.tex` (212 lines). Line numbers refer to the
current working tree. They are unchanged from commit `8628549`, because the only edit replaced text
within l.198. Some of the first pass's line numbers were off, and they are corrected below; for
example, the Z-score paragraph is at l.98, not l.92.

**Review history:**
- **First pass:** 2026-11-13, at commit `8628549`.
- **Re-review (this version):** 2026-11-13, on the working tree. The chapter was read again in full,
  all 212 lines. Since the first pass it has changed only through must-fix item 7 (M1, l.198).

**Method.**
- **Facts.** `tab:final_hyperparameters` and the sweep, training and baseline paragraphs were compared
  with the ledger (`00_ground_truth.md` §1): `model_params.json`, the checkpoint shapes and the
  training logs.
- **Earlier review.** Every item still open in `models_review.md` was re-checked against the current
  text. Its majors M1, M2 and M5–M12 are resolved; M3 and M4 stay closed by the author's decision.
- **Cross-chapter.** On the re-review, every description of a framework component (§4.3) was
  re-checked against:
  - Preliminaries, after its M2 and minors 9–10 were fixed;
  - Results, including what Results actually compares between LOO and GNNExplainer;
  - the Abstract and Introduction wording fixed today.
- **Build.** Clean XeLaTeX build.

**Markers:** ✗ open, ◐ partly resolved, ✅ resolved.

## Summary

| Severity | Total | Open | Items |
|---|---|---|---|
| Critical | 0 | 0 | — |
| Major | 1 | 0 | M1 ✅ (fixed 2026-11-13, must-fix item 7) |
| Minor | 33 | 30 | 24 carried over (N1, N2 + 22 from `models_review.md`); N3–N11 new on re-review; N8–N10 ✅ (fixed 2026-11-13) |

- **Every deployed-model fact is still correct.** The hyperparameter table matches the deployed
  checkpoints in all 36 cells, and the budgets match the training logs. The baseline paragraphs state
  the Logistics baselines' older Adam configuration. The sweep paragraph separates the sweep winners
  from the deployed values.
- **The framework description now matches Preliminaries and Results on the counterfactual band**
  (l.205 vs Preliminaries l.426, both fixed) and **on the aggregate gradient scope** (l.198 vs Results
  l.326).
- **What the re-review adds.** The re-review finds no factual errors. Its main new findings are
  §4.3 wording that oversells what the components do, of the kind already fixed in other chapters:
  - counterfactual "changes … that change the prediction" and "the element driving the difference"
    (N8);
  - "full" and "fully quantified" Shapley Values (N9);
  - a GNNExplainer "ranking" comparison that Results does not make (N10).

---

## Major

### M1. The aggregate gradient explanation was described as something the code does not produce (l.198). ✅ fixed 2026-11-13 (must-fix item 7)

- **Now.** "…at an aggregate level the component averages the attribution of each feature over the
  final prefixes of a sample of test executions." The next sentence keeps the aggregate Shapley
  quantification.
- **Checked against Results.** This agrees with Results l.326 ("over the final prefixes of the
  sampled test executions") and with the code (`explainer.py` aggregate feature attribution).

---

## Minor

### New on re-review

| # | Line | Issue | Fix |
|---|---|---|---|
| N3 | 18, 49, 59 | **The KPIs are described as total durations.** For example, "Elapsed time from Orders to PackageDelivered, which identifies the time from the creation of the order until the delivery of the final package". The next sentence (l.18) says the label is the *remaining* time from each prefix's last event. A reader meets two definitions of the same KPI in consecutive sentences. Results minor 1 has the same problem: three naming conventions, "Elapsed time from". | Name and define the KPIs as remaining time. For example, l.18: "The KPIs chosen were Orders $\to$ PackageDelivered, the time remaining until the last package of the order is delivered, and Orders $\to$ PayOrder, the time remaining until the order is paid." Do the same at l.49 and l.59, and use the same names in Results. |
| N4 | 18, 88 | **Two cross-references point to the wrong definition.** l.18 cites `def:ocel_kpi` for "the remaining time … until the *last* occurrence of the KPI's target activity", but that rule is in the "Remaining Time to an Activity" description (Preliminaries l.38). l.88 cites `def:ev_ob_graph` for the directly-follows event-to-event arcs, but those arcs are defined in `def:proc_exec` (Preliminaries l.143); the event–object graph has no event-to-event edges. | l.18: `Section~\ref{sec:dataset_event_logs}` (or label the description item). l.88: `Definition~\ref{def:proc_exec}`. |
| N5 | 55 | **Typos.** "…are left out.The general…" has a missing space. "is detailed promptly" should be "below". | "…are left out. The general process pipeline is detailed below…" |
| N6 | 104 | **"By using a hyperparameter sweep it is possible to identify the best hyperparameters to use"** conflicts with l.161, which says the deployed configuration "is not always the sweep's winner". This is the same issue fixed in Results M1. | "…a hyperparameter sweep guides the choice of hyperparameters (Section~\ref{sec:models_sweep}), before a training and validation loop is performed." |
| N7 | 163 | **Redundant.** "the logistics dataset … also searched for an optimal number of layers greater than 2, specifically among the values 3, 4, and 5" repeats l.51 and l.161. Carried minor 14 covers the rest of this paragraph. | Delete the first sentence, and keep the 1-layer reachability remark and the (corrected) priors sentence. |
| N8 ✅ fixed 2026-11-13 | 183, 209 | **The counterfactual is presented as causal or actionable.** l.183 says the framework explains "the ways in which those predictions can be changed through changes in the input data". l.209 says "the stakeholder is able to identify the element driving the difference". The component retrieves a similar *real* execution and lists how it differs. It does not show that changing those elements would change the prediction. This is the same issue as Abstract M1, Introduction minor 1, Preliminaries minors 7 and 9, and Conclusion minor 2. | l.183: "…and how its prediction compares with those of similar executions." l.209: "…the stakeholder can see which elements differ between the two executions and which dissimilarity component accounts for most of the difference." |
| N9 ✅ fixed 2026-11-13 | 186–187 | **"Full" Shapley Values.** The text says "reduce the explanation space where the full Shapley Values method needs to be applied" and "then their impact is fully quantified". The values are sampled (ApproShapley, Preliminaries `def:Shapley_approx`), the same point as Abstract minor 9 and Introduction minor 7. l.187 also says "their calculated impact on the prediction should they be removed", which describes LOO, not the Shapley value (average marginal contribution). | "…the space over which Shapley Values need to be estimated… and their impact is then quantified with Shapley Values." l.187: "…and their Shapley Value, i.e. their average contribution to the prediction, in hours". |
| N10 ✅ fixed 2026-11-13 | 188 | **"The ranking of node-importance obtained through this explanation method is also shown in comparison to GNNExplainer's ranking as a validation check."** Results does not compare rankings. It compares the two methods' explanations at equal size on characterization and edge sparsity (Results l.111, `fig:loo_comparison`), and Related Works l.101 describes it the same way. | "This explanation is also compared against GNNExplainer's at equal explanation size, using the metrics of Section~\ref{sec:dataset_metrics}, as a validation check (Chapter~\ref{chp:results})." |
| N11 | 100 | **"Future work may follow a global approach, similar to the one proposed by de Leoni & Volpato"**: "global" now also names the thesis's own *global explanation view* (Results §global, Conclusion). The Conclusion now uses "process-level predictions, in the global predictive monitoring setting of de Leoni & Volpato". | Optional: "a global, process-level prediction approach (global predictive monitoring), as proposed by de Leoni \& Volpato…", to match the Conclusion. |

### Carried over (all still open)

| # | Line | Issue | Fix |
|---|---|---|---|
| N1 | 147 / 167–168 | CargoPickup's 30/4 budget is in the table but never explained. The training logs confirm it (23 epochs, best epoch 19). l.167 justifies 30/4 by alignment with Smit et al., which covers Order Management only. | "CargoPickup\_IoT keeps the default budget of 30 epochs and patience 4." |
| N2 | 180 | The depth hypothesis ("heterogeneous models would outperform the baselines significantly at greater prefix depths") is never answered in this chapter. Results l.92–93 show the clearest support for CargoPickup\_IoT, where the gap widens with depth. For LoadToVehicle the HGT has the lowest MAE of the graph models in every bin. Elsewhere the ordering depends on the KPI rather than the depth. | Add "(tested in Section~\ref{sec:results_baselines})", or leave the answer to Results and the Conclusion. |
| 1 | 6 | "an overview of the pre-processing done … best possible hyperparameters". A sweep is not pre-processing, and "best possible" conflicts with l.161 (see N6). | "…an overview of the hyperparameter search and of the comparison against baseline models…" |
| 2 | 20 | "few, well-connected items" | "object types" |
| 3 | 51 / 168 | "regardless of training budget" vs "at patience 4 the model undertrains" read as competing explanations. | Say once: depth fixed reachability, the budget fixed undertraining. |
| 4 | 61 | "two of its object types are shared resources" | Name the rule that handles each type (Truck: time window; Cargo: "no other plan"). |
| 5 | 66 | Hard-coded "Section 2.1.1" | `Section~\ref{…}` (the OCEL concepts are in `chp:relatedWorks` §2.1.1 / Preliminaries `sec:dataset_OCEL`) |
| 6 | 66, 68 | `object\textunderscore packages` | `object\_Packages` |
| 7 | 98 | The Z-score description is incomplete. | "per node type and feature, using training-set statistics only; the label is standardized likewise" |
| 8 | 66, 69, 104 | `sec:dataset_OCEL` is cited for the processing procedure. | Point to `def:proc_exec_impl` / `sec:dataset_data_processing`. |
| 9 | 115, 123 | "two metrics were employed", but three are listed. "Root Mean Square" (l.115) vs "Root Mean Squared" (l.123). | "three metrics"; use one spelling. |
| 10 | 119–132 | `center` + `\\` around inline math | `\[ … \]` |
| 11 | 128 | The R² explanation does not say it is negative when the model is worse than the mean. | Add it. Results reports negative R² (PayOrder: all five models; PackageDelivered: k-dim/Mean/GBT; CargoPickup: all baselines). |
| 12 | 139 | Table caption | "Order Management (both KPIs)"; mention batch size 16. |
| 14 | 163 | "priors taken from Smit et al.'s and de Leoni & Volpato's"; "It's" | Keep only what informed the grid (Smit: smaller hidden sizes for Logistics); "It is". |
| 15 | 167 | "the training and testing the model's predictions was able to begin"; "L1Loss" | "training and testing could begin"; "an L1 loss on the standardized label" (+ ReduceLROnPlateau and clipping, optional) |
| 16 | 186 | "most impactful features in the input graph" | "elements (nodes, arcs and node features)" |
| 17 | 188 | "[0,1]-bounded attention weight"; "can't provide edge importance on a natively heterogeneous model" | "sigmoid-bounded soft mask over node features"; "PyTorch Geometric's GNNExplainer cannot learn an edge mask for HGTConv" (matches Related Works l.101). See also N10. |
| 18 | 192 | "zero-vector substitution" | Add "(the training mean after standardization)". |
| 19 | 194, 196 | Unicode "Gradient ⋅ Input" in a heading → 1.2 pt overfull box | `Gradient~$\cdot$~Input` with `\texorpdfstring` |
| 20 | 196 | "it carries no dimensional value" | "it is expressed in standardized-label units" |
| 23 | 163, 188, 209 | Contractions: "It's", "can't", "They're" (×2 at l.209) | Expand. |
| 24 | 212 | "how effective the proposed explanation is at assessing the model's functionality" | "how faithfully the explanation reflects the model's behaviour"; reference Definition~\ref{def:fidelity}, which now states both explanation sizes (Preliminaries l.446). |
| T | §4.3 | "stakeholder" (7×), "end user" (2×) and "user" are used interchangeably. | Pick one ("stakeholder"). |

#13 is now N1, and #21 became M1 (fixed). #22 was resolved earlier. The terminology row (T) was a note in the old review and is counted as one minor.

---

## Cross-chapter consistency

| Topic | Models | Other chapter | Status |
|---|---|---|---|
| Deployed ≠ sweep winners | l.161 ✓; l.6, l.104 ✗ | Results l.21, 51, 67, 74 ✓ (fixed) | ◐ minor 1, N6 |
| KPI = remaining time | l.18 (label) ✓; l.18/49/59 (names, descriptions) ✗ | Preliminaries l.38 ✓; Results minor 1 | ◐ N3 |
| Logistics baselines' optimizer | l.174/176 ✓ | Results silent | ✓ (optional mention in Results) |
| Aggregate gradient scope | l.198 ✓ | Results l.326 | ✓ M1 |
| Aggregate LOO+Shapley (flat / normalized) | l.190 ✓ | Results l.202 ✓; Preliminaries `def:global_pool` ✓ | ✓ |
| Counterfactual band (lower default; Q₁ and the query; Δmin; κ) | l.205 ✓ | Preliminaries l.426 ✓ (fixed); code ✓ | ✓ |
| Counterfactual = retrieval, not causal | l.183, l.203–209 ✓ (fixed) | Abstract, Intro, Preliminaries ✓ (fixed) | ✓ N8 |
| Shapley Values are sampled | l.186–187 ✓ (fixed) | Preliminaries `def:Shapley_approx`; Abstract/Intro ✓ (fixed) | ✓ N9 |
| LOO vs GNNExplainer comparison | l.188 ✓ (fixed: equal size, metrics) | Results l.111; Related Works l.101 ✓ | ✓ N10 |
| Four framework components | l.183 ✓ | Intro l.17, Abstract, Results l.101 ✓ | ✓ |
| Fidelity explanation size (10 + v + 15 / induced) | l.212 (implicit) | Preliminaries l.446 ✓ (fixed); Results l.111/378 ✓ | ✓ |
| Global prediction (de Leoni & Volpato) as future work | l.100 | Conclusion l.21 (process-level wording) | ◐ N11 (optional) |

## Verified (with sources)

- **`tab:final_hyperparameters`:** every cell → `model_params.json` + state-dict shapes + training
  logs (ledger §1).
- **Sweep grid (l.161):** {8…256} / {8…64} for Logistics, {1e-3, 1e-2}, layers {3,4,5} → as verified
  in models_review M1; the sweep DBs were restored from `_pre_resweep_backup`.
- **l.174/176 baselines:** lr 0.01 / 0.001 for Logistics, hidden/layers = HGT → ledger §1.
- **GBT settings (l.178):** 300 trees, depth 4, lr 0.05, subsample 0.8 → `baselines.py` (models_review
  M11).
- **Dataset table (l.32–34):** CargoPickup 1680 traces = 2000 − 320 (l.61) ✓; Order Management's six
  object types match l.11–16 ✓.
- **Counterfactual band (l.205):** `explainer.py` l.2149–2229, `direction='lower'` default (re-review).
