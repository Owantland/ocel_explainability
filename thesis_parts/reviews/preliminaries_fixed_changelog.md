# Changelog: `preliminaries_fixed.tex` vs `chapters/preliminaries.tex`

The corrected copy is a drop-in replacement: same chapter and sections, and every original `\label` is
kept. Three labels are new: `def:proc_exec_impl`, `def:hgt` and `def:global_pool`. Changed lines carry
`% FIX #n` (item n of `preliminaries_equations_review.md`) or `% ADD Mn` (missing equation n). The real
chapter was not edited.

How to adopt it: `cp thesis_parts/reviews/preliminaries_fixed.tex thesis_parts/latex_template/chapters/preliminaries.tex`.
The `%` markers can stay or be removed. They have no effect on the output.

## Validation summary (2026-11-12)

The code was checked with a read-only script, `validate_fixed.py` in the session scratchpad. It ran on the
Order Management test set (2,541 prefixes) unless stated otherwise. **16/16 checks passed.**

| Check | Definition | Result |
|---|---|---|
| Executions rebuilt from SQLite with the new definition vs `ProcessGeneration.related_nodes()` | def:proc_exec_impl | 25/25 OM and 25/25 Logistics executions identical, both objects and events |
| Executions overlap | FIX #9 | 23 (OM) and 8 (Logistics) events belong to more than one of the first 25 executions |
| elapsed + y = t(last PayOrder) − t(start) | FIX #3 | all 2,541 prefixes, max err 8e-5 h; no events after the target in `ev_log.csv` |
| No prefix contains the target event | FIX #10 | 0/2,541 |
| Target clipped at 0 | FIX #3 | min 0.20 h |
| Shapley efficiency Σφ = val(M) − val(∅) | ADD M7 | −58.6846 h = −58.6846 h |
| LOO = marginal at M∖{v_j}; viewpoint never perturbed | ADD M7, FIX #15 | −31.1350 h = −31.1350 h; viewpoint absent from 63 LOO nodes |
| Edge Shapley deletes single directed edges | FIX #17 | Σφ_edges = deletion effect = 7.0615 h; candidate e.g. `(Events, rev_to, Orders)` |
| Fidelity⁺/⁻, characterization, node/edge sparsity recomputed from the new formulas | FIX #29, #30 | identical to `evaluate_explanation_quality` on 3 graphs (\|A\| directed = 132/158/180) |
| D ∈ [0,4], components in [0,1], asymmetry | FIX #28 | max D 3.445; max \|D(p,p′)−D(p′,p)\| 0.026; 0/780 pairs exactly symmetric |
| HGT layer recomputed by hand from def:hgt | ADD M2 | max abs err 2.4e-7 vs `HGTConv` |
| Model wrapper (PReLU projection → L × [HGT, PReLU] → linear head) | ADD M2 | exact (err 0) |
| Gradient·Input on the raw z-output of viewpoint index 0 | FIX #20, #21 | Captum = manual x·∂Φ_z/∂x (err 0) |
| IG completeness, zero baseline, z-units | FIX #22 | ΣIG −0.5455 vs Φ_z(X)−Φ_z(0) −0.5457 (= −119.8 h after × σ_y) |
| Pooled mean of δ/w and top-20 selection, flat and norm_total, nodes and features | ADD M4 | matches `loo_pooled_*.csv` to 1e-14; top-20 identical; all bars inside the top-20 |

**Compile check.** The copy was swapped into a scratchpad build of the full thesis (`latexmk -xelatex`):
- exit 0 and 0 errors;
- no undefined or multiply defined references;
- overfull boxes: 21, down from 22 in the original build.

**Diff check** (`git diff --no-index -w`): 47 hunks. 43 carry a marker. The other 4 are intended minor
edits, listed under "Unmarked edits" below.

**Two corrections to the earlier review, found during validation:**
- **Item 22.** Captum 0.9.0's `IntegratedGradients` uses a 50-point **Gauss–Legendre** quadrature by
  default, not a Riemann sum. The copy says Gauss–Legendre.
- **Item 29.** In `evaluate_explanation_quality`, the viewpoint node is part of m_N, so Fidelity⁺ **also
  zeroes the viewpoint's features** (explainer.py:253, 260–263). The review's snippet wrote
  "m_N∖{v}". The copy follows the code, and the numeric check confirms it.

**One addition to the review.** The norm_total runs use pooling `flat_distinct`
(`thesis_scripts/global_shapley_methods_showcase.py:116`). Selection is still flat, but the Shapley
revisits are spread over distinct executions. def:global_pool states this rule for each variant.

## Changes by item

| Item | Original line | Change | Validated against |
|---|---|---|---|
| 1 | 19 | Tr ⊆ E\*; each event belongs to exactly one trace | Galanti et al. (source definition) |
| 2 | 30, 32 | stray "."; index range 1 ≤ i ≤ \|τ\| | — |
| 3 | 35–39 | remaining time **to the last occurrence of the target activity a\***, clipped at 0; lists the 5 target activities | `train_test_builder.py:31–45`, `hetero_graphs.py:142–147, 238`, `files/config.yml` `kpi_event`; numeric check |
| 4 | 41–48 | forecast 𝒯_L(τ_T, k), which depends on the unknown suffix; removes stray `\\`; adds "as follows" | — |
| 5 | 97–117 | 𝒬 defined once; π_trace sentence rewritten; tuple displayed with `multline*` (fixes a 237 pt overflow) | — |
| 6 | 125 | edges are qualified unordered pairs ({x,y}, s), written {x,s,y} | — |
| 7 | 129 | dist: (O∪E)×(O∪E) → ℕ₀∪{∞}, shortest-path length | — |
| 8 | 133–137 | quantifier ∀o′ ∈ O∖{o}; o ∈ O′; items as `itemize`; arcs = directly-following events per object | `ocel_generator.py:355–358, 386–392` |
| 8 (new) | after 138 | **def:proc_exec_impl**: bounded O2O traversal with U = `unique_ids`, d = `added_depth`, private vs shared types; sentence on the CargoPickup truck window | `process_generation.py:154–383`; numeric check (25+25 identical) |
| 9 | 140 | "connected subgraph"; executions may share objects and events | numeric check |
| 10 | 147–153 | A′ uses set notation; one prefix per event strictly before the target event; p′ instead of p̄ | `hetero_graphs.py:142–147, 165–240`; numeric check |
| 11 | 157 | K returns one value per viewpoint object; 𝒲_k defined; 𝒲_k = ℝ≥0 here | `hetero_graphs.py:274–301`, `model_classes/HGT.py:38` |
| 12/13 | 162, 169–174 | label is K(p,t) with p′ = Prefix(p,t), computed from p′; 𝒟 is a multiset; missing full stop | — |
| 14 | 182–187 | iteration index k; `align*` display; AGGREGATE over a multiset | — |
| M2 | after 187 | **def:hgt** (per-head relation-specific K/V maps, prior μ, softmax over all incoming edges, GELU, sigmoid skip) plus the model wrapper equations | `model_classes/HGT.py`; PyG 2.8.0 `HGTConv` source; numeric check (2.4e-7) |
| M1 | start of §3.4 | z-normalization and de-normalization Φ = σ_y Φ_z + μ_y; "0 = training mean" | `explainer.py:46`, `models.tex:76` |
| 15 | 201–202 | v_j ≠ v; zero = training mean; Φ(·)[v]; arc LOO definition | `explainer.py:339–355, 360–381`; numeric check |
| 16 | 212–213 | X = {x_j ∣ v_j ∈ p}; M∖S; **0**; Φ(·)[v] | `explainer.py:484–505` |
| 17 | 220 | arc value function (deletion); each direction is a separate element | `explainer.py:547–571, 368–381`; numeric check |
| M7 | after 220 | efficiency, and LOO as a single marginal | `explainer.py:416–482`; numeric check |
| 18 | 226–227 | φ̂(v_j); exact efficiency of ApproShapley | `explainer.py:416–482` |
| M4 | after 228 | **def:global_pool**: weight w (flat = 1, normalized = t_el + y), mean of δ/w, top-k selection, Shapley revisits with candidate set ≤ 6, revisit rule per variant, feature-label occurrences (top-5 features of the viewpoint and of the top node) | `explainer.py:86–103, 1516–1528, 1700–1925`; `global_shapley_methods_showcase.py:113–121`; numeric check |
| 19 | after 243 | regression objective of PyG GNNExplainer: MSE to the model's own output, per-type feature masks, λ₁ = 1 (mean), λ₂ = 0.1 (entropy), no edge mask | `explainer.py:4038–4045`; PyG 2.8.0 `GNNExplainer.default_coeffs`, `_forward_with_masks`, `_add_mask_regularization` |
| 20 | 255, 261 | `\{ev\}`; `$l$-th`; v_i = v; outputs in z-units | `explainer.py:3474–3488`; numeric check |
| 21 | 268–269 | Φ_z in Gradient·Input | numeric check |
| 22 | 276–280 | `\overline{X}_t`; IG displayed; completeness; zero baseline = training mean; 50-point Gauss–Legendre | Captum 0.9.0 `IntegratedGradients.attribute` defaults; `explainer.py:3465`; numeric check |
| 23 | 292 | `\{ev\}` | — |
| 24 | 296, 303–313 | D refers to the four component definitions; d_feat: NT_shared and mean row norm defined first, viewpoint type included, `\lVert\rVert`, d_feat = 0 when nothing is shared | `explainer.py:2055–2112` |
| 26 | 326 | the counts include both directions, and the value is unchanged | numeric check (rev_to present) |
| 28 | 336 | "not symmetric in general" | numeric check |
| M6 | after 336 | counterfactual selection: argmin D over test prefixes with predicted value in band B, minimum gap Δ_min, depth tolerance κ; top-n reported | `explainer.py:2147–2297` (`band_and_candidates`, `min_gap_hours`, depth widening) |
| 29 | 342–350 | fidelity on (m_N, m_A) with viewpoint in m_N, deletion of arcs, hours; characterization by cases; paragraph on the adapted ratio vs the harmonic mean; top-10 + viewpoint nodes and top-15 arcs; "accuracy" → "prediction" | `explainer.py:245–323`; numeric check |
| 30 | 356–360 | m_N typo; m_N includes the viewpoint; \|N\| counts every type; \|A\| counts directed message edges | `explainer.py:300–305`; numeric check |

**Unmarked edits:**
- l.143: "As stated in \ref" becomes "As stated in Definition \ref".
- l.272: "The second chosen method" becomes "the second chosen method".
- l.307–312: the d_feat restructure (FIX #24; the marker sits on the definition's opening line).
- Trailing whitespace was stripped throughout.

## Not included (they belong in other chapters; no other chapter was touched)

- **M3, the L1 training loss over masked viewpoint nodes:** for `models.tex:143`. Snippet in the review.
- **M5, the event-feature encoding:** for `models.tex:76`. Snippet in the review. Activity counts include
  the current event (`hetero_graphs.py:187`).
- **M8, top-k Jaccard and Spearman ρ:** for Results, next to `tab:global_stability`. Snippet in the review.

## Open points for you

1. **def:proc_exec_impl vs the Adams definition.** Both are kept. If only the definition actually used
   should remain, the fixed Adams definition can be cut to one sentence.
2. **def:global_pool repeats the global results draft.** If the draft
   (`global_shapley_results_draft.tex`) is accepted, its method paragraph can cite
   `Definition~\ref{def:global_pool}` instead of restating the procedure.
3. **The R permutations and r revisits are left symbolic.** The values used (R = 30, r = 8, k = 20) belong
   with the experiments in Chapter 4 or 5.
