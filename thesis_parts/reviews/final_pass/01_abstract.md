# Final-pass review — Abstract

**File:** `thesis_parts/latex_template/frontmatter/abstract.tex` (3 paragraphs).

**Review history:**
- **First pass:** 2026-11-13, at commit `8628549`.
- **Re-review 1:** after the author's edits to ¶1 and ¶3.
- **Re-review 2 (this version):** 2026-11-13, on the working tree. The whole abstract was read again
  from scratch after these changes:
  - the author's rewrite of ¶3, adapted from the suggested paragraph;
  - the minor 4 fix (¶1);
  - the minor 7 fix (¶3).

**Method.** Counts, scope and every result claim were checked against the ledger and the final
Results. Each component's description was checked against Models and the Introduction.

**Markers:** ✗ open, ◐ partly resolved, ✅ resolved.

## Summary

| Severity | Total | Open | Items |
|---|---|---|---|
| Critical | 0 | 0 | — |
| Major | 1 | 0 | M1 ✅ |
| Minor | 12 | 1 | 1–11 ✅; 12 ✗ (new on re-review 2) |

- **All earlier findings are resolved.** The ¶3 rewrite closes minors 1, 2, 5 and 6, and the edits to
  ¶1 and ¶3 close minors 4 and 7.
- **The remaining items are wording only.** Every number and count is correct: four components, five
  HGT models (one per KPI), three event logs, and the three KPIs of the GNNExplainer comparison.
- **No exposure to the PackageDelivered correction.** The abstract makes no claim about model
  rankings, so Results C1 does not affect it.
- **Build.** The thesis builds at 97 pages with no undefined references or citations.

---

## Major

### M1. Counterfactual described as finding the "minimum number of changes" (¶3). ✅

- **Now.** "identifies the most similar existing process execution with a lower (or, where
  desirable, higher) predicted value, and shows how the two differ".
- **Checked against Models `sec:model_counterfactual`.** This matches it on every point:
  - the counterfactual is retrieved from the test set;
  - candidates come from a band below Q₁ (default "lower" direction) or above Q₃ ("higher");
  - candidates are ranked by D(p′, q′);
  - the stakeholder is shown the elements that differ.
- **Still open elsewhere.** Introduction l.17 still says "what minimal change would change the
  prediction" (Introduction minor 1, should-fix item 10).

---

## Minor

### Resolved

| # | Issue | Resolution |
|---|---|---|
| 1 | No result of the evaluation was stated. | ✅ ¶3 now gives the equal-size comparison with GNNExplainer and the agreement with Shapley values. Both match Results l.111 and l.120. |
| 2 | "tested on five different regression models" overstated the scope. | ✅ Now "applied to five heterogeneous graph transformer models, one per KPI". |
| 3 | "deep learning methods, such as neural networks" was not tied to the thesis. | ✅ Now "such as graph neural networks". |
| 4 | "represents process executions as sequences of events" (¶1) conflicted with Preliminaries, where an execution is a connected subgraph. | ✅ Now "represents processes as collections of events, each of which may be related to several objects of multiple types". |
| 5 | The global view was not mentioned. | ✅ Now "both for a single prediction and aggregated over all prefixes of a sample of executions". |
| 6 | The model was never named. | ✅ Now "heterogeneous graph transformer models". |
| 7 | The counterfactual direction was fixed to "lower". | ✅ Now "a lower (or, where desirable, higher) predicted value". |
| 8 | The old "that can help the stakeholder understand" hedge. | ✅ Removed in the M1 rewrite. |

### New on re-review 2 (9–11 applied 2026-11-13; 12 open)

| # | Line | Issue | Fix |
|---|---|---|---|
| 9 ✅ | ¶3 | **"its rankings agree closely with full Shapley values"** has two problems. **"full" is inaccurate:** the Shapley Values are estimated by Castro et al.'s sampling algorithm (ApproShapley), not computed exactly. **"closely" holds only for PayOrder:** its median ρ is 0.90, but Depart's is 0.80 and LoadToVehicle's 0.75, with 5 of LoadToVehicle's 20 executions below 0.5 (Results l.120). | "…and its rankings largely agree with those obtained from Shapley Values." |
| 10 ✅ | ¶3 | **"on all three KPIs tested"**: the abstract has just said there are five KPIs, so the reader does not know why only three were tested or which ones. | "…on each of the three KPIs on which the two methods were compared". Or name them, if space allows: PayOrder, Depart and LoadToVehicle. |
| 11 ✅ | ¶3 | **"KPI" is never expanded.** It is defined in the list of abbreviations (`abbr.tex`), but an abstract is often read on its own. | "…one per key performance indicator (KPI)…" |
| 12 | ¶2–¶3 | **Two of the four components are invisible.** ¶3 describes identification and quantification (the perturbation component), the global aggregation and the counterfactual. The gradient/feature-based component and the explanation-quality metrics (characterization and sparsity) are never named, although ¶2 announces "four components". | Optional: name the four components in ¶2, e.g. "…a four-component explainability framework (perturbation-based, gradient-based and counterfactual explanations, plus metrics of explanation quality) is proposed…". |

**Polish (not counted):**
- ¶2: "In order to address this issue a four-component…" → add a comma after "issue".
- ¶2: "combines both factual and counterfactual" → "combines factual and counterfactual".
- ¶3: "These results are presented to stakeholders as graphs and tables" describes the intended use;
  no stakeholder evaluation was carried out. "These results are presented as graphs and tables
  intended to make the information approachable to stakeholders" avoids implying one.

---

## Cross-chapter consistency

| Claim | Abstract | Elsewhere | Status |
|---|---|---|---|
| Four components | ¶2 | Intro l.17, Models l.183, Results l.101 | ✓ (only two named; minor 12) |
| 5 HGT models, one per KPI; 3 logs | ¶3 | Intro l.19, Conclusion l.9, Models table | ✓ |
| Factual + counterfactual | ¶2 | Conclusion l.6 | ✓ |
| Processes as collections of events related to objects | ¶1 | Preliminaries (OCEL and Process Executions definitions) | ✓ |
| Single prediction + aggregated over all prefixes | ¶3 | Results §holistic, §global | ✓ |
| More faithful than GNNExplainer at equal size, 3 KPIs | ¶3 | Results l.111 (characterization, p = 0.037 / < 0.001 / 0.002) | ✓ (minor 10 fixed) |
| Agreement with Shapley Values | ¶3 "largely agree" (fixed) | Results l.120 (median ρ 0.75–0.90; sampled Shapley) | ✓ minor 9 |
| Counterfactual = most similar real execution, lower/higher band | ¶3 | Models l.203–207 ✓; Intro l.17 "minimal change" | ◐ Intro minor 1 |
| Model rankings | not stated | Results l.81–83 / Conclusion l.9 (corrected) | ✓ no exposure to C1 |
