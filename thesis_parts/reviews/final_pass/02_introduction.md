# Final-pass review — Chapter 1, Introduction

**File:** `thesis_parts/latex_template/chapters/introduction.tex` (23 lines). Line numbers refer to the
current working tree. They are unchanged from commit `8628549`, because the only edit replaced the
text of l.21 in place.

**Review history:**
- **First pass:** 2026-11-13, at commit `8628549`.
- **Re-review (this version):** 2026-11-13, on the working tree. The chapter was read again in full
  after the author rewrote l.21 (the M1 fix). The must-fix batch did not touch this chapter.

**Method.**
- Counts, scope, contribution claims and the roadmap were checked against the final Results,
  Conclusion and the (corrected) baseline table.
- Citations were checked against `references.bib`; all keys resolve.
- The chapter was compiled (XeLaTeX, `latexmk`).

**Markers:** ✗ open, ◐ partly resolved, ✅ resolved, — no longer applicable.

## Summary

| Severity | Total | Open | Items |
|---|---|---|---|
| Critical | 1 | 0 | C1 ✅ (new: l.21 broke the build; fixed) |
| Major | 2 | 0 | M1 ✅; M2 ✅ (new: l.21 misstated the baseline comparison; fixed) |
| Minor | 13 | 10 | 1 ✅, 2–5 ✗, 6 —, 7 ✅, 8–13 ✗ (new) |

**Headline.** The rewrite of l.21 fixes the trust overclaim (M1), but introduces three new problems:
- **C1:** an unescaped underscore that stops the thesis from compiling cleanly;
- **M2:** a predictive-results claim the corrected baseline table does not support;
- **minor 7:** "full Shapley values", the same inaccuracy fixed in the Abstract (Abstract minor 9).

All three came from the replacement text suggested in this review's first pass, and are corrected
below. The rest of the chapter is unchanged.

---

## Critical

### C1. `CargoPickup_IoT` in l.21 has an unescaped underscore, so the thesis no longer compiles cleanly. ✅ (new; fixed 2026-11-13)

- **Build result.** `latexmk` now exits with status 12:
  - `! Missing $ inserted. l.21 ... a homogeneous GNN, except on CargoPickup_`
  - a second `Missing $` at l.22.
- **Effect.** A PDF is still produced in non-stop mode, but the end of the paragraph is typeset in
  math mode: "IoT." comes out italic and subscripted. A strict build fails.
- **Fix.** `CargoPickup\_IoT`, as everywhere else in the thesis. The l.21 rewrite under M2 already
  includes it.

---

## Major

### M1. "show it in a way that can generate trust in the stakeholder" (l.21). ✅

- **Now.** The trust claim is gone. l.21 reports what was found instead: faithfulness against
  GNNExplainer, agreement with Shapley Values and the FailedDelivery worked example, matching
  Results l.111, l.120 and l.263–293.
- **Wording.** Minor 7 covers the remaining wording issues in the same paragraph.

### M2. "The predictive models themselves perform on par with a homogeneous GNN, except on CargoPickup_IoT" (l.21). ✅ (new; fixed 2026-11-13)

- **What the data say.** The corrected baseline table (`combined_baseline_comparison.csv`, Results
  l.81–82) shows:
  - **Tied:** the HGT and the homogeneous GNN are statistically indistinguishable on PayOrder,
    PackageDelivered and Depart, where their confidence intervals overlap.
  - **LoadToVehicle:** the HGT is clearly better (115.0 vs 123.9 h, non-overlapping intervals).
  - **CargoPickup\_IoT:** the HGT is decisively better (13.3 vs 28.7 h).
- **Why the sentence is wrong.** "Except on CargoPickup_IoT" omits LoadToVehicle. It also
  contradicts Conclusion l.9: "a clear advantage only on LoadToVehicle" among the Order Management
  and Logistics KPIs, with CargoPickup\_IoT as the exception.
- **Fix.** "The predictive models themselves perform on par with a homogeneous GNN on three of the
  five KPIs and better on the other two, LoadToVehicle and CargoPickup\_IoT."

**l.21 as applied on 2026-11-13 (fixes C1, M2 and minor 7). The build is clean again: exit 0, 0 errors, 97 pp.**

> Overall, the results show that the framework faithfully identifies the elements that drive a
> prediction. At equal explanation size, its explanations are more faithful than GNNExplainer's, and
> its rankings largely agree with those obtained from Shapley Values. A worked example also shows how
> such an explanation can expose an association the model has learned that does not hold in the
> process. The predictive models themselves perform on par with a homogeneous GNN on three of the five
> KPIs and better on the other two, LoadToVehicle and CargoPickup\_IoT.

---

## Minor

### Carried over from the first pass

| # | Status | Line | Issue | Fix |
|---|---|---|---|---|
| 1 | ✅ (fixed 2026-11-13) | 17 | **The counterfactual is described as minimal or required change, twice.** "what minimal change would change the prediction", and in the third item, "demonstrates what changes to the factual input would be needed to achieve a different output prediction". The component *retrieves* the most similar real execution in the opposite prediction band (Models `sec:model_counterfactual`). The Abstract has already been corrected (Abstract M1). The second phrase was missed in the first pass. | "…how a similar execution with a different prediction differs from it…", and "Third, a counterfactual explanation which retrieves the most similar existing execution with a lower (or higher) predicted value and shows how it differs from the factual input \cite{huang2022}, …" |
| 2 | ✗ | 19 | "the explainability framework is applied to all five". This holds for the global analysis, but the single-trace examples use PayOrder, and the method comparisons use three KPIs. | "applied to all five, with the single-trace examples and method comparisons on the Order Management and Logistics KPIs" (matches Results l.101). |
| 3 | ✗ | 11 | `\cite{smit2024} \cite{deleonieVolpato}` | `\cite{smit2024, deleonieVolpato}` |
| 4 | ✗ | 17, 23 | Hard-coded "Chapter 2" … "Chapter 6". | `Chapter~\ref{…}`. The labels are `chp:relatedWorks`, `chp:preliminaries`, `chp:models`, `chp:results` and `chp:conclusion`. |
| 5 | ✗ | 14 | "Additional research showed that … none apply explainability techniques on object-centric processes encoded as heterogeneous graphs" is an uncited claim of a gap. | Point to the Related Works survey (`Chapter~\ref{chp:relatedWorks}`) that establishes it. |
| 6 | — | 21 | "it is expected that further research … will address this limitation" | No longer applicable: the l.21 rewrite removed that sentence. Minor 13 covers the side effect. |

### New on re-review

| # | Line | Issue | Fix |
|---|---|---|---|
| 7 ✅ | 21 | **"its rankings agree with full Shapley values"** has the same problem as Abstract minor 9. The Shapley Values are estimated by sampling (Castro et al.), so "full" is inaccurate. Agreement is strong for PayOrder but weaker for the Logistics KPIs (median ρ 0.75–0.90). Two smaller points: "identifies the elements that drive a prediction faithfully" puts the adverb ambiguously, and "At equal size" should say what is equal. | See the suggested l.21 under M2: "faithfully identifies…", "At equal explanation size", "largely agree with those obtained from Shapley Values". This keeps l.21 consistent with the Abstract. |
| 8 | 14 | **Internal contradiction.** "XAI has only recently begun adoption in the field of predictive process monitoring" is followed by Mehdiyev et al. showing "considerable adoption of these techniques in the field of predictive process monitoring". | "XAI has only recently begun to be adopted for *object-centric* predictive process monitoring", or drop the first sentence. |
| 9 | 11 | **"graph neural networks have proven to be extremely effective at providing accurate predictions on a variety of datasets"** is uncited and stronger than the sentence it introduces, which says the PPM evidence conflicts. | Soften it ("have been applied successfully to a variety of graph-structured problems") or add a citation (e.g. a GNN survey already in the bibliography). |
| 10 | 23 | **The roadmap omits where the framework is described.** "Chapter 4 provides a rundown of the work done to train the predictive models", but Chapter 4 (Models) also specifies the four explainability components (`sec:model_counterfactual`, fidelity metrics, etc.). | "Chapter~\ref{chp:models} describes the training of the predictive models and the implementation of the four components of the explainability framework." |
| 11 | 7, 9 | **Grammar.** l.7: "research has begun focusing on performing *their* predictions" (singular subject). l.9: "The type of process instances that relate … *pose*" (singular subject, plural verb). | l.7: "…has begun to perform predictions using…". l.9: "Process instances that relate to each other via many-to-many associations pose…". |
| 12 | 15 | **"heterogeneous graph databases"**: the thesis means heterogeneous graph *encodings/models*, not databases. "these tools are available with heavy restrictions" is uncited. | "…no working analog for heterogeneous graphs". Cite or point forward to the Related Works discussion of HGExplainer/HTGExplainer (cf. Conclusion l.18). |
| 13 | 21 | **The computational-cost limitation is no longer mentioned in the Introduction.** The rewrite removed the only sentence that stated it. It is still discussed in the Conclusion (l.18), and l.23 says Chapter 6 covers "limitations". This is acceptable, but the Introduction now presents only positive results. | Optional: append "Its main limitation is the computational cost of quantifying each element's impact with Shapley Values." |

---

## Cross-chapter consistency

| Claim | Introduction | Elsewhere | Status |
|---|---|---|---|
| 4 components and the questions they answer | l.17 | Models l.183, Abstract | ✓ (counterfactual wording fixed, minor 1) |
| LOO cite `limonroejurafsky2017`, Shapley `castro2009`, IG `sundararajan2017`, CF `huang2022`, metrics `stevens2022` | l.17 | Related Works / Preliminaries | ✓ |
| 3 datasets, 5 models (2 + 2 + 1) | l.19 | Conclusion l.9, Abstract | ✓ |
| Remaining-time target | l.19 ("time remaining until … a given event") | Models M5, Preliminaries FIX #3 | ✓ |
| Heterogeneous vs homogeneous evidence inconclusive | l.11 | Related Works l.55; Results: HGT ≈ HomoGNN on 3 of 5 KPIs | ✓ |
| More faithful than GNNExplainer at equal size | l.21 | Results l.111; Abstract ¶3 | ✓ |
| Agreement with Shapley Values | l.21 "largely agree" (fixed) | Results l.120; Abstract ¶3 "largely agree" | ✓ minor 7 |
| HGT vs homogeneous GNN | l.21 "on par on three of five, better on LoadToVehicle and CargoPickup" (fixed) | Results l.82, Conclusion l.9 | ✓ M2 |
| Counterfactual = retrieved similar execution | l.17 (fixed) | Abstract ¶3 ✓, Models l.203–207 | ✓ minor 1 |
| Computational cost of Shapley | removed from l.21 | Conclusion l.18 | ◐ minor 13 (optional) |
| Build | l.21 `CargoPickup\_IoT` (fixed) | — | ✓ C1 |
