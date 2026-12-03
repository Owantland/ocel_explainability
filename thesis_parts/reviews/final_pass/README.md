# Final-pass review of the thesis — summary and fix list

**Target:** commit `8628549` (branch `thesis-results-review-fixes`), reviewed 2026-11-13 for the
16 Nov submission. **Question asked:** does every number, figure and claim match the current, accepted
state of the project (the deployed checkpoints de Leoni approved)? **Nothing in the thesis was
changed.** The re-sweep stays optional; no finding below depends on it, so there are no [RS-opt] items.

## Files

| File | Scope |
|---|---|
| `00_ground_truth.md` | Ledger: deployed models, headline metrics, provenance of all 35 figures, tables |
| `01_abstract.md` | Abstract (re-reviewed twice on 2026-11-13, after the author's ¶3 rewrite) |
| `02_introduction.md` | Ch. 1 |
| `03_related_works.md` | Ch. 2 (carries over the open items of `related_works_review.md`; re-reviewed 2026-11-13) |
| `04_preliminaries.md` | Ch. 3 (merge check of `preliminaries_fixed.tex`; re-reviewed 2026-11-13) |
| `05_models.md` | Ch. 4 (carries over the open items of `models_review.md`; re-reviewed 2026-11-13) |
| `06_results.md` | Ch. 5 (re-reviewed 2026-11-13, 2026-11-14 and 2026-11-15) + Appendix A change log |
| `07_conclusion.md` | Ch. 6 (re-reviewed 2026-11-15) |

## Summary

| Chapter | Critical | Major | Minor |
|---|---|---|---|
| Abstract | 0 | 1 (✅) | 12 (1 open: 12) |
| Introduction | 1 (✅) | 2 (✅) | 13 (10 open; 7 new on re-review, #6 n/a, #1 #7 ✅) |
| Related Works | 0 | 2 (✅) | 15 (14 open; 7 new on re-review, #10 ✅) |
| Preliminaries | 0 | 2 (✅) | 19 (14 open; 11 new on re-review, #9–10 ✅) |
| Models | 0 | 1 (✅) | 33 (30 open; 9 new on re-review, N8–N10 ✅) |
| Results | 1 (✅) | 2 (✅) | 27 (9 open; 7 new on re-review, 3 more on the 2026-11-14 re-review, #20 found while building Appendix A, #21–27 on the 2026-11-15 re-review; #5 #7 #10–13 #16–27 ✅, #8 ◐) |
| Conclusion | 1 (✅) | 3 (✅; M2, M3 fixed 2026-11-15) | 11 (0 open; 5–11 new on the 2026-11-15 re-review; all ✅) |
| **Total** | **3** | **13** | **130** |

**Headline.**
- **Almost everything matches the accepted state.** 34 of the 35 Results figures were generated from
  the deployed checkpoints. Every number written on 12–13 Nov was re-traced to its CSV. The
  hyperparameter table matches the checkpoints exactly.
- **One real data error, from August.** The PackageDelivered row of the baseline table was scored on
  PayOrder's test set (ledger §3). It drives the Results and Conclusion Critical findings, both fixed
  2026-11-13 (must-fix batch).
- **New on the Introduction re-review (2026-11-13).** A third Critical: the rewritten Introduction
  l.21 had an unescaped underscore, so the build exited 12. Fixed (item 9a); the build is clean again.

## Build (commit 8628549, clean checkout)

- 97 pages; 0 undefined references or citations.
- 22 overfull boxes, all pre-existing:
  - 15 in the Related Works comparison table (`tabulary`, l.163, up to 10 pt);
  - 1.2 pt in the Models heading with U+22C5 (Models minor 19);
  - the rest are under 10 pt in the front matter and Preliminaries.

**Build on the working tree (2026-11-13, after the fixes and the Table 2.1 and 3.1 redraws).**
- 97 pages, after Table 3.1 was also redrawn in portrait. That shortened Preliminaries, so Models is back
  on p.33. 0 errors; 0 undefined references or citations.
- 8 overfull boxes. The 15 from the Related Works table are gone, because Table 2.1 is now portrait (see
  03_related_works.md). The rest are the front-matter / Preliminaries / Models ones listed above, plus one
  7.7 pt overfull vbox on a Results figure page (not visible).
- Bibliography: 45 cited, none missing, 4 unused entries (03_related_works.md).

## Prioritized fix list (14–15 Nov)

Estimates are for writing plus a rebuild. Items marked ⚙ need a script run (no training).

### Must fix (wrong facts)
| # | Item | Effort |
|---|---|---|
| 1 | ✅ ⚙ Results C1: install the recomputed PackageDelivered `model_comparison` CSV, re-render `combined_baseline_comparison`, rewrite Results l.81–83 | 30 min |
| 2 | ✅ Conclusion C1: replace "k-dim best on PackageDelivered" (l.9) | 5 min |
| 3 | ✅ Conclusion M1: drop "global view" as future work (l.21); replace it with what the results motivate | 10 min |
| 4 | ✅ Results M2: "mean of 8 Shapley values" → "up to 8"; the support of the two `Depart` bars (l.202, 210, 232) | 10 min |
| 5 | ✅ Results M1: "best hyperparameters" wording (l.51, 67, 74) | 5 min |
| 6 | ✅ Preliminaries M1: say that the method comparison uses induced arcs (l.443) | 5 min |
| 7 | ✅ Models M1: aggregate gradient scope (l.198) | 5 min |
| 8 | ✅ Related Works M1: GNNExplainer "consistently lower" + misplaced `fey2019` (l.101) | 5 min |
| 9 | ✅ Related Works M2: LORELEY row "this thesis's counterfactual template" (l.158) | 5 min |
| 9a | ✅ **Introduction C1 + M2 + minor 7 (re-review), fixed 2026-11-13:** l.21 has an unescaped `CargoPickup_IoT` (the build exits 12), claims "on par except CargoPickup" (LoadToVehicle is also clearly better), and says "full Shapley values". Replacement text is in `02_introduction.md` | 3 min |
| 9b | ✅ **Preliminaries M2 (re-review), fixed 2026-11-13:** the counterfactual band default (l.426) is described as "the side opposite to the query"; the code and Models l.205 use a fixed "lower" default (below Q₁ and below the query). Replacement text is in `04_preliminaries.md` | 3 min |

### Should fix (overclaims and missing summaries)
| # | Item | Effort |
|---|---|---|
| 10 | ✅ ~~Abstract M1~~ (author's edit) + Introduction minor 1 (fixed 2026-11-13): counterfactual "minimal change" and "changes … needed" (both in l.17) → retrieved similar execution | 5 min |
| 11 | ~~Introduction M1: "can generate trust" → what was actually shown~~ ✅ (author's l.21 rewrite; see 9a) | — |
| 12 | ✅ Conclusion M2: one sentence of method-validation results; "four" → "three" KPIs for the comparisons | 10 min |
| 12b | ✅ Conclusion M3 (new 2026-11-15): say that on PayOrder no graph model beats the mean predictor (l.9) | 5 min |
| 13 | Results minor 2: disclose that the LoadToVehicle HGT is also an epoch-1 checkpoint | 2 min |
| 14 | ⚙ Results minor 3: re-derive or drop "median of 160 hours into the order" (`faileddelivery_pattern_check.py`) | 15 min |
| 15 | ✅ Results minor 5: superseded 2026-11-14 (counterfactual example replaced with order 1771 → 1944; all figures regenerated) | — |

### Polish (if time allows)
- Results minor 1: unify KPI naming; drop "Elapsed time from" (the KPI is remaining time; do it with Models N3). About 20 min.
- Results minors 14–15 (new on re-review; 10–13 ✅, 16 ✅ 2026-11-15). About 10 min.
- ✅ Results minors 21–27 (2026-11-15 re-review): fixed same day.
- Preliminaries minors 1–3, 5, 6 (unmerged notation lines from `preliminaries_fixed.tex`; minor 4 turned out
  to be merged) and minors 11–19 (new on re-review; 9–10 ✅). About 20 min.
- Models new minors N3–N7, N11 (N8–N10 ✅ fixed 2026-11-13). About 10 min.
- Models carried-over minors (22): contractions, "two metrics" → three, `\[ \]`, the "Gradient ⋅
  Input" heading, the `object\_Packages` table name, terminology. About 45 min.
- Related Works minors 1–9 and 11–15 (10 ✅), Introduction minors 2–5 and 8–13, Conclusion minors (all ✅ 2026-11-15), Abstract minor 12 (1–11 ✅).
  About 30 min.

**Total:** about 2.5 h for "must" + "should", and about 2 h for polish.

## Outside the thesis (for consistency only)

- **Earlier reviews.** `results_review.md` minor #25 ("PackageDelivered 196.8/221.6 = 0.89 ✓") was
  verified against the contaminated row. Annotate it when fix 1 is applied.
- **CargoPickup analysis doc.** `docs/archive/CARGOPICKUP_IOT_MAE_ANALYSIS.md` uses the same 0.89.
- **Memory note.** `project_training_vs_hoeg_status` ("k-dim beats HGT on order_management") is wrong.
  Correct it when fix 1 is applied.
- **Stale CSV.** `model_comparison_PayOrder.csv` (07-07) predates the deployed PayOrder checkpoint.
  The figure does not use it, but it should not be cited.
