# Verification: every de Leoni comment, all four rounds (2026-11-27)

This is a read-only audit of the current 7-chapter build (125 pp) against every de Leoni comment ever
catalogued. No `.tex` file was changed by this audit.

**Method.** Each fix was checked against the **current source**. Search used the fixed wording or a
`\label`, not old line numbers, which are stale after the restructure (S). The audit also ran
thesis-wide terminology sweeps, a chapter-boundary check, a scan of figure titles and a build check.

**Legend:** ✅ holds · ⚠ partly holds / regressed / needs a decision · ✗ still open · — no longer
applicable.

## Summary

| Round | Source / tracker | Items | ✅ | ⚠ | ✗ | — |
|---|---|---|---|---|---|---|
| A (Jul) | `archive/checked_thesis_comments.md` (23 + 2 txt) | 25 | 22 | 2 | 0 | 1 |
| B (Aug) | `archive/checked_thesis_comments_round2.md` | 15 resolved + 4 open | 17 | 0 | 2 | 0 |
| C (Nov 24) | `reviews/deleoni_annotations_ch1_2.md` | 16 | 16 | 0 | 0 | 0 |
| D (Nov 27) | `reviews/deleoni_annotations_round2.md` | 28 | 23 | 3 | 0 | 2 |
| **Total** | | **88** | **78** | **5** | **2** | **3** |

**After fix 7 (2026-11-27):** 84 ✅, 1 ⚠ (A-#12, recommended to keep), 1 ✗ (B-R2a), 3 —.

**After the figure regeneration (2026-11-27):** 83 ✅, 2 ⚠ (A-#12, A-#21), 1 ✗ (B-R2a), 3 —.
- **How:** the trace, edge and prefix figures were drawn by each module's `render()` from the saved
  showcase JSON; the aggregate showcase by `--render`; the global aggregates by
  `promote_aggregate_shapley_global_figures.py` (cached CSVs); `mae_by_depth_summary.py` (CSV
  identical to git); `loo_vs_shapley_agreement.py` (same ρ statistics as the text).
- **Nothing was recomputed or resampled.**
- **Labels changed:** "single-trace" / "same trace" / "n_traces" / "traces" → execution(s);
  "Prefix depth" → "Prefix length"; "per-order" / "orders" → per-execution / executions. The
  matching `explainer.py` title strings, used by the dashboard, were updated too.
- **Backups:** `scratchpad/pre_figterms/`.

**After the 2026-11-27 fixes (items 1, 4, 5):** 81 ✅, 4 ⚠, 1 ✗, 3 —.
- The remaining ✗ is B-R2a.
- The remaining ⚠ are: figure text (R18/R25), A-#12, A-#21, and the S chapter-boundary judgement
  calls.
- The build after the fixes: 0 errors, 0 undefined references or citations, 5 overfull boxes.
- Backups: `scratchpad/pre_fix_1_4_5/`.

Build: 0 errors, 0 undefined references or citations, no `??` in the PDF, 5 overfull boxes (the
known baseline).

## To fix (ordered by severity)

1. **✅ FIXED 2026-11-27. B-R5a/b: two missing citations** (`introduction.tex:14`).
   - "…successfully applied in other fields, such as Natural Language Processing" has no citation.
     Candidate: `lundberg2017`, which is already in the bib.
   - "…found adoption in traditional (non-object-centric) processes" has no citation. Candidates:
     `deleoni2016` or `vanderaalst2012`, both in the bib. A PPM-XAI source such as `mehdiyev2025` is
     arguably a better fit.
2. **✗ B-R2a: repetition in the abstract** (`abstract.tex:2`). "…known for their lack of
   transparency, which can make their adoption … more difficult as stakeholders are hesitant to trust
   models they do not properly understand." The "REPETITION" mark is still unaddressed.
   - One word in de Leoni's mark was illegible (catalogued as R4h). It needs the user's own reading
     of the round-B PDF, p.v/p.1.
3. **✅ FIXED 2026-11-27 (all 10 regenerated from cached data, render-only). D-R18 / D-R25: figure text still uses old terms.** Ten included figures:
   - Fig 6.10 `loo_shapley_trace_showcase`, "single-trace explanation"
     (`thesis_scripts/loo_shapley_trace_showcase.py:160`);
   - Fig 6.11 `loo_shapley_edge_trace_showcase`, "single-trace EDGE explanation" (`…edge_trace_showcase.py:149`);
   - Fig 6.13 `prefix_evolution`, "same trace" (`loo_shapley_prefix_evolution_showcase.py:159`);
   - Fig 6.14 `loo_shapley_aggregate_showcase`, "n_traces=" (`loo_shapley_aggregate_showcase.py:124`);
   - Figs 6.15–6.18 `aggregate_shapley_global_*`, "over n=50 traces; Shapley on ≤3 traces"
     (`promote_aggregate_shapley_global_figures.py:91`);
   - Fig 6.7 `mae_by_depth_summary`, x-axis "Prefix depth (events)" (`mae_by_depth_summary.py:98`);
   - Fig 6.9 `loo_vs_shapley_agreement`, "per order" / "orders"
     (`loo_vs_shapley_agreement.py:80`), a minor case.
4. **✅ FIXED 2026-11-27. D-R8: grammar error introduced by a later rewrite** (`framework.tex:110`).
   - Current: "Since $D$ is always evaluated … and is only used to rank the candidates for that fixed
     prefix, **so** two dissimilarities with swapped arguments are never compared thus avoiding any
     possible problems for this thesis's implementation."
   - Suggested: "…for that fixed prefix, two dissimilarities with swapped arguments are never
     compared, so the asymmetry causes no problem in this thesis's implementation."
5. **✅ FIXED 2026-11-27 (now `Chapter~\ref{chp:models}`). Stale chapter name left over from S** (`related_works.tex:61`). "…as its direct comparison
   baseline in the Models chapter" should read "in Chapter~\ref{chp:models}" (Experimental Setup).
6. **⚠ A-#12: float placement not uniformly `[t!]`.**
   - All 20 appendix figures use `[htbp]`. The appendix was added after round A.
   - Fig 6.22 (`results.tex:300`) is `[t]`, changed deliberately during R16 to stop a float overflow.
   - Recommendation: keep both and treat #12 as satisfied in spirit. This was the one round-A comment
     about layout consistency.
7. **✅ FIXED 2026-11-27. A-#21: cross-KPI characterization gap still unexplained.**
   - **Evidence:** `files/explainer_outputs/*/fidelity_validation/fidelity_validation_paired_*.csv`
     (LOO columns; graph size $|N| = 11/(1-s_N)$).
     - LoadToVehicle: median 0.995 (mean 0.732); 19/50 executions below 0.5.
     - Depart: median 1.000; 6/50 below 0.5. PayOrder: 4/47 below 0.5.
     - Every low Logistics execution has $Fid^-$ of 320.6–334.4 h.
     - LoadToVehicle low vs. rest: median |N| 111 vs. 80, induced arcs 18 vs. 28.
     - PayOrder's few low scores come from a small $Fid^+$ instead, so the claim is scoped to
       Logistics.
   - **Inserted** in `results.tex` after "The gap is smallest for PayOrder and largest for
     LoadToVehicle.": a short paragraph stating these facts, ending "…consistent with the
     information the model relies on being spread over more of the graph than ten nodes can cover."
   - **Side effect fixed:** a 0.7 pt float overflow (Fig 6.25 + 6.26 on one page). The union graph
     width was changed 1.0 → 0.97 `\textwidth`.
   - Build: 0 errors, 5 overfull.
   - Backup: `scratchpad/pre_fix_7/`. The comment asked why
   characterization differs so much between case studies. The current numbers are PayOrder 0.837,
   Depart 0.926 and LoadToVehicle 0.732. Results says the gap "is largest for LoadToVehicle" but not
   why. Optional: one sentence of explanation, if there is a supported one.

**Minor, carried over from this session:**
- **R4:** l.191 calls the training set a "multiset", while $\mathcal D$ is now a union of sets.
- **R5:** "masking a particular feature" (`framework.tex`); the code masks all of a node's features.

**Hygiene (not de Leoni items):** hard-coded cross-references that are currently correct but fragile:
- "Chapter 2–7" in the introduction outline and l.21 (A-#4 residual);
- "Section 2.1.1" (`models.tex:66`);
- "Section 2" (`preliminaries.tex:189`).

**Judgement calls on S (chapter boundaries):**
- **Ch. 3 still contains own adaptations:**
  - the "Process Execution by Bounded Object Traversal" definition (`preliminaries.tex:144–146`,
    uncited, the thesis's own);
  - the adapted characterization ratio and the sparsity adaptation (`preliminaries.tex:356–372`).

  S targeted the explainability adaptations. These are data-encoding and metric adaptations, so
  leaving them is defensible. Moving them would be stricter.
- **Ch. 6 still describes what the stakeholder is shown**, at `results.tex:141, 169, 314, 382`. These
  sentences accompany figures and read as presentation rather than method. Leaving them is
  defensible.

## Round A (July; 23 PDF annotations + 2 txt comments)

| # | Comment (short) | Current evidence | Verdict |
|---|---|---|---|
| 1 | Motivate OCPs before OCELs | intro ¶1 defines object-centric processes before ¶2 introduces OCELs | ✅ |
| 2 | GNNs before graph encodings | "Graph Neural Network" first at intro l.9; "graph-based encoding" at l.11 | ✅ |
| 3 | Process-level phrasing | "predictive monitoring of object-centric processes", intro l.18/27 | ✅ |
| 4 | Why these components | intro l.21 "…state-of-the-art review in Chapter 2" (literal, not `\ref`) | ✅ (hygiene) |
| 5 | OCP vs. traditional subsection | `\subsection{Object-centric processes vs. case-centric processes}` RW l.19 | ✅ |
| 6 | Gap claim, process-level | RW l.85 "…object-centric processes encoded as heterogeneous graphs" | ✅ |
| 7 | Zhai among surveyed + summary + table | "Choice of methods" (`sec:rw_choice`) + Table 2.1 | ✅ |
| 8 | Cite every definition | all cited except two own definitions (LOO Perturbation; Bounded Object Traversal) | ✅ |
| 9 | "sequences of events" | `preliminaries.tex` l.19 | ✅ |
| 10 | Definition hanging indent | `dissertation.tex:6` `\hangindent` | ✅ |
| 11 | OCEL example as table | `tab:ocel_example` | ✅ |
| 12 | Floats `[t!]` | 20 appendix `[htbp]`; Fig 6.22 `[t]` | ⚠ (see To fix 6) |
| 13 | Cite datasets | `knopp2023a/b` in `models.tex` | ✅ |
| 14 | "activities" | `models.tex` "activities are placed in parentheses" ×3 | ✅ |
| 15 | Parallel process openings | "The process begins when…" ×3 (OM, Logistics, CargoPickup) | ✅ |
| 16 | PayOrder train/val gap ≠ overfitting | `results.tex:52` (135.8 h vs. 219.6 h std) | ✅ |
| 17 | Depart curve divergence | `results.tex:65` patience-10 explanation | ✅ |
| 18 | No overfitting claim | `results.tex:67` "neither graph reflects overfitting…" | ✅ |
| 19 | Last-event claims scoped; "Test MAE" caption | last-event comparison removed in the Nov results review; caption "Test MAE (hours)…" | ✅ |
| 20 | "terrible" (−29796 R²) | sentence removed with the last-event columns | — |
| 21 | Mediocre characterization, why the difference | values 0.837 / 0.926 / 0.732; meaning explained (R16); LoadToVehicle's lower mean explained (bimodal, Fid⁻ ≈ 320–335 h on 19/50) | ✅ (fixed 11-27) |
| 22 | "meant for the stakeholder"; name subgraphs | Fig 6.31 caption "…meant for the stakeholder"; text names baseline / Fidelity± graphs | ✅ |
| 23 | Why is 1801 representative? | continuity paragraph (`results.tex`) + R27 metrics opening | ✅ |
| txt-A | Holistic "helicopter" view | `\subsubsection{Holistic aggregate view}` + all-prefix global view | ✅ |
| txt-B | 1801 representativity | "…not a claim that the execution is representative…" paragraph | ✅ |

## Round B (August; flattened ink on the re-annotated PDF)

**Resolved items, all ✅:**
- **R2b/c:** "OCEL 2.0 datasets" and "subgraphs within the universe of" are gone from the abstract.
- **R3:** "case-centric" headings.
- **R4a/b/c/d/f/g:** "case identifier", "are often generated", "timestamped" removed, `galanti2023a`
  cited, 0 standalone "analytics".
- **R5c/d:** no "my research" or "I propose"; "this thesis proposes" is present.
- **R6:** the redundant "on the topics introduced in Chapter 2" clause is gone.
- **R7:** OCELs is expanded once in Related Works.
- **R8:** the Adams citation is attached.
- **R9:** no "Summary and proposed framework" section.
- **R10:** the heading, "time/activity mapping function".
- **R11:** "(KPI)"; "This KPI definition" (no "My").
- **R12:** the §3.2 heading.
- **R13:** 5 renamed headings in `models.tex`.
- **R14/R15:** `deleonieVolpato` cited in `models.tex`.
- **R16:** `\shortstack` headers, and no overfull box in Table 5.x.
- **R17:** "Graph Convolutional Network (GCN)", without the "Netowrk" typo.

**Items listed "Still open" on 08-13:**

| Item | Current state | Verdict |
|---|---|---|
| R4e "single-object view" → "single-type view" | intro l.7 "…force an artificial single-type view" | ✅ (fixed since) |
| R4i comma before "they require" | intro l.9 "…trained on OCELs, they require…" | ✅ (fixed since) |
| R5a/b citations | fixed 11-27: NLP → `limonroejurafsky2017, sundararajan2017`; traditional processes → `sindhgatta2020, galanti2023b` | ✅ (fixed 11-27) |
| R2a abstract repetition (+ illegible R4h) | unchanged (see To fix 2) | ✗ |

## Round C (Nov 24; D1–D15 + G): all ✅

| Item | Evidence |
|---|---|
| D1 | OCP definition in intro ¶1 (`galanti2023a`) |
| D2 | the bridge "Accuracy alone therefore does not settle…" and the "does not depend on accuracy" paragraph |
| D3 | `\ref{sec:rw_xai_ppm}` in intro |
| D4 | "(for example, the price of an item)"; no "raw feature"; "input features" in Preliminaries |
| D5 | complementarity sentences with `\ref{sec:results_global_allprefix}` |
| D6 | case-centric PPM paragraph (`deleoni2016`, `weinzierl2020`, `wickramanayake2022`) |
| D7 | §2.2 has no lone subsection |
| D8 | comma |
| D9 | "The lack of an explicit typing of nodes and edges also reduces the richness of the explanations…" |
| D10 | information loss tied to explanations |
| D11 | "Several works have since generated predictions on object-centric processes…" closes §2.2 |
| D12 | Table 2.1: no Role column, highlighted Zhai row |
| D13 | "Choice of methods" heading + `sec:rw_choice` |
| D14 | "foundational explanation method" |
| D15 | why-LOO paragraph |
| G | sweep: the only "monitor/predict … OCEL" hit is intro l.7, "using OCELs as the historical data from which its models are trained" (correct use) |

## Round D (Nov 27; S + R1–R27)

| Item | Evidence | Verdict |
|---|---|---|
| S | 7 chapters (TOC: 4 Explainability Framework, 5 Experimental Setup, 6 Experimental Results); `\include{chapters/framework}`; protocols in `sec:setup_validation` | ✅ (judgement notes above) |
| R1 | RW l.147, reworded since application: "Zhai et al.'s work therefore underlies all of the core explainability components… Its feature attribution methods … adopted …, its graph dissimilarity is adapted …, its ablation analysis is replaced…" | ✅ |
| R2 | "$\mathcal X$ is the set of encoded prefixes, each a heterogeneous graph…" | ✅ |
| R3 | "execution-to-instance encoding function … each process execution $p$" | ✅ |
| R4 | $T_p$ formulation with $\bigcup_{t\in T_p}$ | ✅ (multiset note) |
| R5 | categorical masking sentences in `framework.tex` §4.2 | ✅ (wording note) |
| R6 | "…adapted for the problem of object-centric predictive process monitoring" | ✅ |
| R7, R9, R11, R12 | via S | ✅ |
| R8 | sentence corrected 11-27: "…for that fixed prefix, two dissimilarities with swapped arguments are never compared, so the asymmetry causes no problem in this thesis's implementation." | ✅ (fixed 11-27) |
| R10 | FailedDelivery worked example after `def:global_pool` | ✅ |
| R13 | "After having described the predictive model's results, …" | ✅ |
| R14 | "three explanation components…" thesis-wide; the four-component sweep is clean | ✅ |
| R15 | "…it is identical for the two methods by construction" with the reason | ✅ |
| R16 | "Characterization compares two shifts of the prediction…" | ✅ |
| R17 | Fig 6.9 caption + "The fourth panel shows, for each KPI…" | ✅ |
| R18 | text sweep clean (only the case-centric definitions, $\pi_{trace}$ and the verb "traces to" remain); 6 figures still say "trace(s)" | ✅ (figures regenerated 11-27) |
| R19 | no `??` in the PDF | — (no action needed) |
| R20 | "…per KPI used in the experiments" | ✅ |
| R21 | sentence no longer exists | — |
| R22 | "predictions (and therefore their shifts)" (applied by the user) | ✅ |
| R23 | "flat" defined in `framework.tex` §4.2 + `results.tex` | ✅ |
| R24 | "…perturbation-based method, their associated…" | ✅ |
| R25 | two-step CF opening; depth / query sweeps clean in text; Fig 6.7 axis now "Prefix length (events)" | ✅ (figure regenerated 11-27) |
| R26 | CF figures relabelled "factual" (Results + appendix) | ✅ |
| R27 | metrics opening names order 1801's LOO+Shapley explanation | ✅ |

## Not done in this pass

The side-by-side visual comparison of every annotated page (plan Step 4) was **not** done.
- Every item above was verified in the source text.
- Rounds C and D were transcribed from high-DPI renders when they were catalogued, which limits the
  risk of uncatalogued marks.
- Round A's original PDF no longer exists: it was overwritten by the round-B file of the same name.
- The visual pass can be run on request.
