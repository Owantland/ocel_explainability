# Final revision (2026-11-29): de Leoni coverage, regressions, citation accuracy

**Scope:**
- **de Leoni rounds:** C (D1–D15 + G), D (S + R1–R27) and 3 (T1–T9). July/August excluded (user
  decision).
- **Regressions:** the whole thesis.
- **Citations:** all 179 citation instances (46 keys).

**Method:**
- Every citation's sentence was extracted and checked against the source text.
- **Sources:** 43 local PDFs, text extracted with PyMuPDF.
  - The Gherissi 2023 proceedings PDF uses a shifted font encoding; it was decoded and read.
  - Zhai et al.'s released code (`GNN-land-use-main/`) was also read.
  - Non-local papers were checked through public versions (web-fetch). The Elsevier and Springer
    ones were paywalled.

**No `.tex` was edited by this audit.**

**Build at audit time:** 125 pp, 0 errors, 0 undefined refs or citations, no `??` in the PDF,
5 overfull boxes.

**Severity:** **major** = factually wrong or misattributed, or visible in the PDF; **minor** = wording,
precision or hygiene.

---

## Applied 2026-11-29: F1–F8

- **F1:** `deleonieVolpato` removed from the intro l.11 accuracy clause.
- **F2:** the citations now attach to the "mixed results" clause; the explainability argument is
  "this thesis argues … (Chapter 1)".
- **F3:**
  - Ch.3 now says "the difference in edge count, normalized in their implementation by the larger of
    the two counts".
  - Ch.4's "A final difference…" became "The structure dissimilarity follows Zhai et al.'s
    implementation, which compares the total edge counts of the two graphs normalized by the larger
    of the two, with a guard against graphs without edges."
- **F4:** Table 2.1 edge-importance cells: GNNExplainer (✓); PGExplainer, HGExplainer, HTGExplainer
  ✓. A caption sentence was added: "GNNExplainer learns edge masks, but PyTorch Geometric's
  implementation does not support them for heterogeneous models." The prose at RW l.102/106 already
  scopes the limitation to the implementation.
- **F5:** the `note` fields of `deleoni2016`, `adams2023` and `yuan2022` were removed; the PDF no
  longer contains "local copy" or "available as an arXiv".
- **F6:** intro l.19 now reads "…\cite{nandan2025} identifies explanations for heterogeneous graphs,
  with their diverse node and edge types, as an open research direction." This also removes
  "analog".
- **F7:** Conclusion ¶2 now reads "on PayOrder the heterogeneous model does not improve on predicting
  the training mean".
- **F8:** the Def. 23 $\bar\phi(\ell)$ formula is now a display equation; the §3.1 heading breaks
  manually, with the full title kept for the TOC.

**Build:** 125 pp, 0 errors, 0 undefined refs or citations, **3 overfull** (was 5; both visible ones
gone; the remaining three are the F19 List of Figures entries). Renders checked: references, TOC,
§3.1 heading, Def. 23, Table 2.1 caption.

**Backups:** `scratchpad/pre_F1_F8/` (6 files).

## To fix: summary

| # | Part | Sev. | Where | Issue | Proposed fix |
|---|---|---|---|---|---|
| F1 ✅ | 3 | major | `introduction.tex:11` | `deleonieVolpato` is cited for "heterogeneous structures improve on homogeneous ones on some datasets but tie or under-perform on others". de Leoni & Volpato compare **global vs. local** learning sets, both heterogeneous, with no homogeneous comparison (§6.4, Table 5). | Drop `\cite{deleonieVolpato}` from that clause; `smit2024` alone supports it ("outperforms … when the OCEL contains informative object attributes … performs similarly" otherwise). |
| F2 ✅ | 3 | major | `preliminaries.tex:202` | `galantiDeleoni2024` + `smit2024` are cited for "the trade-off for maintaining the underlying graph structure is worth it in terms of explainability". Neither paper argues this: Galanti & de Leoni conclude GNN use "does not seem to be justified", and HOEG has no explainability content. | Attach both citations only to the "mixed results regarding their accuracy" clause, and present the explainability argument as the thesis's own (pointer to Ch.1). |
| F3 ✅ | 3 | major | `preliminaries.tex:350`, `framework.tex:103` | Zhai et al.'s structure component is described as "the unnormalized absolute difference in **node** count". The paper says "the absolute difference between the numbers of **edges**", and their code returns `abs(len(e1)-len(e2))/max(len(e1),len(e2))`, which is normalized and edge-based. So the "final difference" claimed in Ch.4 doesn't exist: $d_{struct}$ equals Zhai's implementation, plus a `max(…,1)` guard. | Ch.3: "…and their sizes (the difference in edge count, normalized by the larger count in their implementation)". Ch.4: replace the "A final difference…" paragraph with "The structure dissimilarity follows Zhai et al.'s implementation (normalized edge-count difference), with a guard against empty graphs." |
| F4 ✅ | 3 | major | Table 2.1 (`related_works.tex:165–171`) | The "Edge importance" column understates the methods (the caption says "whether it can attribute importance to edges"). GNNExplainer learns "a real-valued graph mask" over edges (marked ×); PGExplainer models "edge distributions" (marked ?); HGExplainer learns "soft masks for node features and edges" (?); HTGExplainer generates edge-based explanatory subgraphs (?). | GNNExplainer → (✓), with "(✓) partial" understood as "edges not supported by PyG's heterogeneous implementation"; PGExplainer, HGExplainer, HTGExplainer → ✓. |
| F5 ✅ | 3 | major | Bibliography [19] `deleoni2016`, [23] `adams2023` (PDF pp.122–123) | The private bib note "no local copy available; read online" is printed in the references. | Delete both `note` fields from `references.bib`. Also delete `yuan2022`'s note, which prints ", also available as an arXiv preprint". |
| F6 ✅ | 3 | major | `introduction.tex:19` | `nandan2025` "notes the reduced number of options … with many of the most efficient … frameworks having no working analog for heterogeneous graph databases". Nandan et al. only list "Multimodal and heterogeneous graph explanations" as a future direction (p.44); there is no claim about the number of options or missing analogues. | "…\cite{nandan2025} identifies explanations for heterogeneous graphs as an open research direction, and…". The concrete evidence of missing tools is the thesis's own §2.4.6 (HGExplainer/HTGExplainer). |
| F7 ✅ | 2 | major | `conclusion.tex` ¶2 | "on PayOrder no graph model improves on predicting the training mean" contradicts `results.tex:80` ("beaten only by the homogeneous GNN"; 157.6 vs. 163.2 h, intervals overlapping). This was introduced by the PayOrder clause added on 11-29. | "…and on PayOrder the heterogeneous model does not improve on predicting the training mean (Section 6.1.3)." |
| F8 ✅ | 2 | major | `framework.tex:46` (Def. 23), `preliminaries.tex:8` (§3.1 heading) | Two **visible** overfull lines: 33 pt (the inline $\bar\phi(\ell)=…$ formula runs into the margin) and 18 pt (the section title). Both pre-existing. | Set the $\bar\phi(\ell)$ formula as a display equation. For §3.1, give a short TOC/running title and break the heading, or shorten it to "Case-centric event logs and predictive monitoring". |
| F9 | 3 | minor | `introduction.tex:14` | `mehdiyev2025` "explicitly stating a lack of work on object-centric applications". The survey calls multi-object explanation "the most critical research frontier" with "future work should develop…" (§5.4); this is a gap, but not phrased as "a lack of work". | "…with the authors identifying explanation for object-centric processes as an open research frontier." |
| F10 | 3 | minor | `preliminaries.tex:372–374` (Def. Sparsity) | Cites `stevens2022`, but Stevens define *parsimony* (number of non-zero features). The node/edge *Sparsity* metric is Yuan et al.'s (§7.2.2), already cited in Ch.2. | Cite `yuan2022` for the definition; mention Stevens' parsimony as the PPM counterpart. |
| F11 | 3 | minor | `preliminaries.tex:370` | "The usual characterization score is a weighted harmonic mean of $Fidelity^+$ and $1-Fidelity^-$" is uncited. Nandan et al. don't define characterization; it comes from GraphFramEx (`amara2022`, in the bib but **unused**). | Add `\cite{amara2022}`. |
| F12 | 3 | minor | `related_works.tex:20` | `gherissi2023` is cited for "an event with multiple objects may have multiple predecessor events". Gherissi supports "an event can refer to multiple object types", but the predecessor wording comes from Adams et al. 2022 (p.2, Fig. 1). | `\cite{adams2022, gherissi2023}`. |
| F13 | 3 | minor | `framework.tex:78–105` (Defs. 24–27) | The definition titles cite `zhai2025` plainly, but they are the thesis's adaptations (the point of S). The node-type definition (multiset Jaccard on type counts) is identical to Zhai's paper (Def. 8). | Titles "…\cite{zhai2025}, adapted"; for the node type, say it is taken unchanged. |
| F14 | 3 | minor | `related_works.tex:106`, `models.tex:113` | `fey2019` (the 2019 PyG workshop paper) is cited for `to_hetero` and for GNNExplainer's heterogeneous limitation. The paper predates both, so it supports the library only. | Phrase as "PyTorch Geometric \cite{fey2019}" (software citation), not as the source of those facts. |
| F15 | 3 | minor | bib unused: `vanderaalst2019`, `meyes2019`, `amara2022` | `vanderaalst2019` (divergence/convergence) fits `preliminaries.tex:189` "deficiency, convergence, and divergence"; `meyes2019` (ablation studies) fits Zhai's "ablation analysis" (`related_works.tex:147`); `amara2022`, see F11. | Cite them there, or drop them from the bib. |
| F16 | 3 | minor | `introduction.tex:14` (NLP) | `limonroejurafsky2017` and `sundararajan2017` support it (erasure on NLP models; IG applied to "two text processing networks"). The local `Danilevsky et al.` survey of XAI for NLP is a more direct source, but is not in the bib. | Optional: add Danilevsky et al. (2020). |
| F17 | 2 | minor | `framework.tex` §4.2 | "As explained in Section 2.4.3 while the usage of Shapley Values…" (missing comma); "to which these method needs to be applied" → "these methods need". | Copy edit. |
| F18 | 2 | minor | thesis-wide | Two spellings: "Gradient ⋅ Input" (Unicode, in Preliminaries and Framework) vs. "Gradient $\cdot$ Input" (Results, Related Works, Conclusion). | Unify to `Gradient $\cdot$ Input`. |
| F19 | 2 | minor | List of Figures | Two overfull LoF entries (9 pt, 4.8 pt): the "Standardized validation MAE … Logistics" and "Explanation subgraphs created using…" captions. | Add short captions. |
| F20 | 2 | minor | `abstract.tex` ¶2 | "provide stakeholders with a holistic understanding" asserts an outcome that T5 says is unevaluated. | "aims to provide stakeholders with…". |

**Not verifiable** (paywalled; no local PDF):
- **`deleoni2016`:** the "tabular framework" part is corroborated by Adams 2022 p.6 ("framework to compute features using flattened event logs and encode them to tables"); the four perspectives are unverified.
- **`adams2023`** (`related_works.tex:47`, "GNNs have shown improvement … compared with a flattened encoding"): unverified, but Adams 2022 Table 3 shows the same result (GNN 0.4497 vs. LSTM 0.4568 vs. baseline 0.7598). Suggest citing `adams2022` as well, or dropping the PDF into `files/papers_full/` for a check.

---

## Part 3: citation verdicts by key (179 instances)

Every instance of a key shares the key's verdict unless a finding above singles it out.

| Key (instances) | Source checked | Verdict |
|---|---|---|
| zhai2025 (18) | local PDF + code | ✅ G·I/IG (Defs 4–5), 1-hop subgraph (Def 7), 4-component dissimilarity (Def 8), three XAI types, single-node-type implementation · ⚠ F3, F13 |
| adams2022 (17) | local | ✅ verbatim quote "take an encoding … as output", insurance claims, divergence, de Leoni features, SHAP on graph edges, OCEL/process-execution definitions · see F12 |
| deleonieVolpato (14) | local | ✅ definitions (prefix, KPI, executions), temporal 70/10/20 split, hyperparameter table, global setting · ❌ F1 |
| smit2024 (12) | local | ✅ heterogeneous object-event graph, 30 epochs / patience 4, hyperparameter grid, mixed accuracy, k-dim GNN · ❌ F2 (explainability claim) |
| galanti2023a (10) | local | ✅ OCP definition (synchronising instances), single-case view, single-id log / KPI / prediction-problem defs, "improve … over simpler techniques", Shapley component |
| stevens2022 (10) | local | ✅ white/black box, "interchangeable", post-hoc examples, PPM framing · ⚠ F10 (sparsity) |
| huang2022 (6) | local | ✅ LORELEY extends LORE, control-flow constraints, generates counterfactuals |
| nandan2025 (6) | local | ✅ instance/model-level quote (verbatim, p.25), Fidelity± (p.32) · ❌ F6 · ⚠ F11 |
| castro2009 (6) | local | ✅ ApproShapley sampling process |
| hu2020 (5) | local | ✅ HGT |
| ying2019 (5) | local | ✅ model-agnostic, compact subgraph, explanation subgraph · ⚠ F4 |
| sundararajan2017 (4) | local | ✅ IG; text models; zero baseline |
| vanderaalst2012 (4) | local | ✅ event log, discovery, conformance; remaining-time prediction of running cases |
| galantiDeleoni2024 (4) | local | ✅ "GNNs generally perform worse than … Gradient Boosting", 8–10× training time, oracle $\Phi_{\mathcal D}$ (verbatim) · ❌ F2 |
| limonroejurafsky2017 (4) | local | ✅ representation erasure (LOO) for NLP models |
| li2023 (3) | local | ✅ HTGExplainer, heterogeneous temporal, public code |
| galanti2023b (3) | local | ✅ Shapley-based explainable decision support, case-centric, trust and adoption |
| mehdiyev2025 (3) | local | ✅ PPM definition, survey · ⚠ F9 |
| morris2019 (3), kipf2017 (1), fey2019 (2), friedman2001 (1), kingma2015 (1), loshchilov2019 (1) | standard method/library papers (metadata) | ✅ method attribution only · ⚠ F14 (fey2019) |
| khemani2024 (3) | local | ✅ GNN review, message passing |
| yuan2022 (3) | local | ✅ gradient methods "widely used in image and text tasks", ground truths, Fidelity/Sparsity |
| gherissi2026 (2) | local | ✅ OC graph embeddings for PPM (GAT); no explainability component |
| deleoni2016 (2) | paywalled | ◐ partly corroborated via Adams 2022 |
| weinzierl2020 (2), wickramanayake2022 (2), pasquadibisceglie2021 (1) | local | ✅ LSTM/LRP, attention LSTM, neuro-fuzzy; explain case-centric DL |
| lundberg2017 (2) | arXiv full text | ✅ per-prediction importance; Shapley sampling / Kernel SHAP approximations |
| luo2020 (2), wang2023 (2), mika2023 (2), brughmans2022 (2) | local | ✅ PGExplainer parameterised edge distributions; GNNInterpreter probabilistic model-level; HGExplainer link prediction/RS with no code link; NICE heterogeneous tabular |
| pradoromero2024 (2) | local | ✅ both claims, incl. verbatim "rigorous policy" quote |
| sindhgatta2020 (1) | local | ✅ interpretability for predictive process analytics |
| knopp2023a/b (1+1), berti2024 (1), wei2024 (1) | dataset / spec pages; local IoT paper | ✅ dataset/spec attribution |
| gherissi2023 (1) | local (decoded) | ✅ multiple object types · ⚠ F12 |
| adams2023 (1) | paywalled | ◐ unverified; see note |
| hsieh2021 (1) | local | ✅ DiCE4EL counterfactuals |
| shrikumar2017 (1) | arXiv full text | ✅ discusses gradient×input at length (not its origin; standard citation, as in Zhai) |

---

## Part 2: regressions and consistency

- **Automated text checks.**
  - No repeated words or common misspellings; "analog" in intro l.19 goes away with the F6 rewrite.
  - The only cross-chapter duplicate sentences are short/long caption pairs and the intended
    parallel dataset sentence.
  - The two "unreferenced" figures are covered by a range reference.
- **Numbers across chapters.** All repeated values agree:
  - 0.837/0.926/0.732 vs. 0.789/0.898/0.566; ρ 0.75–0.90; 0.995 and 19/50; 0.11–1.00;
  - FailedDelivery: 13 executions, −17.1 h, 554 prefixes;
  - 47/50 executions.

  The exception is **F7**.
- **Sweeps** (trace, depth, query, four-component, "factual graph", Models/Results chapter, OCEL as
  monitored): clean. The remaining hits are legitimate (the dissimilarity's four components; OCEL as
  training data).
- **Ch.4 read-through** (most-moved text): the seams after S read correctly; IG baseline consistent
  with Sundararajan; R25 two-step opening fine. Only F17.
- **Build.** The 5 overfull boxes: F8 (two visible) and F19 (two LoF entries); the fifth duplicates
  an LoF line.
- **Hard-coded refs** (intro outline "Chapter 2–7", intro l.21 "Chapter 2", `models.tex:66`
  "Section 2.1.1", `preliminaries.tex:189` "Section 2"): currently correct; hygiene only.

## Part 1: de Leoni coverage (rounds C, D, 3)

Re-verified against the current source with an evidence phrase per item (43 checks), plus the G /
R14 / R18 / R25 / R26 sweeps:

| Round | Items | Holds | Notes |
|---|---|---|---|
| C (D1–D15, G) | 16 | 16 ✅ | G: the only "OCEL" next to monitoring/prediction is intro l.7, where it is the training data (correct). |
| D (S, R1–R27) | 28 | 26 ✅ + 2 — (R19, R21 n/a) | R1 and R8 reworded since application, still satisfied. R18/R25/R26 figure text regenerated 11-27. |
| 3 (T1–T9) | 9 | 9 ✅ | Conclusion ¶2 caveat: see F7. |

**Not done:** the side-by-side visual comparison of each annotated page with the current PDF. Every
item was verified in the source instead.

## Update 2026-12-03

**User edits of 11-29 evening, kept by user decision.** A PDF-text diff (11-29 15:56 build vs. 12-03 build) shows that the user's evening edits undid F2 (`preliminaries.tex:202` cites galantiDeleoni2024 + smit2024 again), F3 (`preliminaries.tex:350` and `framework.tex:103` say Zhai's structure metric is a node-count difference) and F8 (both visible overfull lines are back).
- The same edits also removed de Leoni's comment-G sentence and the "process terms" paragraph from the intro, and the "deployed ≠ sweep winner" disclosure from models/results.
- On 2026-12-03 the user chose to **keep all of these edits**. Do not re-flag them as regressions.
- F3 was re-verified against Zhai's paper ("absolute difference between the numbers of edges") and code (`abs(len(e1)-len(e2))/max(...)`). The current text is factually at odds with the source; the user is aware.

**F10–F20 applied 2026-12-03 (F16, optional, skipped):**
- F10: Sparsity → `yuan2022`.
- F11: `amara2022` for characterization.
- F12: `adams2022, gherissi2023`.
- F13: "adapted from" on the feature, edge-type and structure titles; node type left unchanged.
- F14: `fey2019` cited as software.
- F15: `vanderaalst2019` at prelim divergence, `meyes2019` at RW ablation.
- F17: copy edits.
- F18: 10× `Gradient $\cdot$ Input`, with `\texorpdfstring` in the §4.3 title.
- F19: short LoF captions (3 entries).
- F20: abstract "aims to provide".
- Edge-type formula set as display math, to avoid a new overfull line from the longer title.
- **Build:** 125 pp, 0 undefined refs, 2 overfull lines (the F8 ones, kept).

**Still open:** B-R2a (abstract repetition; the illegible word needs the user's reading).
