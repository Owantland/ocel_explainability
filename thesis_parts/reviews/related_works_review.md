# Review — Chapter 2, Related Works

**File reviewed:** `thesis_parts/latex_template/chapters/related_works.tex`, the working copy as of
2026-11-11, including the new uncommitted subsection "Limitations of homogeneous graph-encodings".
Line numbers refer to that file. **Nothing in the thesis was changed.**

> **Update 2026-11-12 (Major re-check 3):** M4 is now resolved, so 5 of 8 major points are closed (M1, M2,
> M3, M4, M8). M5, M6 and M7 are still partly resolved. Current line numbers (the file is still 165 lines).
>
> | Item | Was | Now | What changed / what is left |
> |---|---|---|---|
> | M4 | ◐ | ✅ | l.94: the duplicate clause is gone. It now reads "…or Leave-One-Out (LOO) methodologies are examples of perturbation-based explanations. LOO erasure \cite{limonroejurafsky2017} measures…" |
> | M5 | ◐ | ◐ | ✅ `morris2019` moved to the k-dim GNN sentence (l.57). Still open: l.44 uncited repeat of l.43; l.75; l.98; l.118; repository citations at l.57 and l.135 |
> | M6 | ◐ | ◐ | ✅ l.104: the wrong `lundberg2017` citation was removed, and the sentence now describes the actual procedure. ✅ l.122 no longer files LORELEY as search-based. ✗ The LORELEY table row (l.159) is unchanged |
> | M7 | ◐ | ◐ | unchanged: l.102 "both… successfully tested"; LORELEY row (l.159) |
> | M2 | ✅ | ✅ | Preliminaries knock-on unchanged (`preliminaries.tex:434` `nandan2025`, `:450` `stevens2022`) |
>
> **What is left, in one list:**
> - l.159 table: LORELEY row still says "Adapted as this thesis's counterfactual template" (M6/M7). This is the last real contradiction in the chapter.
> - l.102: "both model options were successfully tested" vs. PGExplainer "rejected" (M7).
> - Citations: l.44 (delete or merge into l.43), l.75, l.98 (`fey2019`), l.118 (`pradoromero2024`), l.57/l.135 (code repositories).
> - Typos: l.20 no full stop after `\cite{berti2024}`; l.55 fragment; l.58 "This architectures" and "encoding ;"; l.141 "this thesis template".
> - Minor items 1, 2, 4, 9, 10, 11 (unchanged).
> - Optional: l.104 now has no citation. That's acceptable, since it describes the thesis's own method. A pointer to `Definition~\ref{def:global_pool}` (if the fixed Preliminaries is adopted) or a precedent such as `adams2022`'s bee-swarm plot would help.
>
> **Update 2026-11-12 (Major re-check 2):** M1 and M3 are now resolved, so M1, M2, M3 and M8 are closed.
> M4, M5, M6 and M7 are still partly resolved. Current line numbers (the file is still 165 lines).
>
> | Item | Was | Now | What changed / what is left |
> |---|---|---|---|
> | M1 | ✗ | ✅ | l.131 citations removed; it now reads as your own finding |
> | M2 | ✅ | ✅ | unchanged; Preliminaries knock-on still open (`preliminaries.tex:434` `nandan2025`, `:450` `stevens2022`) |
> | M3 | ◐ | ✅ | l.107 cites `shrikumar2017` (G×I) and `sundararajan2017` (IG) |
> | M4 | ◐ | ◐ (nearly) | l.94 adds the erasure + marginal-contribution sentence with `limonroejurafsky2017`, but the old clause "which apply the same logic as Shapley values…" is still there just before it (now uncited, and "Leave-One-Out (LOO)" is spelled out twice) |
> | M5 | ◐ | ◐ | l.43 now cited (`adams2023`), but this leaves l.44 uncited and repeating l.43. `morris2019` added at l.57, but on the wrong sentence (the object-to-object edges one). l.75, l.98, l.118 unchanged; repository citations for l.57 and l.135 still missing |
> | M6 | ◐ | ◐ | l.104 now cites `lundberg2017` for SHAP summary plots, but **that paper doesn't contain them** (see M6). LORELEY table row unchanged; l.122 adds a sentence but keeps "another example of this methodology" |
> | M7 | ◐ | ◐ | unchanged: l.102 "both… successfully tested"; LORELEY row |
> | M8 | ✅ | ✅ | l.55 fragment still there |
>
> **Correction to this review:** the original M6 suggested citing "SHAP summary plots in Lundberg 2017". That
> was wrong. The NeurIPS 2017 paper introduces SHAP values, Kernel SHAP and Deep SHAP; its figures are the
> additive-attribution diagram, the kernel comparisons, the user study and MNIST. Summary (bee-swarm) plots
> and global mean-|SHAP| importance come from Lundberg et al.'s TreeSHAP work: arXiv 1802.03888 (2018) and
> *From local explanations to global understanding with explainable AI for trees*, Nature Machine
> Intelligence 2(1):56–67, 2020, DOI 10.1038/s42256-019-0138-9. This is checked from general knowledge;
> there is still no local copy of `lundberg2017`.
>
> Small issues: fixed: l.104 "hollistic". Still open: l.20 full stop; l.55 fragment; l.58 "This
> architectures" / "encoding ;"; l.141 "this thesis template". New: l.104 "follows in the work presented by
> Lundberg et al. … who presented" ("follows the work of…", and the repeated "presented"); l.122 now has two
> sentences that both call LORELEY an example.
> Minor items 1, 2, 4, 9, 10 and 11 are unchanged.
>
> **Update 2026-11-12 (Major re-check):** M2 and M8 are resolved within this chapter. M3, M4, M5, M6
> and M7 are partly resolved. M1 is still open. Of the 11 minor items, 6 are still open, 2 partly fixed, 1 fixed and 2 optional ones left as is. The C1 bib
> leftover (`hu2020`) is closed. Line numbers in this update and in the "Status" blocks below refer to
> the **current** file (165 lines). The original findings keep their old numbering inside `<details>`.
>
> | Item | Status | What is left |
> |---|---|---|
> | M1 Yuan cited for heterogeneous gap | ✗ open | l.131 still cites `yuan2022` + `nandan2025` |
> | M2 Metrics paragraph | ✅ in this chapter | Preliminaries still cites `nandan2025` (Fidelity) and `stevens2022` (Sparsity); `amara2022` uncited |
> | M3 Gradient methods | ◐ partly | G×I and IG named (l.107), but neither has its own citation |
> | M4 LOO / Shapley sampling | ◐ partly | LOO "same logic as Shapley" still credited to Li et al. (l.94) |
> | M5 Uncited claims | ◐ partly | 4 of 10 rows fixed, 3 partly; l.43, l.75, l.98 still uncited; l.57 and l.135 need a code-repository citation |
> | M6 Coverage | ◐ partly | OCEL 2.0 ✅, Zhai placed ✅, global paragraph added (uncited); table still makes LORELEY the template |
> | M7 Internal inconsistencies | ◐ partly | l.141 ✅; l.102 "both… successfully tested" and the LORELEY row still contradict |
> | M8 HOEG results | ✅ | the l.55 rewrite left a sentence fragment |
>
> New small issues from the edits: l.20 has no full stop after `\cite{berti2024}`; l.55 is a fragment;
> l.58 "This architectures" and "encoding ;"; l.104 "hollistic"; l.141 "this thesis template".
>
> **Update 2026-11-11 (C4 re-check 2):** C4 is resolved. All four critical findings (C1–C4) are now closed;
> the remaining open items are the Major and Minor findings.
>
> **Update 2026-11-11 (C4 code check):** C4 is confirmed against HOEG's own code (`OCPPM-master/experiments/hoeg.py`):
> one node type per object type, one node per instance. It also affects l.54. C4 is still open in the thesis text.
>
> **Update 2026-11-11 (re-check 5):** C3 is resolved. The only caveat is l.20: add quotation marks if the
> clause is copied from Gherissi. A full stop is also missing at the end of l.69. C3 uses current line numbers.
>
> **Update 2026-11-11 (re-check 2):** C2 is fully closed. C1 is closed except one cosmetic bib fix
> (`hu2020` has no `booktitle`).
>
> **Update 2026-11-11 (re-check):** C1 and C2 have been addressed in the thesis and are marked
> ✅ RESOLVED below; their residual points are listed in each section. The fixes added 2 lines,
> so line numbers **from l.54 onward are now +2** (e.g. l.56→58, l.79→81, l.103→105, l.123→125,
> l.136→138). The rest of this review keeps the original numbering.

**Method:** sentence-by-sentence claim inventory, then a check of each cited key against the
source text. Local PDFs in `files/papers*/` were extracted to text and searched for the passage
each sentence relies on. Coverage was checked against what `models.tex`, `preliminaries.tex`,
`results.tex` and `introduction.tex` actually use.

**Source availability:** 29 of 33 cited keys were checked against their full text.
- `gherissi2023`: the local PDF can't be read (broken font encoding).
- `lundberg2017`, `deleoni2016`: no local copy. Judged from general knowledge.
- `adams2023`: checked against its published abstract only.

---

## Summary

The chapter's overall arc is sound: process mining → OC-PPM → GNNs → heterogeneous GNNs → XAI →
GNN-XAI → heterogeneous-graph XAI → template choice. It covers most of what the thesis needs.
Four problems needed fixing before submission (1 and 2 are now resolved):

1. ~~**The core architecture is never cited.**~~ ✅ *Resolved (C1): `hu2020` added and cited at l.58/l.138.*
2. ~~**The research gap rests on a mislabelled literature paragraph (l.79).**~~ ✅ *Resolved (C2):
   l.81 now separates case-centric and object-centric works.*
3. ✅ *Resolved (C3, re-check 5); caveat: quote l.20 if it is copied from Gherissi.* **Uncited or unquoted text close to the original wording in six places** (l.13–15, 17, 20, 67–68, 85,
   116). These read as close paraphrases or direct reuse of source sentences. That is an
   academic-integrity risk, not a style issue.
4. ✅ *Resolved (re-check 2, 2026-11-12): Sundararajan, Lundberg (sampling), Yuan, Li et al. and the
   metrics paragraph all fixed. The `lundberg2017` mismatch at l.104 was removed in re-check 3.* **Several citations don't support the sentence they're attached to.** Yuan et al. are cited for a
   heterogeneous-graph gap they never mention (l.109, l.126). Sundararajan et al. are cited for "graph
   domain" (l.103). Li et al. are cited for an LOO≈Shapley framing (l.92). And Yuan's own definition
   of the metrics contradicts l.123.

Coverage gaps (details in M6): ~~OCEL 2.0~~, ~~HGT~~, ~~Integrated Gradients / Gradient×Input~~ (named,
uncited), ~~the retrieval-based counterfactual with Zhai's dissimilarity~~ (placed at l.123), and
global/aggregate explanations (paragraph added at l.104, uncited). All resolved or partly resolved as of 2026-11-12.

Counts: **4 critical** (all resolved), **8 major** (5 resolved, 3 partly, 0 open, as of re-check 3), **11 minor** (1 resolved, 2 partly,
6 open, 2 optional left as is), plus bib hygiene (done).

---

## Critical

### C1 — HGT is never cited, and Related Works never introduces it — ✅ RESOLVED
- **Status (re-check 2026-11-11):** `references.bib` now has `hu2020` (Hu, Dong, Wang & Sun,
  *Heterogeneous Graph Transformer*). It is cited at l.58, which also now explains what HGT does
  differently (per-type projection matrices, type-specific attention, relative temporal encoding),
  and at l.138. This was the core of the fix.
- **Remaining (minor):**
  - ✅ `models.tex:89` now credits the HGT implementation to Hu et al. (`\cite{hu2020}`) (re-check 2).
  - ✅ (re-check 2026-11-12) `hu2020` now has `booktitle` (WWW '20), pages 2704–2710, ACM and the DOI;
    the arXiv fields are gone.
  - Typos in the new l.58 text: "This architectures" → "This architecture"; "encoding ;" → "encoding;".

<details><summary>Original finding</summary>

- **Where:** l.56 ("architecture based around HGT convolutions which are natively type-aware"),
  l.136 ("its heterogeneous graph transformer architecture"). Thesis-wide: `references.bib` has no
  HGT entry. `models.tex:89` attributes the "HGT implementation" to `zhai2025`.
- **Problem:** the thesis's central model has no primary citation. The reader also never learns what
  HGT does differently: per-type projection matrices, type-specific attention, relative temporal
  encoding. That difference is the reason it was chosen over HOEG's k-dim GNN, and that argument is
  currently made only in `models.tex:90`, without a source.
- **Fix:** add Hu, Dong, Wang & Sun (2020), *Heterogeneous Graph Transformer*, WWW '20. Add 3–4
  sentences in §2.3 (after "Limitations of homogeneous graph-encodings", or merged into the HOEG
  subsection) introducing HGT as the heterogeneous alternative to `to_hetero()`-style models. Cite it
  again at l.56 and l.136.

</details>

### C2 — l.79 classifies case-centric works as object-centric, which undermines the gap argument — ✅ RESOLVED
- **Status (re-check 2026-11-11):** the paragraph (now l.81) opens "works focused on both case-centric
  and object-centric processes". Weinzierl, Wickramanayake, Pasquadibisceglie, Galanti 2023b, Hsieh and
  Huang are now described as case-centric ("tabular encodings of case-centric data"). The object-centric
  works (Galanti 2023a, Adams, Gherissi 2025, Smit, de Leoni & Volpato) are separated out, and only Adams
  and Galanti 2023a are credited with an explanation component. The gap conclusion follows correctly.
- **Remaining (minor):**
  - ✅ Galanti 2023a is now introduced separately, "through the use of tabular encoding" (re-check 2).
  - ✅ "none of the four" is now "none of the five" (re-check 2).
  - Optional: `sindhgatta2020` (in the bib, unused) would still fit the case-centric half.

<details><summary>Original finding</summary>

- **Quote:** "Further research into works focused on object-centric processes reveals the following.
  Weinzierl…, Wickramanayake…, and Pasquadibisceglie… seek to explain the object-centric processes…
  Galanti et al. [2023b][2023a]… Hsieh… Huang… they were applied to tabular encodings of
  object-centric data and relied on traditional neural network implementations."
- **Evidence:** the term "object-centric" never appears in Wickramanayake 2022, Pasquadibisceglie 2021
  (FOX, outcome prediction), Hsieh 2021 (DiCE4EL), Huang 2022 (LORELEY) or Galanti 2023b.
  Weinzierl 2020 (XNAP) does LSTM next-activity prediction on single-case logs. **Only Galanti 2023a**
  is object-centric, and it uses a flattened/tabular encoding with CatBoost and Shapley values.
  "Traditional neural network implementations" is also wrong for Galanti 2023a/b (CatBoost gradient
  boosting) and FOX (neuro-fuzzy).
- **Why it matters:** the abstract, the intro ("Additional research showed…") and this section all lean
  on this paragraph to establish the gap. A reviewer who knows these papers will notice.
- **Fix:** split the paragraph in two.
  - (a) XAI for *case-centric* PPM: Weinzierl, Wickramanayake, Pasquadibisceglie, Hsieh, Huang,
    Galanti 2023b, plus `sindhgatta2020` (in the bib, unused). Mehdiyev 2025 as the umbrella survey.
  - (b) The very few *object-centric* works with any explanation: Galanti 2023a (Shapley on a
    flattened encoding) and Adams 2022 (SHAP on homogeneous graph edges). Then the four graph-based
    OC-PPM works (Adams, Gherissi 2025, Smit, de Leoni & Volpato), of which only Adams explains
    anything.

  The conclusion ("no work… on heterogeneous graphs") still holds, and it is actually stronger with
  the corrected framing.

</details>

### C3 — Uncited text close to the original wording, or unquoted direct reuse — ✅ RESOLVED (one caveat)
**Status (re-check 5, 2026-11-11):** every passage is cited, and every word-for-word reuse is quoted or
reworded. Line numbers are current. Per the author, `gherissi2023` is taken as a correct source for l.20.

| Line (now) | Passage | Status |
|---|---|---|
| 13–14 | Process discovery (Manifesto) | ✅ cited; close paraphrase, acceptable |
| 15 | Conformance checking (Manifesto) | ✅ cited |
| 17 | Adams 2022, enhancement | ✅ quoted (``` ``…'' ```) + cited |
| 20 | Gherissi 2023, multiple object types / predecessor events | ✅ cited (accepted). **Caveat:** "an event with multiple objects may have multiple predecessor events" matches the wording word for word; if it is copied from Gherissi, put it in quotation marks |
| 66 | Stevens, white-box models | ✅ cited on the sentence |
| 69 | Stevens, post-hoc XAI approximates the model | ✅ reworded + cited |
| 87 | Nandan, internal parameters | ✅ quoted + cited |
| 118 | Prado-Romero et al., heuristic-based definition | ✅ quoted + cited |

- **Small leftovers from the l.69 rewording (not C3):** ✅ both fixed (re-check 2026-11-12): l.69 ends
  with a full stop and uses "behavior".
- **l.20 caveat (re-check 2026-11-12):** still not quoted. The sentence now also ends without a full
  stop after `\cite{berti2024}`.

<details><summary>Original finding</summary>

| Line | Thesis text (abridged) | Source text | Status |
|---|---|---|---|
| 13–14 | "transforms an event log into a model without any a priori information"; "most prominent" | Manifesto: "A discovery technique takes an event log and produces a model without using any a-priori information. Process discovery is the most prominent process mining technique." | **uncited** |
| 15 | conformance-checking description | Manifesto, same passage | **uncited** |
| 17 | "take an encoding of features of the event data as input and deliver insights, predictions, or actions as output" | Adams 2022, verbatim | cited, **not quoted** |
| 20 | "an event may be related to objects of different types and an event with multiple objects may have multiple predecessor events" | Adams 2022 (Fig. 1 caption): "Events may be associated with multiple objects of different object types… An event with multiple objects may have multiple predecessor events." | cited to **gherissi2023** (unverifiable), and the wording is Adams' |
| 20 | insurance-claims example | Adams 2022 | cited, close paraphrase (fine) |
| 64, 67–68 | "Simple predictive models… are able to generate their own explanations"; "XAI methods try to approximate the behavior of the model with post-hoc explainable techniques such as Shapley values, feature importance…" | Stevens 2022 §3.1, almost word for word | **uncited** (Stevens is cited only at l.69) |
| 85 | "according to their need to access the internal parameters of the model" | Nandan 2025 §7.1.1, verbatim | cited at l.82 only, **not quoted** |
| 116 | "rely on a rigorous policy of modifying the input graph until they reach a valid counterfactual" | Prado-Romero 2024, verbatim | **uncited** at this point |

- **Fix:** cite `vanderaalst2012` at l.13–15. Cite `adams2022` at l.20 (keep `gherissi2023` only if
  it really says this). Cite `stevens2022` at l.64–68 and `pradoromero2024` at l.114–117. Then
  paraphrase genuinely, or put direct reuse in quotation marks.

</details>

### C4 — HOEG's node typing is misstated (l.53) — ✅ RESOLVED
- **Status (re-check 2, 2026-11-11):** l.53 now says HOEG represents each object *type* as its own node
  type, with every object instance a separate node ("was proposed" restored, `smit2024` cited). In l.54,
  both sentences now say each *object* gets its own node, typed by its object type. The comma splice is
  fixed with a semicolon. All of this matches HOEG's code (evidence below).
  - Optional style: a comma after "In order to address this loss of information" would help l.53 read
    more easily.
- **Code check (OCPPM-master, 2026-11-11):** HOEG has **one node type per OCEL object type** and
  **one node per object instance**:
  - `experiments/hoeg.py:580–588` (`__set_to_split_dict`) groups each process execution's
    `(object type, object id)` pairs into a dict keyed by **object type**.
  - `experiments/hoeg.py:345–377` (`_get_object_mapping`) maps each object id to a row index *within*
    its type (`object_node_map[type][oid] = index`).
  - `experiments/hoeg.py:315–318` (`_get_hetero_graph_object`) sets `hetero_data[object_node_type].x`
    for each `object_node_type` in the configured list. So each type is one `HeteroData` node store,
    and its rows are the instances (`hoeg.py:435–456` selects one feature-matrix row per instance).
  - The node-type list is a fixed config. For OTC (`experiments/order_management/feature_encodings/hoeg/run_hoeg_otc.py:39–47`)
    it is `["event", "item", "order", "package"]`, with edge types `("event","follows","event")` and
    `(<type>,"interacts","event")`. The CS validator uses `event/krs/krv/cv`
    (`utilities/hetero_data_utils.py:401–500`).
  - The model is wrapped per node and edge type with
    `pygnn.to_hetero(model, hoeg_config["meta_data"])` (`utilities/hetero_experiment_utils.py:41`).
    Per-instance node types would make this metadata unbounded, which is impossible here.
  - No processed HOEG cache exists in `OCPPM-master/`, so the optional runtime check
    (`data.node_types`) was skipped. The code is unambiguous without it.
- **Also affects l.54:** "each of those object types is given its own separate node" is also wrong.
  Each object *instance* related to the process execution gets its own node, and each object *type*
  gets its own node type, with a type-specific feature space.
- **Side observations from the same code (not part of C4):**
  - `hoeg.py:491–495` raises an exception for object–object edges ("direct objects-objects edges not
    supported"). This supports the thesis's contrast with HGT's object-to-object edges (l.58).
    Consider citing the repository for it.
  - The `graph_level_target` option (`hoeg.py:68`) is relevant to the l.56 claim that HOEG predicts at every event in one pass
    (see M5, l.56 row). The code supports both node-level and graph-level targets.
- **Fix (updated):**
  - l.53: "…a heterogeneous graph structure was proposed that represents each object *type* as its
    own node type, with every object instance a separate node carrying its own attributes."
  - l.54: "…each of those objects is given its own node, typed by its object type, with that type's
    own features."

<details><summary>Original finding</summary>

- **Quote:** "a heterogeneous graph structure was proposed that would treat each **object instance** as
  its own unique node type."
- **Evidence:** HOEG "integrates events and objects into a graph with diverse node types". It has one
  node type per *object type* (event, order, item…), and each instance is a *node*.
  Your own reading notes agree.
- **Fix:** "…that represents each object *type* as its own node type, with every object instance a
  separate node carrying its own attributes."

</details>

---

## Major

### M1 — Yuan 2022 cited for a heterogeneous-graph claim it never makes (l.109, l.126) — ✅ RESOLVED
- **Status (re-check 2, 2026-11-12):** l.131 now ends "…focusing only on homogeneous graph
  structures." with no citation, so it reads as your own search finding. Optional: add "\cite{nandan2025}
  lists heterogeneous-graph explanation as an open direction" to the following sentence.
- **Status (first re-check 2026-11-12, superseded):** unchanged. l.131 still reads "the vast majority of the existing
  methods have no direct implementation for heterogeneous graph neural networks, focusing only on
  homogeneous graph structures \cite{yuan2022} \cite{nandan2025}".
  - The other occurrence (old l.109, now l.113, "no proper implementations found for… heterogeneous…")
    carries no citation. It reads as the author's own search finding, which is correct.
- **Remaining:** reword l.131 as the author's own finding. Cite `nandan2025` only for "heterogeneous
  explanation is an open direction", and `yuan2022` (if kept) as "the reference taxonomy covers only
  homogeneous methods". Use `\cite{yuan2022,nandan2025}` instead of two separate `\cite`s.

<details><summary>Original finding</summary>

- The word "heterogeneous" occurs **0 times** in Yuan et al.'s taxonomic survey. Nandan 2025 mentions
  heterogeneous graphs mainly as a graph *type*. Its one relevant statement is a *future direction*
  ("Multimodal and heterogeneous graph explanations… Developing unified explanation…").
- **Fix:** present the lack of heterogeneous implementations as *your own search finding*, which is
  what it is (HGExplainer, HTGExplainer, PGExplainer porting). Cite `nandan2025` for "heterogeneous
  explanation is an open direction". At most, cite `yuan2022` as "the reference taxonomy covers only
  homogeneous methods".

</details>

### M2 — The metrics paragraph (l.123) contradicts its sources — ✅ RESOLVED in this chapter (Preliminaries knock-on open)
- **Status (re-check 2026-11-12):** l.128 now says the assessment evaluates explanations "that are
  faithful and concise with respect to the model". The ground-truth argument and the fidelity and sparsity
  metrics are cited to `yuan2022`, and `stevens2022` is credited only with "a clear framing… for predictive
  process monitoring". This matches both sources.
- **Remaining:**
  - Optional: name Stevens' own metrics (parsimony, functional complexity, monotonicity) in half a
    sentence, so that "clear framing" has content. Grammar: "Stevens et al. … provides" → "provide".
  - **Preliminaries knock-on, still open (re-check 2):** `preliminaries.tex:434` Def. *Fidelity* (incl.
    Characterization) still cites `nandan2025`, and `preliminaries.tex:450` Def. *Sparsity* still cites
    `stevens2022` (these were l.344/354 before Preliminaries was edited). The same citations are carried over in `reviews/preliminaries_fixed.tex:438, 454`.
    The suggested fix: cite `yuan2022` for fidelity and sparsity and `amara2022` for characterization.
    `amara2022` is in the bib but cited nowhere yet.

<details><summary>Original finding</summary>

- **Quote:** "The assessment on an explainer's technique aims to evaluate how good the explainer is at
  generating explanations that humans can comprehend."
- **Yuan 2022 §7.2.1:** "the explanations should be faithful to the model. They should identify input
  features that are important for the model, **not our humans**." Fidelity and sparsity are
  model-perspective metrics.
- The "no ground truth in real-world data" argument comes from Yuan §7 ("lack of ground truths").
  Stevens 2022 doesn't use the term; its contribution is the specific metrics (parsimony and
  functional complexity for interpretability, monotonicity for faithfulness), and the chapter never
  names them.
- **Knock-on effect in Preliminaries** (outside this chapter, but this section is what grounds it):
  - `preliminaries.tex` Def. *Sparsity* cites `stevens2022`, but Stevens never mentions sparsity.
    Yuan 2022 §7.2.2 defines it.
  - Def. *Fidelity* (incl. *Characterization*) cites `nandan2025`, but "characterization" doesn't
    appear in Nandan. It most likely comes from GraphFramEx (Amara et al., 2022). Verify, and cite the
    real source.
- **Fix:** rewrite l.123 so that metrics measure faithfulness and conciseness *with respect to the
  model*. Cite `yuan2022` for ground truth, fidelity and sparsity, and `stevens2022` for the PPM-specific
  framing and its metrics.

</details>

### M3 — Gradient methods: wrong citation, and the method used is never named (l.103) — ✅ RESOLVED
- **Status (re-check 2, 2026-11-12):** l.107 now reads "Gradient×Input \cite{shrikumar2017} and
  Integrated Gradients \cite{sundararajan2017}". Nothing left. (Note: Gradient×Input goes back to
  Shrikumar et al.'s 2016 arXiv note; the DeepLIFT ICML paper discusses and benchmarks it, so citing it is
  acceptable.)
- **Status (first re-check 2026-11-12, superseded):**
  - ✅ l.106: the extension of gradient methods "into the graph domain" now cites `yuan2022`, and
    `sundararajan2017` was removed from that sentence.
  - ✅ l.107: the two methods used are named: "Gradient×Input and Integrated Gradients".
  - ✗ Neither method has its own citation. `sundararajan2017` and `shrikumar2017` are both in the bib.
    `sundararajan2017` is cited only in Preliminaries, and `shrikumar2017` is cited nowhere.
- **Remaining:** l.107 → "…Gradient×Input \cite{shrikumar2017} and Integrated Gradients
  \cite{sundararajan2017}."

<details><summary>Original finding</summary>

- **Quote:** "These methods were not originally designed with GNNs in mind but… they were expanded
  into the graph domain [sundararajan2017]."
- Sundararajan et al. introduce Integrated Gradients for deep networks in general. Graphs appear only
  as one molecular example. The extension of gradient/feature methods to GNNs (SA, Guided BP, CAM,
  Grad-CAM) is Yuan 2022 §4.
- The framework actually uses **Gradient×Input and Integrated Gradients** (`models.tex:166`). Neither
  is named in Related Works.
- **Fix:** cite `yuan2022` for the GNN extension and `sundararajan2017` when naming IG explicitly.
  Add a source for Gradient×Input (e.g. Shrikumar et al., 2017).

</details>

### M4 — LOO and Shapley sampling attributions (l.92) — ✅ RESOLVED
- **Status (re-check 3, 2026-11-12):** the duplicate clause at l.94 is gone. LOO is introduced once,
  cited to `limonroejurafsky2017` for erasure only, and the Shapley link is stated as the thesis's own.
  Small side effect: the old sentence said these methods "can be extended for use with GNNs by applying
  this mask methodology"; that link to the preceding sentence about masks is now gone. Optional: "…are
  examples of perturbation-based explanations that can be applied to GNNs through masks."
- **Status (re-check 2, 2026-11-12):** l.94 now contains the suggested sentence: "Leave-One-Out (LOO)
  erasure \cite{limonroejurafsky2017} measures the effect of removing a single element; in Shapley terms,
  this is the element's marginal contribution to the full coalition." The citation is now correct.
  - **Leftover:** the old clause is still in the sentence before it: "…or Leave-One-Out (LOO)
    methodologies, which apply the same logic as Shapley values but consider only one feature at a time
    as opposed to the entire feature space, can be extended…". This repeats the acronym definition and
    says the same thing less precisely. Suggested: "Methods such as Shapley Values, mentioned above, or
    Leave-One-Out (LOO) erasure \cite{limonroejurafsky2017} can be extended for use with GNNs by applying
    this mask methodology. LOO measures the effect of removing a single element; in Shapley terms, …".
- **Status (first re-check 2026-11-12, superseded):**
  - ✅ l.94: Lundberg is now cited separately: "…ApproShapley algorithm \cite{castro2009} or through
    other approximations \cite{lundberg2017}."
  - ✗ l.94 still says LOO methodologies "\cite{limonroejurafsky2017}, which apply the same logic as
    Shapley values but consider only one feature at a time". Li et al. never make the Shapley link.
- **Remaining:** cite Li et al. only for LOO/erasure and state the link as the thesis's own framing, e.g.
  "Leave-One-Out (LOO) erasure \cite{limonroejurafsky2017} measures the effect of removing a single
  element; in Shapley terms, this is the element's marginal contribution to the full coalition."
  This matches the efficiency/LOO-marginal remark added in `reviews/preliminaries_fixed.tex` (ADD M7).

<details><summary>Original finding</summary>

- "LOO methodologies [limonroejurafsky2017], which apply the same logic as Shapley values but consider
  only one feature at a time." Li et al. describe representation *erasure* and never mention Shapley.
  The LOO↔Shapley relation (LOO = marginal contribution with respect to the full coalition) is your
  own framing. State it as such, or cite a source that makes the link.
- "estimation methods such as Monte Carlo permutation sampling described in Castro et al.'s
  ApproShapley algorithm [castro2009][lundberg2017]". Castro is correct here. Lundberg & Lee's
  estimator is Kernel SHAP (weighted linear regression), not permutation sampling, so cite Lundberg
  separately, as "other approximations exist".

</details>

### M5 — Substantive claims with no citation — ◐ PARTLY RESOLVED
**Status (re-check 3, 2026-11-12):** `morris2019` is now on the right sentence ("…k-dimensional GNN is a
homogeneous GraphConv-based operator \cite{morris2019}…", l.57). Everything else is unchanged: l.44 is an
uncited repeat of l.43; l.75 and l.98 are uncited; l.118 is partly cited; l.57 and l.135 need code-repository
citations. Count: 5 of 10 fixed, 3 partly (l.57 now only lacks the repository cite), 2 open.

**Status (re-check 2, 2026-11-12):** 5 of 10 rows fixed, 3 partly fixed, 2 still open.

| Now | Claim | Change since the first re-check | Status |
|---|---|---|---|
| 43–44 | GNNs beat flattened encodings | `adams2023` moved to l.43. l.44 ("Subsequent research has shown… outperform state of the art approaches using a flattened dataset") is now **uncited** and says the same thing as l.43 | ✅ l.43; merge l.44 into l.43 or delete it |
| 57 | HOEG k-dim GNN; no O2O edges; per-event target | `\cite{morris2019}` added, but at the end of the *second* point ("…object-to-event relations"). Morris et al. is the source of the k-dimensional GNN, not of HOEG's edge set | ◐ move `morris2019` to "Smit et al.'s k-dimensional GNN \cite{morris2019}"; the repository citation is still missing |
| 75 | feature attribution in molecular science / IoT | unchanged | ✗ |
| 98 | GNNExplainer edge-mask limit on heterogeneous graphs | unchanged; `fey2019` still uncited | ✗ |
| 118 | counterfactual taxonomy | unchanged | ◐ |
| 135 | Zhai's released code | unchanged | ◐ |

**Status (first re-check 2026-11-12, superseded), current line numbers:**

| Old → now | Claim | Status |
|---|---|---|
| 27–28 → 28 | tabular → sequential; LSTMs | ✅ `adams2022` |
| 31–33 → 33 | deficiency / convergence / divergence | ✅ `adams2022` (optional: add `vanderaalst2019`, in the bib, uncited) |
| 43 → 43 | "GNNs have shown improvement… compared with a flattened encoding" | ✗ still uncited. l.44 (`adams2023`) says nearly the same thing; merge the two sentences, or move the cite to l.43 |
| 64–65 → 66 | white-box vs. black-box | ✅ `stevens2022` |
| 73–74 → 75 | feature attribution in molecular science / IoT | ✗ still uncited; cite or cut. (Counterfactuals in recommenders / molecular science were cut ✅) |
| 94 → 96 | masks by backpropagation; explanation subgraph | ✅ `ying2019` |
| 96 → 98 | GNNExplainer can't edge-mask heterogeneous graphs | ✗ still uncited and still reads as a property of the method. Say it is a PyTorch Geometric limitation and cite `fey2019` (in the bib, uncited) with the PyG version (2.8.0) |
| 114–117 → 118 | counterfactual taxonomy (perturbation / heuristic / search) | ◐ `pradoromero2024` is cited at l.116 and l.120 but not on the taxonomy sentence itself (l.118) |
| 56 → 57 | HOEG: GraphConv + `to_hetero()`; no O2O edges; predicts at every event in one pass | ◐ content **confirmed against the code** (below), but still uncited; `morris2019` still uncited |
| 130 → 135 | Zhai's released implementation uses one node type | ◐ now cites `zhai2025` (the paper); the claim is about the released code, so cite the repository too |

- **HOEG code check for l.57 (2026-11-12):** all three claims hold.
  - `experiments/order_management/feature_encodings/hoeg/run_hoeg_otc.py:34–38` sets
    `events_target_label = EVENT_REMAINING_TIME`, `graph_level_target = False` and
    `target_node_type = "event"`. The BPI17 and CS runs also set `graph_level_target: False`.
  - `experiments/hoeg.py:314` attaches the label to every event node (`hetero_data[event].y`). The
    dataset builds one graph per feature graph (process execution), with no prefix construction.
  - `models/definitions/geometric_models.py:166–167` (`HigherOrderGNN`) uses `pygnn.GraphConv`.
  - `hoeg.py:491–495` rejects object–object edges.

  So "predicts remaining time at every event node of a complete process execution in a single forward
  pass" is correct. It is also **not** what the HOEG reading notes say ("one remaining-time value per
  process execution"); the notes are wrong on this point. Since none of this is in the paper, cite the
  repository (e.g. a `@misc` entry for Smit et al.'s OCPPM code) together with `morris2019` for the
  k-dimensional GNN.

<details><summary>Original finding</summary>

| Line | Claim | Suggested source |
|---|---|---|
| 27–28 | tabular → sequential encodings; LSTMs | `adams2022` (states this directly: "tabular and sequential encodings have been heavily used… LSTMs"); optionally Tax et al. 2017 |
| 31–33 | flattening; deficiency / convergence / divergence | `adams2022` (defines all three with sources); original: van der Aalst 2019, *Object-Centric Process Mining: Dealing with Divergence and Convergence in Event Data* (SEFM) |
| 43 | "GNNs have shown improvement… compared with a flattened encoding" | Uncited, and Adams 2022 doesn't claim GNN superiority (its Table 3 MAEs for regression, LSTM and GNN are close). Move `adams2023` here, or soften the claim. l.45 already gives the counter-evidence. |
| 64–65 | white-box vs. black-box models | `stevens2022` (see C3) |
| 73–74 | feature attribution in molecular science / IoT; counterfactuals in recommenders / molecular science | Uncited. Nandan 2025's application tables or Prado-Romero 2024 could support this; otherwise cut. |
| 94 | masks optimized by backpropagation; "explanation subgraph" | `ying2019`, `yuan2022` |
| 96 | GNNExplainer can't edge-mask heterogeneous graphs | This is a **PyG implementation** limit, not a claim from the paper. Say so, and cite PyG (Fey & Lenssen 2019) or the docs/version. |
| 114–117 | counterfactual taxonomy (perturbation / heuristic / search) | `pradoromero2024` (where it comes from) |
| 56 | HOEG uses GraphConv + `to_hetero()`; no object-to-object edges; predicts at every event in one pass | None of this is in the paper, which says only "adapted from a homogeneous counterpart". It comes from the released code, so cite the repository. Your HOEG reading notes record its target as **one remaining-time value per process execution**; re-check that against the "every event node" wording. HOEG's k-dim GNN is Morris et al. 2019 (*Weisfeiler and Leman Go Neural*), uncited. |
| 130 | Zhai's released implementation uses one node type | Also from code, so cite the repository. |

</details>

### M6 — Coverage: parts of the thesis that Related Works doesn't ground — ◐ PARTLY RESOLVED
- **Status (re-check 3, 2026-11-12):**
  - ✅ **l.104:** the `lundberg2017` citation and the "follows… presented… presented" wording are gone. The
    sentence now reads "This work's global implementation pools LOO effects and then re-estimates Shapley
    values in order to provide an aggregate measure of the impact each element has across multiple
    traces." That is accurate (it matches `def:global_pool`). Optional: point to the definition, or cite a
    precedent for aggregating local attributions.
  - ✅ **l.122:** now "An example of a PPM-specific counterfactual method is the LORELEY method…", so it
    is no longer classed as search-based, and the duplicate sentence is gone.
  - ✗ **Table row l.159:** still "Adapted as this thesis's counterfactual template…". Suggested: "Reviewed;
    PPM counterfactual background — the thesis's counterfactual follows Zhai et al."
- **Status (re-check 2, 2026-11-12):**
  - ◐ **Global / aggregate explanations (l.104):** "hollistic" is fixed, and a citation was added: "This
    work's global implementation follows in the work presented by Lundberg et al. \cite{lundberg2017} who
    presented SHAP summary plots for aggregate local values." **The citation doesn't support the claim.**
    SHAP summary plots aren't in the NeurIPS 2017 paper (see the correction note at the top; the error
    came from this review's own suggestion). Options:
    - (a) add Lundberg et al. 2020, *From local explanations to global understanding with explainable AI
      for trees*, Nat. Mach. Intell. 2(1):56–67, DOI 10.1038/s42256-019-0138-9, and cite it for summary
      plots and global importance; or
    - (b) keep `lundberg2017` only for "SHAP values are local attributions that can be aggregated" and cite
      `adams2022` for the precedent in OC-PPM (its bee-swarm plot of SHAP values over graph edges).

    Also, "follows" is too strong. The thesis pools LOO δ means (flat or time-normalized) and re-estimates
    Shapley on the top labels (Definition `def:global_pool`), which is *in the spirit of* mean-|SHAP|
    importance but not the same procedure. Suggested: "Aggregating local attributions into a global
    ranking follows the idea behind SHAP summary plots \cite{…}." Grammar: "follows in the work presented by
    … who presented".
  - ◐ **LORELEY (l.122):** a new sentence was added ("LORELEY is an example of a PPM-specific
    counterfactual method."), but the previous one still opens "Another example of this methodology", which
    still places LORELEY in the search-based class, and the two sentences now say the same thing. Drop
    "Another example of this methodology used in PPM is" and start "The LORELEY method extends LORE…".
  - ✗ **Template contradiction:** the table's LORELEY row (l.159) is unchanged ("Adapted as this thesis's
    counterfactual template…").
  - ✅ OCEL 2.0 (full stop at l.20 still missing), ✅ Zhai placed as search-based (l.123), ✅ IG and
    Gradient×Input now cited (M3).
- **Status (first re-check 2026-11-12, superseded):**
  - ✅ **OCEL 2.0:** l.20 now says "All OCELs used in this work follow the current OCEL 2.0 specifications
    outlined by Berti et al. \cite{berti2024}". The full stop is missing.
  - ✅ **Counterfactual approach used:** l.123 places the thesis's method, based on Zhai et al., as
    search-based, using local-subgraph dissimilarity. Optional: add half a sentence saying the candidates
    are real test-set prefixes (retrieval), since that is what makes it search-based rather than generative.
  - ◐ **Global / aggregate explanations:** a paragraph was added at l.104 ("aggregated (global) Shapley
    analysis…"). It cites nothing and doesn't connect to prior work. Cite `lundberg2017` (SHAP summary
    plots aggregate local values) and/or `adams2022` (bee-swarm over edges). Typo: "hollistic" → "holistic".
  - ◐ **IG / Gradient×Input:** named but uncited (see M3).
  - ✗ **Template contradiction:** the table's LORELEY row (l.159) still says "Adapted as this thesis's
    counterfactual template…", while l.123 and l.141 make Zhai the template.
- **New point:** l.122 calls LORELEY "another example of this methodology" (search-based). LORELEY
  generates counterfactuals with a genetic algorithm, so it fits better as perturbation/heuristic (or
  generative) background. Reword it as "a PPM-specific counterfactual method", without assigning it to
  the search-based class.
- **Remaining:** fix the LORELEY table row (e.g. "Reviewed; PPM counterfactual background — the
  thesis's counterfactual follows Zhai et al."), reword l.122, and cite the l.104 paragraph.

<details><summary>Original finding</summary>

See the coverage matrix below. The ones that matter most:
- **OCEL 2.0:** used by name in `models.tex` (3×) and in the intro, with no citation anywhere. Add the
  OCEL 2.0 specification (Berti et al., 2024) in §2.1.1, where OCELs are introduced.
- **The counterfactual approach actually used:** the thesis *retrieves* real test-set contrasts ranked
  by Zhai et al.'s graph dissimilarity. Zhai defines a counterfactual as the closest real subgraph
  predicted with the desired outcome, which is a search-based method. Related Works describes only
  LORELEY (genetic-algorithm generation) and NICE (tabular).
  - Add 2–3 sentences placing the chosen method in the search-based class (Prado-Romero), with
    Zhai's local-subgraph dissimilarity.
  - Clear up who the template is. The table says LORELEY is "adapted as this thesis's counterfactual
    template", while l.136 makes Zhai *the* template.
- **Global / aggregate explanations:** `results.tex` makes heavy use of aggregated (global) Shapley
  results. Related Works discusses model-level explainers only to reject them, and never mentions
  aggregating local attributions into global ones (e.g. SHAP summary plots in Lundberg 2017; the
  bee-swarm in Adams 2022). One paragraph would close this gap.
- ~~**HGT** (C1)~~ (resolved), and **IG / Gradient×Input** (M3).

</details>

### M7 — Internal inconsistencies — ◐ PARTLY RESOLVED
- **Status (re-check 3, 2026-11-12):** unchanged. l.102 and the LORELEY table row (l.159) are still
  open; l.141 still reads "this thesis template".
- **Status (re-check 2, 2026-11-12):** unchanged since the first re-check. l.102 and the LORELEY table
  row (l.159) are still open, and l.141 still reads "this thesis template".
- **Status (first re-check 2026-11-12, superseded):**
  - ✅ l.141 now reads "the only method that combines heterogeneous support, open-source code, and both
    factual and counterfactual explanations". Grammar: "this thesis template" → "this thesis's template".
  - ✗ l.102 still says "both model options were successfully tested on the thesis dataset", while the
    table's PGExplainer row (l.156) says "Homogeneous" and "Tested; rejected — heterogeneous integration
    too costly". The same sentence then says PGExplainer was rejected for integration cost, so
    "successfully tested" needs a qualifier (e.g. "PGExplainer was tested on a homogeneous version of the
    graph").
  - ✗ The LORELEY vs. Zhai template contradiction remains (see M6).

<details><summary>Original finding</summary>

- l.136: "Zhai et al.'s is the only one that natively supports heterogeneous graphs". But l.130 and
  the table say Zhai's *released* implementation uses a single node type, and the table lists
  HGExplainer and HTGExplainer as heterogeneous. Reword it as the only method that *combines*
  heterogeneous support (conceptually), open-source code, and both factual and counterfactual
  explanations.
- l.100: "both model options were successfully tested on the thesis dataset". The table lists
  PGExplainer as "Homogeneous… heterogeneous integration too costly". Clarify what "successfully
  tested" means (homogeneous variant?).
- The counterfactual template contradiction between LORELEY and Zhai (see M6).

</details>

### M8 — HOEG results are slightly misreported (l.55) — ✅ RESOLVED (grammar leftover)
- **Re-check 2 and 3 (2026-11-12):** the fragment is still there.
- **Status (re-check 2026-11-12):** l.55 now reports the result as inconclusive, "better predictions on
  one, slightly worse on the other two", which matches the paper.
- **Remaining (grammar):** the second sentence is a fragment ("While the heterogeneous structure provided
  better predictions on one, slightly worse on the other two."). Suggested: "The heterogeneous structure
  gave significantly better predictions on one dataset (BPI17) and slightly worse ones on the other two
  (OTC and FI)."

<details><summary>Original finding</summary>

- **Thesis:** "better predictions on one…, tied on a different one, and… lower results on another."
- **Paper:** "significantly better than EFG and LightGBM for BPI17… but slightly worse than EFG on the
  OTC and FI logs". The authors call the result inconclusive. Use "better on one, slightly worse on
  the other two".

</details>

---

## Minor
**Re-check 3 (2026-11-12):** no minor item changed.

**Re-check 2 (2026-11-12):** no minor item changed. Items 1, 2, 4, 9, 10 and 11 are still open.

**Status (re-check 2026-11-12), current line numbers:**

| # | Now | Status |
|---|---|---|
| 1 | l.14 | ✗ the broken sentence is unchanged |
| 2 | l.32 | ✗ "naive approach" still not explained |
| 3 | l.45 | — optional, not added (fine as is) |
| 4 | l.79 | ✗ still "As Galanti et al. … show" |
| 5 | l.81 | — optional Gherissi/GAT nuance not added (fine as is) |
| 6 | l.87 | ◐ now quoted and cited correctly; still Nandan's distinction rather than Yuan's input-dependent vs. model-wide one |
| 7 | l.116 | ✅ not in quotation marks |
| 8 | l.121 | ◐ "for heterogeneous tabular data" makes the tabular scope clear, but it is still presented as a graph search-based example; add "outside the graph setting" |
| 9 | l.48–54 | ✗ the overlap remains, and the weight/price example (l.50) is still uncited |
| 10 | l.140 | ✗ "Methodological template" is still a `\subsubsection` |
| 11 | §2.3 | ✗ `kipf2017` still cited only in `models.tex:150` |

<details><summary>Original minor items</summary>

1. **l.14:** the sentence is broken: "…can show business stakeholders that the information present in an
   event log related to a process execution that may be further analyzed."
2. **l.32:** say what Galanti 2023a's "naive approach" is: one that ignores object interactions.
3. **l.45:** supported. Consider adding the concrete figure (training time 8–10× longer; gradient
   boosting usually the most accurate).
4. **l.77:** "As Galanti et al. show… will not adopt" is stronger than the source. Galanti 2023b
   *argues* this, citing prior studies (Nunes & Jannach 2017), and runs a user study on
   intelligibility. Use "argue". Galanti 2023b is case-centric (see C2).
5. **l.79:** Gherissi 2025 uses GAT and claims attention "improves… interpretability", but presents no
   explanation analysis. Saying "do not provide any explainability method" is fair, but you could add
   that nuance.
6. **l.85:** Nandan's "need to access internal parameters" isn't the usual instance/model-level
   distinction (Yuan: input-dependent vs. model-wide). Prefer Yuan's definition.
7. **l.112:** Prado-Romero supports the general idea. The "why X instead of Y" phrasing is yours.
   Fine, but don't put it in quotation marks.
8. **l.117:** NICE is a tabular method inside a graph-counterfactual taxonomy. Say explicitly that it's
   given as non-graph background (the table already does).
9. **l.48–50 (new subsection):** overlaps with l.53–54 ("no longer necessary to aggregate…"). Merge
   them, or move the weight/price example into the HOEG subsection. The example is good but uncited.
   HOEG's own motivation (aggregating object features) can be cited for it.
10. **Structure:** "Methodological template" is a `\subsubsection` under "Explainability for
    heterogeneous graphs", but it is really the chapter's conclusion. Promote it to a `\subsection`,
    or add a closing "Research gap and positioning" section summarising C2's corrected gap.
11. **Kipf & Welling (GCN)** is cited in `models.tex` for the homogeneous baseline but not in §2.3,
    where homogeneous GNNs are introduced. Add it at l.40 or l.48.

</details>

---

## Bibliography hygiene (`references.bib`) — ✅ DONE 2026-11-11
Every field below was verified against Crossref/DOI records, Springer's own BibTeX export, PMLR pages,
the arXiv API or the local PDF header. The rebuild shows 0 BibTeX warnings and 0 undefined citations.

| Key | Issue | Status |
|---|---|---|
| `adams2022` | was `@misc` arXiv | ✅ `@inproceedings`, ICSOC 2022, LNCS 13740, pp. 36–53, DOI 10.1007/978-3-031-20984-0_3 |
| `huang2022` | was `@misc` arXiv | ✅ `@inproceedings`, EMCIS 2021, LNBIP 437, pp. 399–413, DOI 10.1007/978-3-030-95947-0_28 (`note = {LORELEY}` dropped) |
| `hsieh2021` | was `@misc` arXiv | ✅ `@inproceedings`, ICPM 2021 (IEEE), pp. 88–95, DOI 10.1109/ICPM53251.2021.9576881 |
| `brughmans2022` | was `@misc` arXiv | ✅ `@article`, *Data Min. Knowl. Discov.* 38(5), pp. 2665–2703, 2024 (online 2023), DOI 10.1007/s10618-023-00930-y. Key kept |
| `smit2024` | was `@misc` arXiv | ✅ published version found: `@inproceedings`, CAiSE 2024, LNCS 14663, pp. 231–247, DOI 10.1007/978-3-031-61057-8_14 |
| `mika2023` | no venue | ✅ `@inproceedings`, IEEE WI-IAT 2023, pp. 221–229, DOI 10.1109/WI-IAT59888.2023.00035 |
| `gherissi2025` | key 2025 vs `year = 2026` | ✅ Springer's citation export gives 2026 (online July 2025, print 2026). Key renamed to **`gherissi2026`** (one `\cite` updated in `related_works.tex:81`); added the LNCS series and DOI, removed the abstract. The LNCS volume number couldn't be verified, so it's left out |
| `hu2020` | arXiv leftovers | ✅ arXiv URL replaced by the DOI; field style normalised |
| `limonroejurafsky2017` | first posted 2016 | — left as is (acceptable) |
| `weinzierl2020` | — | — correct, unchanged |

Note: the IEEEtran style used by this build doesn't print the `doi` fields, but they're kept for completeness.

**In the bib but unused in this chapter, and relevant:**
- `sindhgatta2020`: XAI for predictive process analytics. Would fit the case-centric half of l.81 (optional).
- `meyes2019`: ablation studies. Fits l.131, where Zhai's ablation analysis is discussed.
- `kipf2017`: see minor item 11.

**Missing entries — ✅ all added** (end of `references.bib`, "added from review" block). They are
**not cited yet**, so BibTeX won't list them until a chapter cites each one.
*Re-check 2026-11-12:* `berti2024` is now cited (l.20). *Re-check 2:* `morris2019` (l.57) and
`shrikumar2017` (l.107) are now cited too; `vanderaalst2019`, `fey2019` and `amara2022` are still cited in
no chapter. If option (a) in M6 is taken, a Lundberg et al. 2020 entry is needed.

| New key | Reference | Verified | Where to cite (from this review) |
|---|---|---|---|
| ~~`hu2020`~~ | HGT | already added earlier | l.58, l.138, `models.tex:89` ✅ |
| `berti2024` | OCEL 2.0 Specification, arXiv 2403.01975 | arXiv API | §2.1.1, where OCELs are introduced; `models.tex` uses of "OCEL 2.0" (M6) |
| `vanderaalst2019` | Object-Centric Process Mining: Divergence and Convergence, SEFM 2019, LNCS 11724, pp. 3–25 | Crossref + Springer listing | l.33, deficiency/convergence/divergence (M5) |
| `morris2019` | Weisfeiler and Leman Go Neural, AAAI 2019, 33(01), pp. 4602–4609 | Crossref | l.53/57, HOEG's k-dim GNN (M5) |
| `fey2019` | PyTorch Geometric, ICLR 2019 RLGM workshop, arXiv 1903.02428 | arXiv API | l.57 (`to_hetero()`), l.98 (PyG GNNExplainer edge-mask limit) (M5) |
| `amara2022` | GraphFramEx, LoG 2022, PMLR 198 | PMLR page + full text: defines the "characterization score" combining Fid+ and Fid− ✓ | Preliminaries, Characterization definition (replacing `nandan2025`) (M2) |
| `shrikumar2017` | DeepLIFT, ICML 2017, PMLR 70, pp. 3145–3153 | PMLR page + full text: explicitly discusses and benchmarks "gradient × input" ✓ | l.105, alongside `sundararajan2017`, when naming Gradient×Input (M3) |

---

## Coverage matrix
*Updated 2026-11-12 (re-check 3); current line numbers.*

| Thesis component (where used) | Grounded in Related Works? | Status |
|---|---|---|
| Process mining / PPM | §2.1 (`vanderaalst2012`, `adams2022`) | ✓ C3 citations fixed |
| OCEL / object-centric paradigm | §2.1.1 | ✓ concept; ✓ OCEL 2.0 (`berti2024`, l.20) |
| Flattening problems | l.33 | ✓ `adams2022` (optional `vanderaalst2019`) |
| Graph encoding (Adams) | l.34 | ✓ |
| Homogeneous GNNs / GCN baseline | §2.3 (`khemani2024`) | ⚠ no GCN cite (minor 11) |
| GBT baseline / GNN-vs-GBT debate | l.32, l.45 | ✓ |
| HOEG / k-dim GNN baseline | §2.3.2, l.53–57 | ✓ C4; ✓ `morris2019`; ◐ M5 (l.57 confirmed in code, no repository cite) |
| HGT model | l.58 (`hu2020`, architecture described), l.141 | ✓ C1 resolved (also cited in `models.tex:89`) |
| LOO | l.94, l.103 | ✓ M4 resolved |
| Shapley + ApproShapley | l.74, l.94 | ✓ (Lundberg now "other approximations") |
| Integrated Gradients / Gradient×Input | l.106–107 | ✓ M3 (`shrikumar2017`, `sundararajan2017`) |
| GNNExplainer (comparison) | l.98, l.102 | ✓ (PyG caveat still missing, M5) |
| Counterfactual: retrieval + Zhai dissimilarity | l.115–123, l.135 | ✓ placed as search-based (l.123); ⚠ LORELEY table row (M6/M7) |
| Fidelity / sparsity / characterization | l.128 | ✓ in this chapter; ⚠ Preliminaries citations (M2) |
| Global / aggregate Shapley | l.104 | ✓ described accurately, uncited (it's the thesis's own method; optional precedent cite) |
| Heterogeneous-graph XAI gap | l.113, l.131 | ✓ M1 (stated as own finding) |
| Zhai template | l.123, l.135–141, table | ◐ M7 (l.141 ✓; LORELEY row) |
| Stakeholder presentation / dashboard | intro only | optional: one line linking to Galanti 2023b's user study |
| Datasets (Knopp, Wei) | not needed here | — |

The intro's new claims are backed by this chapter: "Additional research showed…" by l.81 (C2 now
fixed), and "tools… available with heavy restrictions" by l.129–130. Add cross-references
(`Section~\ref{…}`) from the intro. The "eight methods" count at l.136 matches the
table (8 rows) ✓.

---

## Per-citation check
*Rows marked 11-12 were re-checked on 2026-11-12 with current line numbers; other rows keep the original numbering.*

S = supported · P = partially supported / wording issue · N = not supported · U = unverified

| Key | Line(s) | Claim | Verdict | Note |
|---|---|---|---|---|
| hu2020 | 58, 138 | HGT: per-type projections, type-specific attention, relative temporal encoding | S | added after the first review (C1) |
| vanderaalst2012 | 9 | PM bridges data mining & BPM; event log definition | S | "important bridge between data mining and business process modeling" |
| adams2022 | 17 | enhancement takes features → insights | S | verbatim, needs quotes (C3) |
| adams2022 | 20 | two assumptions; insurance claims | S | |
| gherissi2023 | 20 | events with multiple object types / predecessors | U | PDF unreadable; wording is Adams 2022's (C3) |
| galanti2023a | 32 | flattened OC features + GB beat a naive approach | S | "compared with a naïve approach that overlooks the object interactions" |
| adams2022 | 34 | graph encoding; five perspectives | S | |
| deleoni2016 | 34 | feature framework adapted by Adams | U | no local copy; Adams says "Similar to de Leoni et al." ✓ |
| adams2022 | 39 | encoding usable for GNNs | S | |
| khemani2024 | 40, 42 | message passing = aggregate + update; tasks | S | |
| adams2023 | 43 | structure-preserving encoding beats flattened | S (abstract) | moved from l.44 to l.43 (re-check 2); l.44 is now an uncited repeat |
| galantiDeleoni2024 | 45 | 2 processes, 21 KPIs; GNNs worse and slower | S | 8–10× training time |
| smit2024 | 53–57 | HOEG design and results | S (11-12) | C4 ✅, M8 ✅; l.57 code-sourced details confirmed but need a repository cite (M5) |
| stevens2022 | 69 | interpretability vs. explainability | S | its §3.1; but l.64–68 is also from there, uncited |
| lundberg2017 | 72 | Shapley payout = prediction − average | S (general knowledge) | no local copy |
| lundberg2017 | 94 | "other approximations" | S (11-12) | M4 Lundberg half fixed |
| galanti2023b | 79, 81 | stakeholders won't adopt without explanations; Shapley | P | "argue", not "show"; now correctly case-centric ✅ |
| mehdiyev2025 | 77 | survey; OC-XAI is an open challenge | S | §5.4 "fundamentally challenges traditional explanation approaches" |
| weinzierl2020 | 81 | LRP; case-centric | S | ✅ C2 resolved |
| wickramanayake2022 | 81 | attention; case-centric | S | ✅ C2 resolved |
| pasquadibisceglie2021 | 81 | neuro-fuzzy; case-centric | S | ✅ C2 resolved |
| hsieh2021 | 81 | counterfactual; case-centric | S | ✅ C2 resolved |
| huang2022 | 81, 122 | counterfactual; LORELEY extends LORE + control flow | S | ✅ C2; ✅ l.122 now "a PPM-specific counterfactual method" (re-check 3); table row l.159 still says "template" |
| galanti2023a | 81 | object-centric, Shapley on flattened encoding | S | now described as tabular ✅ |
| gherissi2026 (was gherissi2025) | 81 | graph-based OC-PPM, no XAI | S | GAT-attention nuance (minor 5) |
| deleonieVolpato | 81 | graph-based OC-PPM, no XAI | S | 0 hits for "explain" |
| nandan2025 | 82–86 | GNN-XAI taxonomy | S | verbatim at l.85 (C3) |
| nandan2025 | — | no heterogeneous implementations | — | ✅ citation removed from l.131 (M1, re-check 2); could be re-added for "open direction" |
| limonroejurafsky2017 | 94 | LOO erasure | S (11-12, re-check 3) | ✅ M4 resolved; duplicate clause removed |
| castro2009 | 92 | ApproShapley permutation sampling | S | |
| ying2019 | 96, 98 | model-agnostic; compact subgraph | S | edge-mask limit is PyG's, still uncited (M5, 11-12) |
| luo2020 | 98 | parameterized mask network; generalization | S | |
| sundararajan2017 | 107 | Integrated Gradients | S (11-12, re-check 2) | ✅ M3 |
| shrikumar2017 | 107 | Gradient×Input | S (11-12, re-check 2) | ✅ M3; DeepLIFT paper discusses and benchmarks G×I |
| morris2019 | 57 | k-dimensional GNN | S (11-12, re-check 3) | now on the right sentence ✅ |
| lundberg2017 | — (was 104) | SHAP summary plots | — | ✅ removed from l.104 in re-check 3 |
| wang2023 | 107 | probabilistic generative model-level patterns | S | |
| yuan2022 | — | heterogeneous gap | — | ✅ citation removed from l.131 (M1, re-check 2) |
| yuan2022 | 106 | gradient methods extended to graphs | S | added 11-12 (M3) |
| yuan2022 | 128 | ground truth; fidelity, sparsity | S | ✅ M2 resolved 11-12 |
| pradoromero2024 | 116, 120 | complement to factual; heuristic-based quote | S | taxonomy sentence l.118 still uncited (M5) |
| brughmans2022 | 117 | NICE: nearest unlike neighbour, heterogeneous tabular | S | |
| stevens2022 | 128 | PPM framing for metrics | S (11-12) | ✅ M2; ground truth now credited to Yuan |
| mika2023 | 127 | HGExplainer: meta-path, mutual information, recommender/link prediction | S | "no open source" is your own finding |
| li2023 | 128 | HTGExplainer: heterogeneous + temporal; code exists | S | the DGL detail comes from the code |
| zhai2025 | 123, 135–141 | design; search-based CF; three XAI types (AA, FA, CE) | S | l.141 wording ✅ (M7); released-code details at l.135 still need a repository cite (M5) |
