# Final-pass review — Chapter 2, Related Works

**File:** `thesis_parts/latex_template/chapters/related_works.tex` (165 lines). Line numbers refer to
the current working tree. They match commit `8628549` except that the table now ends at l.165.

**Review history:**
- **First pass:** 2026-11-13, at commit `8628549`.
- **Re-review (this version):** 2026-11-13, on the working tree. The chapter was read again in full
  after the must-fix batch (items 8 and 9), which rewrote l.101 and the LORELEY row (l.158). Nothing
  else in the chapter has changed since the first pass.

**Method.**
- **Earlier open items.** The items still open in `related_works_review.md` were re-checked by
  content.
- **Self-claims.** Every statement about this thesis's own methods, results or baselines was checked
  against Models, Preliminaries, the final Results and the Conclusion.
- **Citations.** Full cite/bib cross-check re-run on the working tree.
- **Build.** XeLaTeX build: clean, 97 pp.

**Markers:** ✗ open, ◐ partly resolved, ✅ resolved.

## Summary

| Severity | Total | Open | Items |
|---|---|---|---|
| Critical | 0 | 0 | — |
| Major | 2 | 0 | M1 ✅, M2 ✅ (both fixed in the must-fix batch) |
| Minor | 15 | 14 | 1–8 carried over (8 extended); 9–15 new on re-review; 10 ✅ |

- **No factual errors remain.** Both majors are fixed, and the new wording of l.101 and l.158 matches
  Results and Models.
- **Every self-claim is consistent with the rest of the thesis.** The one exception, the
  computational-cost wording (minor 10), was fixed on 2026-11-13.
- **The rest is wording and consistency.**

---

## Major

### M1. GNNExplainer claim and misplaced `fey2019` (l.101). ✅ fixed 2026-11-13 (must-fix item 8)

- **Now.** "…since PyTorch Geometric's implementation cannot learn an edge mask for a heterogeneous
  model such as HGT \cite{fey2019}, and its explanations were consistently less faithful (lower
  characterization) than those of the chosen methodology (Figure~\ref{fig:loo_comparison})."
- **Checked against Results l.111.** LOO's characterization is significantly higher on all three
  KPIs, so "consistently" holds. The sentence no longer claims anything about sparsity, which is
  mixed.
- **Still open.** l.97 states the same edge-mask limitation as a property of GNNExplainer itself
  rather than of the PyTorch Geometric implementation (minor 13).

### M2. Which work is "this thesis's template" (l.140, l.158, l.161). ✅ fixed 2026-11-13 (must-fix item 9)

- **Now.** The LORELEY row (l.158) reads "Reviewed; its idea of contrasting outcomes across a
  decision boundary is kept, adapted to regression and to the retrieval of real executions…". Zhai
  et al. is the only work called the template (l.140, l.161), in line with Models l.205.
- **Build.** The longer cell adds no overfull boxes; the table still has its 15 pre-existing ones.
- **Table 2.1 redrawn in portrait (2026-11-13, after the re-review).** The landscape `tabulary` with free-text
  cells became a portrait `tabular` with symbols and a legend in the caption. The Disposition column became a
  short Role column (LORELEY: "Idea kept"; Zhai: "Template"). A short caption form keeps the List of Tables
  clean, and `\label{sec:rw_hetero_xai}` was added. The cut nuance is in the prose (l.97–135). All 15
  overfull boxes are gone. Line numbers after l.129 shift by +1.

---

## Minor

### Carried over (all still open)

| # | Line | Issue | Fix |
|---|---|---|---|
| 1 | 14 | Broken sentence: "…can show business stakeholders that the information present in an event log related to a process execution that may be further analyzed." | "…can show stakeholders how a process is actually executed, as recorded in its event log." |
| 2 | 32 | "a naive approach" is never explained. | "…than a naive approach that ignores the interactions between objects" |
| 3 | 78 | "As Galanti et al. show … will not adopt" overstates the source. | "argue" |
| 4 | 43–44 | l.43 makes a claim and cites `adams2023`; l.44 ("Subsequent research has shown…") repeats it without a citation. | Merge the two sentences under one citation. |
| 5 | 101 | "While both model options were successfully tested on the thesis dataset PGExplainer was decided against…" reads as if both were adopted. A comma is missing after "dataset". | "Both methods were tested on the thesis datasets. PGExplainer was not adopted because…" |
| 6 | 139 | "Methodological template" is a `\subsubsection` under "Explainability for heterogeneous graphs". | Make it a `\subsection`, or merge it into the paragraph. |
| 7 | §2.3 | `kipf2017` (GCN) is cited only in Models. | Optional: cite it once at l.40–44. |
| 8 | 40, 45, 112 | Contractions: "They're" (l.40), "it's worth noting" (l.45, new), "doesn't" (l.112). | Expand all three. |

### New on re-review

| # | Line | Issue | Fix |
|---|---|---|---|
| 9 | 140 vs 134, 161 | **"Zhai et al.'s is the only method that combines heterogeneous support, open-source code, and both factual and counterfactual explanations."** The same chapter (l.134, and the table at l.161) says that their *released* implementation uses a single node type, so its heterogeneity comes only from five edge types. l.140 claims heterogeneous support without that qualification. | "…the only method that combines heterogeneous support (in its design, and through typed edges in its released code), open-source code, and…" Or drop "heterogeneous support" from the list and rely on the HGT architecture point made in the next sentence. |
| 10 ✅ fixed 2026-11-13 | 102 | **"…without incurring major computational cost"** conflicts with Conclusion l.18 ("they also have a high computational cost which limits its possible applications as process executions grow"). The removed Introduction sentence said the same as the Conclusion. LOO pre-selection *reduces* the cost; it does not make it minor. | "…at a computational cost far lower than running Shapley Values over the whole graph, although it still grows with the size of the execution (Chapter~\ref{chp:conclusion})." |
| 11 | 135 | **"…to quantify their impact at the instance level."** l.103 (and Results §global) extend the same explanation to an aggregate over all prefixes. Only the instance level is mentioned when the thesis is contrasted with Zhai's global ablation. | Optional: "…at the instance level, and aggregated over a sample of executions (Section~\ref{sec:rw_pert_exp})". |
| 12 | 80 | **"The research shows that no work has been done to apply explainability techniques on object-centric processes encoded as heterogeneous graphs."** This is a universal claim from a review of eight works plus one survey. | "Within the works reviewed, none apply…" or "To the best of our knowledge, no work has applied…". This also strengthens Introduction minor 5, which should point here. |
| 13 | 97 vs 101 | **The edge-mask limitation is attributed differently in the two places.** l.97 says "GNNExplainer is not able to perform edge-masking … for heterogeneous graphs", but since M1, l.101 correctly attributes it to *PyTorch Geometric's implementation*. | l.97: "…a limiting factor is that PyTorch Geometric's implementation cannot learn edge masks, and therefore cannot provide edge importance values, for heterogeneous graphs." |
| 14 | 93, 122, 126, 127, 131, 132 | **Grammar:** <ul><li>l.93 comma splice ("…computational intensity, having to obtain…")</li><li>l.122 missing comma after `\cite{zhai2025}`</li><li>l.126 "provide a way to provide"; "width of available XAI options"</li><li>l.127 "Stevens et al. … provides"</li><li>l.131 the HGExplainer sentence's subject ("its lack of … and its proposed scope being …") does not parse</li><li>l.132 comma splice ("…based on a DGL implementation, a port was attempted…")</li></ul> | <ul><li>l.93: "…computational intensity: obtaining…"</li><li>l.122: add the comma</li><li>l.126: "Given the range of available XAI options, a way to evaluate their effectiveness was also needed."</li><li>l.127: "provide"</li><li>l.131: "However, it has no open-source implementation and targets link-prediction/recommender-system tasks rather than general regression, which made it infeasible…"</li><li>l.132: "…DGL implementation. A port to PyTorch Geometric was attempted but was unsuccessful."</li></ul> |
| 15 | bib | **Unused entries** (re-checked): `amara2022`, `meyes2019`, `sindhgatta2020`, `vanderaalst2019`. They are not printed, so this is harmless. | Remove them, or cite them if they were meant to be used. |

**Not re-checked** (low risk and unchanged since 12 Nov): the taxonomy citation at l.118 and the
Zhai repository citation at l.134.

---

## Cross-chapter consistency

| Claim | Related Works | Other chapter | Status |
|---|---|---|---|
| HOEG/k-dim is the comparison baseline | l.52–57 | Models l.172/176; Results l.82 (corrected: k-dim trails HGT on every KPI) | ✓ |
| Heterogeneous vs homogeneous evidence "inconclusive" | l.55 | Results: HGT ≈ homogeneous GNN on 3 of 5 KPIs, better on 2; Intro l.21 | ✓ |
| GNNExplainer is a comparison point only; less faithful at equal size | l.101 | Models l.188, Results l.111 | ✓ M1 |
| Edge-mask limitation is PyG's heterogeneous implementation | l.101 ✓ / l.97 generic | Table l.154 | ◐ minor 13 |
| Counterfactual template = Zhai; LORELEY's idea kept | l.140, l.158, l.161 | Models l.205 | ✓ M2 |
| Zhai has heterogeneous support | l.140 (unqualified) | l.134, l.161 (single node type in released code) | ◐ minor 9 |
| LOO + Shapley cost | l.102 "far lower than … whole graph, still grows with execution size" (fixed) | Conclusion l.18 "high computational cost" | ✓ minor 10 |
| Global pooling: LOO pooled, Shapley re-estimated | l.103 | Preliminaries `def:global_pool`, Models l.190 | ✓ |
| HGExplainer / HTGExplainer rejected | l.131–132, l.159–160 | Conclusion l.18 | ✓ |
| No prior XAI on heterogeneous OCEL graphs | l.80 | Introduction l.14 (uncited) | ◐ minor 12 / Intro minor 5 |

## Citation cross-check (whole thesis, re-run on the working tree)

- 45 keys cited and 49 entries in the bib; none missing; no duplicates.
- Unused entries: see minor 15.
