# Final-pass review — Chapter 3, Preliminaries

**File:** `thesis_parts/latex_template/chapters/preliminaries.tex` (458 lines). Line numbers refer to
the current working tree. They are unchanged from commit `8628549`, because the 2026-11-13 edits
replaced text within existing lines (l.237 and l.446).

**Review history:**
- **First pass:** 2026-11-13, at commit `8628549`.
- **Re-review (this version):** 2026-11-13, on the working tree. The chapter was read again in full,
  all 458 lines. Since the first pass it has changed only through:
  - must-fix item 6 (M1, l.446);
  - minors 7 and 8 (l.237), both found during the Introduction re-review.

**Method.**
- **Merge check.** Each `% FIX #n` / `% ADD Mn` line of `reviews/preliminaries_fixed.tex` was
  matched against the chapter by 5-word shingles, after stripping comments. Partial matches were
  checked by hand, and minors 1–6 were re-checked line by line on the re-review.
- **Code check.** Each definition that describes something the code computes was re-checked. On the
  re-review this included the counterfactual band (`explainer.py` l.2149–2229) and the IG quadrature
  (`explainer.py` l.3464, Captum `n_steps=50`).
- **Cross-chapter.** The re-review checked every forward and backward reference against Related
  Works, Models and Results.
- **Earlier review.** `preliminaries_equations_review.md` (items 1–30, M1–M8) and its changelog
  (16/16 checks against the code).
- **Build.** Clean XeLaTeX build, 97 pp.

**Markers:** ✗ open, ◐ partly resolved, ✅ resolved.

**Table 3.1 redrawn in portrait (2026-11-13, after the re-review).**
- `tab:ocel_example` is no longer in a `landscape` environment.
- The Id column (activity + object, never referenced) was dropped, and the year moved into the caption (all
  timestamps are 2023-04).
- The full object identifiers are kept, and all 17 rows fit on one line each, so the Items column did not need
  to wrap after all.
- A short caption keeps the List of Tables clean.
- The table is now 30 lines long instead of 34, so every line number from l.57 on is 4 lower than quoted in
  this file.
- With the shorter table, Preliminaries again ends on p.32, so Models is back on p.33 and the thesis is 97
  pages again.

## Summary

| Severity | Total | Open | Items |
|---|---|---|---|
| Critical | 0 | 0 | — |
| Major | 2 | 0 | M1 ✅; M2 ✅ (new: the counterfactual band's default was misdescribed; fixed 2026-11-13) |
| Minor | 19 | 14 | 1–3 ✗, 4 ✅, 5 ✗, 6 ◐, 7–8 ✅; 9–10 ✅, 11–19 ✗ (new on re-review) |

- **The formal core is sound.** The definitions validated against the code in the earlier review are
  unchanged: LOO, Shapley/ApproShapley, global pooling, HGT layer, dissimilarity, fidelity and
  sparsity.
- **One description needed fixing (M2):** the counterfactual selection band, whose default disagreed
  with both Models and the code. Fixed on 2026-11-13, together with minors 9 and 10.
- **The rest is notation, precision and wording.** Minor 9 makes the same "minimal change" point
  already fixed in the Abstract, Introduction and l.237.

---

## Major

### M1. `def:fidelity` fixed the explanation at "ten nodes + viewpoint + fifteen arcs", but the method comparison uses induced arcs (l.446). ✅ fixed 2026-11-13 (must-fix item 6)

- **Now.** l.446 says the worked example (Figure `fig:fidelity_graph`) uses 10 + v + 15 arcs. The
  GNNExplainer comparison (Figure `fig:loo_comparison`) uses the arcs induced among the selected
  nodes.
- **Matches Results.** This agrees with Results l.111 and l.378.

### M2. The default counterfactual band is described as "the side of Φ(p′) opposite to the query" (l.426). ✅ (new; fixed 2026-11-13 with the text below)

- **What the text says.** "$B(p')$ is the target band of predicted values (by default the side of
  $\Phi(p')$ opposite to the query, beyond the first or third quartile of the candidates'
  predictions)".
- **How a reader takes it.** The default is read as *direction-adaptive*: a query with a high
  prediction would get low candidates, and one with a low prediction would get high candidates.
- **What the code does** (`explainer.py` l.2149, 2216–2228; Models l.205):
  - The default direction is fixed at **lower**: candidates are predicted below Q₁ of the pool, or
    below the query itself if the query already lies below Q₁.
  - Candidates must also be strictly below the query.
  - "higher" (above Q₃) is an explicit option.
  - "Opposite" in the code means the opposite *quartile* in the chosen direction, not the side
    opposite the query.
- **Why it matters.** This is the formal description of the selection rule. It contradicts Models
  l.205, and someone replicating from Preliminaries would implement a different rule.
- **Fix.** "…$B(p')$ is the target band of predicted values: by default the values below both the
  first quartile of the candidates' predictions and $\Phi(p')$ itself, or, when a higher value is
  desirable, above both the third quartile and $\Phi(p')$…"

---

## Minor

### Notation fixes from `preliminaries_fixed.tex` (carried over)

| # | Status | Line | Current | Corrected draft (FIX #) |
|---|---|---|---|---|
| 1 | ✗ | 19 | `$Tr \subset E^*$ of traces, i.e. sequences of events.` | `$Tr \subseteq E^*$`, "…such that each event $e\in E$ belongs to exactly one trace" (#1) |
| 2 | ✗ | 30 | `$L = (…)$. be a single-id event log` (stray full stop) | Remove the "." (#2) |
| 3 | ✗ | 32 | "an integer index $i\leq\|\tau\|$" | "$1\leq i\leq\|\tau\|$" (#2) |
| 4 | ✅ | 43–50 | The prediction-problem sentence. | Re-checked by diff: the only difference from #4 is a colon instead of a full stop at l.43. The content is fully merged; no change needed. |
| 5 | ✗ | 267 | `$X=\{x_j,v_j \in p\}$` | `$X=\{x_j \mid v_j \in p\}$` (#16), as l.255 already writes it |
| 6 | ◐ | 335, 363 | **l.335:** `$NT=OT\cup{ev}$` (the braces are lost, so it renders as OT∪ev). **l.363 (#22):** the overline and completeness lines are merged, but the end of the paragraph is not: "; since features are standardized, this reference places every feature at its training mean. The integral is approximated numerically with a 50-point Gauss–Legendre quadrature." The code confirms it: Captum IG with `n_steps=50`, Gauss–Legendre by default. | l.335: `$NT=OT\cup\{ev\}$` (#20). l.363: append the two sentences from the draft (l.367 of `preliminaries_fixed.tex`). |

### Added and fixed on 2026-11-13

| # | Status | Line | Issue | Applied |
|---|---|---|---|---|
| 7 | ✅ | 237 | **The counterfactual was described as minimal change** in the overview of *this thesis's* methods ("explore the minimal changes that could lead to a desired outcome"). The component retrieves the most similar real execution in the opposite prediction band (Models `sec:model_counterfactual`). Same issue as Abstract M1 and Introduction minor 1. | "Counterfactual analysis retrieves the most similar existing execution with a more desirable predicted value, such as a shorter remaining time until a process's completion, and shows the user how it differs from their input." |
| 8 | ✅ | 237 | **Trust overclaim:** "…ensuring the end user can trust the information provided". The metrics measure faithfulness; nothing shows they *ensure* trust. Same issue as Introduction M1. | "Finally, the metric assessment measures how faithfully each explanation reflects the model's behavior, giving the end user a basis for judging how far the information provided can be relied upon." |

### New on re-review

| # | Line | Issue | Fix |
|---|---|---|---|
| 9 ✅ fixed 2026-11-13 | 371 | **The counterfactual is justified as a minimal change.** The text says "Since the goal of a counterfactual explanation is to identify the minimum change that an input graph would require…, a proper counterfactual subgraph would be the one that is least dissimilar… since it would require the least amount of effort to change". This is the thesis's own method, and it retrieves a *real* execution. Low dissimilarity is a proxy for a small change, not a measure of the effort needed to reach it. l.367, the general definition, is fine. | "Because this thesis retrieves real executions rather than generating modified inputs, the least dissimilar candidate is used as a proxy for the smallest change: it is the existing execution that differs least from the input." |
| 10 ✅ fixed 2026-11-13 | 260 vs 257, 275, 436 | **The rationale for masking contradicts the arc treatment.** l.260 says structural removal "was decided against because such a structural change would provide explanations on a graph structure that did not really exist". But arcs *are* deleted: LOO (l.257), the Shapley value function for arcs (l.275) and both fidelities (l.436). | Scope l.260 to nodes: "For nodes, LOO masks the features…; removing the node itself was decided against because… Arcs carry no features, so they are deleted, which changes only the message paths and leaves every node in place." |
| 11 | 266–268, 424 | **Definition title and notation.** <ul><li>`def:Shap_Full` is titled "Permutation-*Sampling* Shapley Value" but defines the *exact* value; the sampling comes in `def:Shapley_approx`.</li><li>l.267 writes `M/S` for set difference.</li><li>`val(S)=\Phi(p,X^S)` (l.268) and `\Phi(q')`, `\Phi(p')` (l.424) drop the `[v]` index used everywhere else.</li></ul> | <ul><li>Title: "Shapley Value \cite{castro2009}".</li><li>`M\setminus S`.</li><li>`\Phi(p,X^S)[v]` and `\Phi(q')[v]`, or state once that the viewpoint index is omitted.</li></ul> |
| 12 | 5 | **The chapter intro over-promises.** It says the chapter introduces "the datasets chosen for this research and their associated processing… so it may be replicated". The datasets, the viewpoint/U/d choices and the processing pipeline are in Models (l.160 says so itself). Here they appear only as the illustrative Table `tab:ocel_example`. | "…the preliminary concepts used in the rest of the thesis, illustrated on an excerpt of one of the datasets; the datasets themselves and their processing are described in Chapter~\ref{chp:models}." |
| 13 | 191 | Hard-coded "explained in Section 2". It is Chapter 2, and Section 2 does not exist. | `Chapter~\ref{chp:relatedWorks}` (or `Section~\ref{sec:rw_gnns}`). |
| 14 | 200 | **Attribution.** "the trade-off for maintaining the underlying graph structure is worth it in terms of explainability \cite{galantiDeleoni2024} \cite{smit2024}". The two works report the *mixed accuracy*. The judgement that the trade-off is worth it for explainability is this thesis's position, not a finding of either source. The line also uses the contraction "it's". | "…has provided mixed results regarding their accuracy \cite{galantiDeleoni2024, smit2024}. This thesis argues that the trade-off is nevertheless worthwhile for explainability: by maintaining…". Write "it is". |
| 15 | 203 | **k-hop neighborhood.** It is defined as the nodes with dist *equal to* k, but after k iterations an embedding holds information from every node *within* k hops. | "…the set of nodes with $dist$ value at most $k$…" |
| 16 | 229 | **Symbol clash:** $L$ is both the number of HGT layers (l.229, $g_v^{(L)}$) and the event log (Definitions `def:sing_id_ev_log`, `def:ocel` and onwards). | Use another letter for the layer count, e.g. $n_{\mathrm{L}}$ or $\Lambda$. Update $g_v^{(L)}$ to match. |
| 17 | 310 | **GNNExplainer's explanation** is described as "a rich subgraph of the entire graph the GNN was trained on". It is a subgraph of the *explained instance's computation graph*, as the definition at l.314 states ($p_s\subseteq p$). | "…a subgraph of the explained process execution $p$ that maximizes…" |
| 18 | 328 | "LOO is one of the permutations of the graph that are accounted for through the usage of Shapley Values". LOO is one *marginal contribution* (coalition $M\setminus\{v_j\}$), as l.277–280 state formally. It is not a permutation. | "LOO is one of the marginal contributions that Shapley Values average over (the one for the coalition $M\setminus\{v_j\}$)." |
| 19 | 92, 251, 352, 383 | **Grammar.** <ul><li>l.92: "as they're shipped"</li><li>l.251: "these method needs"; "the impact the identified nodes have" (arcs are identified too)</li><li>l.352: "Because of these problems The second chosen method…" (capital T)</li><li>l.383: "rather than overload definition"</li></ul> | <ul><li>l.92: "as they are shipped"</li><li>l.251: "these methods need"; "the identified elements"</li><li>l.352: "Because of these problems, the second chosen method, Integrated Gradients, is used. It is defined as follows."</li><li>l.383: "rather than overloading Definition~\ref{def:dissim}"</li></ul> |

---

## Cross-chapter consistency

| Definition / claim | Used in | Status |
|---|---|---|
| `def:fidelity` (10 + v + 15) vs induced arcs | Results l.378 ✓, l.111 ✓ (both protocols stated at l.446) | ✓ M1 |
| Counterfactual band $B(p')$ default | Models l.205 ("lower", below Q₁ and the query); code | ✓ M2 fixed |
| Counterfactual = retrieval of the most similar real execution | l.237 ✓; l.371 ✓ (proxy wording) | ✓ minor 9 |
| Masking vs deletion | Nodes masked (l.255), arcs deleted (l.257, 275, 436); l.260 now scopes the rationale to nodes and explains arc deletion | ✓ minor 10 |
| `def:global_pool` (flat / normalized, ≤ r revisits) | Models l.190, Results l.202 ("up to 8") | ✓ |
| `def:hgt` | Models l.161 (W_τ collapse), Related Works (hu2020) | ✓ |
| `def:proc_exec_impl` | Models | ✓ |
| Process execution = connected subgraph (l.161) | Abstract ¶1 (after minor 4 fix) | ✓ |
| Remaining-time KPI (to the last KPI event, clipped at 0) | Models M5 ✓; Results l.21/28/35/41 still say "Elapsed time from…" | ◐ see 06_results minor 1 |
| Shapley (Castro ApproShapley, sampled) | Results l.120; Abstract/Intro now say "Shapley Values" without "full" | ✓ |
| Sparsity: \|A\| counts directed edges (l.457) | Results l.378 "2.4 % of the arcs" | ✓ |
| Edge-mask limitation of GNNExplainer is the heterogeneous implementation (l.325) | Related Works l.101 ✓ / l.97 (RW minor 13) | ✓ here |
| Shapley cost mitigated by LOO (l.251) | Related Works l.102 (fixed), Conclusion l.18 | ✓ |

## Verified

- **Fidelity and characterization formulas, sparsity, Shapley efficiency, LOO = marginal, edge
  deletion, HGT layer:** validated in `preliminaries_fixed_changelog.md` (16/16), and the chapter
  still holds those versions.
- **Counterfactual band:** checked against `explainer.py` l.2149–2229 (re-review). The default is
  `direction='lower'` with `target_band='opposite'`. See M2.
- **IG reference and quadrature:** zero reference = training mean (l.247, l.363) ✓; Captum
  `n_steps=50` (`explainer.py` l.3464), which confirms the draft sentence in minor 6.
- **References:** no undefined references or citations in this chapter (working-tree build,
  2026-11-13).
