# Review: equations in the Preliminaries chapter

File reviewed: `thesis_parts/latex_template/chapters/preliminaries.tex` (2026-11-12). The chapter itself
was **not** edited. Line numbers refer to that file.

**Verdicts**
- **OK**: correct, and matches the code.
- **Notation**: the meaning is right, but the notation needs fixing.
- **Code mismatch**: the formula is fine, but the code computes something else.
- **Wrong**: as written, the formula is false or empty.

**How each definition was checked**
1. Is it consistent on its own terms?
2. Does it match the cited source?
3. Does it match the code path that is cited?

Numeric checks came from read-only scratch scripts on the Order Management test graphs (`prelim_checks.py`
and `prelim_checks2.py` in the session scratchpad). They established four facts:
- Every undirected arc is stored twice. Object↔event and object↔object arcs appear as `to` + `rev_to`;
  `Events→Events` is stored symmetrically in one type (the largest test graph has 114 directed EE edges,
  all mirrored, with no self-loops).
- D(p,p′) never left [0,4] over 1,770 ordered pairs. The maximum was 3.45, every component was ≤ 1, and the
  largest asymmetry was |D(p,p′) − D(p′,p)| = 0.031.
- Shapley efficiency holds exactly for the code: Σφ = val(M) − val(∅) = 27.30 h on a 4-node test.
- The training target mean and std are 254 h and 220 h.

> **Corrections found while validating `preliminaries_fixed.tex` (2026-11-12):**
> - **Item 22.** Captum's IG uses a 50-point Gauss–Legendre quadrature, not a Riemann sum.
> - **Item 29.** Fidelity⁺ also zeroes the viewpoint node, because m_N includes it. The "m_N∖{v}" in the
>   item 29 snippet is wrong.
> - **M4.** The norm_total runs revisit distinct executions (`flat_distinct`).
>
> See `preliminaries_fixed_changelog.md`.

## Summary

| # | Definition (line) | Verdict | One-line issue |
|---|---|---|---|
| 1 | Single-id event log (14–23) | Notation | Tr ⊂ E\* should be ⊆; nothing ties each event to a trace |
| 2 | KPI function (30–32) | Notation | stray "." after the tuple; the index range needs 1 ≤ i |
| 3 | Remaining time (38) | **Code mismatch** | e_n is the last **KPI event** (PayOrder, …), not the final event; target is clipped at 0 |
| 4 | Single-id prediction problem (43–48) | Notation | the remaining-time KPI is indexed by i but forecast "for all k<i≤n" |
| 5 | OCEL (95–118) | Notation | 𝒬 is defined three times; the π_trace sentence is very long |
| 6 | Event-object graph (122–126) | Notation | the arc set uses {x,s,y}, a 3-set, for a labelled undirected edge |
| 7 | dist (129) | **Wrong** | wrong precedence in the signature; the codomain must include ∞ |
| 8 | Process execution (131–138) | **Wrong** + **Code mismatch** | O′ and E′ are empty as written (o′=o is not excluded); the code builds executions by O2O traversal, not by the distance rule |
| 9 | Text after def. 8 (140) | **Code mismatch** | executions are not connected components of OG_L; they overlap through shared objects and events |
| 10 | Prefix (145–151) | Notation + **Code mismatch** | A′ uses tuples while A uses sets; the code takes events strictly *before* the KPI event |
| 11 | Object-centric KPI (155–158) | Notation | "returns a vector", but every KPI here is one scalar per viewpoint node; 𝒲_ko is undefined |
| 12 | OC prediction problem (160–163) | OK | (wording only) |
| 13 | Training set and oracle (169–174) | Notation | 𝒟 is called a multiset and then "distinct pairs"; the KPI is indexed by viewpoint node |
| 14 | Message passing (182–187) | Notation | the iteration index n clashes with the k in the prose; `\newline` sits inside the formula; the HGT itself is missing (see M2) |
| 15 | LOO (199–203) | OK + note | matches `_loo_shift_for_nodes`; "zero vector" means *training mean* after z-scoring; the viewpoint is excluded |
| 16 | Permutation Shapley (210–218) | Notation | X={x_j, v_j∈p} is missing "∣"; M/S should be M∖S; val(∅) is fine |
| 17 | Edge Shapley (220) | **Code mismatch** | edges are *removed*, not zeroed, and each is one of the two directions of an arc |
| 18 | ApproShapley (224–228) | Notation | φ̂ is missing its argument (v_j); the "R·\|M\| evaluations" count is correct |
| 19 | GNNExplainer (237–243) | **Code mismatch** | the MI objective is the classification form; PyG's regression mode minimises squared error plus mask penalties, and only feature masks are learned here |
| 20 | Feature attribution (255–262) | Notation | `NT=OT∪{ev}` lost its braces; v_i is always the viewpoint node |
| 21 | Gradient·Input (266–270) | OK + note | attributions are in z-units of the target, not hours |
| 22 | Integrated Gradients (274–280) | OK + note | the code uses a 50-step Riemann sum; the overline should cover only X_t, not "X_t[k,l]" |
| 23 | Dissimilarity D (290–297) | OK | matches `_graph_dissimilarity`; `{ev}` braces lost again |
| 24 | d_feat (303–313) | OK | matches the code exactly; one sum index is ambiguous (see below) |
| 25 | d_type (315–319) | OK | — |
| 26 | d_edge (323–327) | OK | counts include `rev_to` copies; the ratio is unaffected |
| 27 | d_struct (331–334) | OK | doubling cancels in the ratio |
| 28 | Bounds and asymmetry (336) | Notation | "D(p,p′)≠D(p′,p)" should read "not necessarily equal" |
| 29 | Fidelity and characterization (344–350) | **Code mismatch** | the code also removes or keeps *edges*; the viewpoint is always kept; m is the top-10 nodes plus the top-15 edges; values are in hours; characterization is this thesis's own ratio |
| 30 | Sparsity (354–361) | **Code mismatch** | \|A\| counts stored directed edges, twice the undirected arcs; m_N includes the viewpoint; `m_n` vs `m_N` typo |

Missing equations: M1–M8 at the end.

---

## 1–4. Case-centric event logs (l.12–49)

**1. Single-id event log (l.19). Verdict: Notation.**
- `Tr \subset E^*` should be `Tr \subseteq E^*`.
- Galanti et al. also require that each event belongs to exactly one trace. Without that, "single-id"
  means nothing.

Suggested replacement:
```latex
\item a set $Tr \subseteq E^*$ of traces, i.e. sequences of events, such that each event $e\in E$ belongs to exactly one trace,
```

**2. KPI function (l.30, l.32). Verdict: Notation.**
- l.30 has a stray full stop: `$L = (…)$. be`.
- l.32: the index should be bounded on both sides, `1 \le i \le |\tau|`.

**3. Remaining time (l.38). Verdict: Code mismatch. This is the most important item in the chapter.**
- The text defines remaining time up to "the final event in the process execution, e_n".
- The code does something different:
  - `train_test_builder.py:31–45` cuts each trace at the **last occurrence of the KPI event**
    (`kpi_event` in `files/config.yml`: PayOrder, LoadToVehicle, Depart, …) and deletes every later event.
  - `hetero_graphs.py:142–147` keeps only events with `timestamp < end_time`. The KPI event itself is
    therefore never inside a prefix.
  - `hetero_graphs.py:238` sets `y = max(0, end_ts − current_ts)`.
- So all five KPIs are "time until event type a\* occurs", not "time until completion". Chapter 4 and 5
  already name them that way ("Elapsed time from CustomerOrder to Depart"). The definition should match.

Suggested replacement:
```latex
\item[Remaining Time to an Activity] Given a target activity $a^\ast\in A$, let $e_n$ be the last event of $\tau$ with $\pi_{act}(e_n)=a^\ast$, so that $\tau$ is considered complete once $e_n$ occurs. The KPI measures the time left until $e_n$ after the $i$-th event, for $1\le i<n$:
$\mathcal{T}_{remaining}(\tau,i) = \max\bigl(0,\ \pi_{time}(e_n)-\pi_{time}(e_i)\bigr)$.
In this thesis $a^\ast$ is PayOrder, PackageDelivered, Depart, LoadToVehicle or EvaluateTruckExit, depending on the KPI.
```
The five activity names match the KPIs listed in models.tex:18 and the per-database `kpi_event` values in `files/config.yml`.

**4. Single-id prediction problem (l.47–48). Verdict: Notation.**
- The trace is ⟨e_1,…,e_k⟩ and the text asks to forecast 𝒯_L(τ_T, i) "for all k<i≤n". That is the KPI at
  every *future* position.
- For remaining time, and for every KPI in this thesis, the forecast quantity is 𝒯_L(τ_T, k): the value
  at the *current* position, which needs the unknown suffix to compute.
- Fix: "forecasting $\mathcal{T}_L(\tau_T,k)$, whose computation depends on the unknown suffix
  $\langle e_{k+1},\dots,e_n\rangle$". This also matches def. 12.
- Small fixes: `$\tau_T$` is followed by `\\` in the middle of a sentence, and the paragraph lead-in
  says "is." with nothing after it (l.41).

## 5–9. OCEL, graph, executions (l.95–141)

**5. OCEL (l.115–117). Verdict: Notation.**
- 𝒬 is defined three times (l.115, l.116, l.117). Define it once in the E2O item.
- In the π_trace item, `\forall_i \in` should read `\forall i \in`, and `\exists_s` should read
  `\exists s`.

**6. Event-object graph (l.125). Verdict: Notation.**
- `\{x,s,y\}` is a 3-element set, so it loses the distinction between endpoints and label.
- The chapter later writes `\{a,s,b\}` (l.137, l.294) and `(a,s,b)` (l.150) for the same edge.

Suggested replacement, used consistently from then on:
```latex
$I = \bigl\{ (\{x,y\}, s) \mid (x,s,y)\in E2O\cup O2O \bigr\}$, i.e.\ each edge is an unordered pair of nodes $\{x,y\}$ labelled with a qualifier $s$; for readability we write $\{x,s,y\}$ for $(\{x,y\},s)$.
```

**7. dist (l.129). Verdict: Wrong.**
- `O \cup E \times O \cup E` parses as O ∪ (E×O) ∪ E.
- dist can be ∞, so the codomain cannot be ℕ₀.

Suggested replacement:
```latex
The distance between two nodes is the function $dist:(O\cup E)\times(O\cup E)\to\mathbb{N}_0\cup\{\infty\}$ returning the length of the shortest path between $n_1$ and $n_2$ in $OG_L$, with $dist(n_1,n_2)=\infty$ if they are not connected.
```
The current text never says that dist is the shortest-path length, so the replacement adds that.

**8. Process execution (l.133–137). Verdict: Wrong, and Code mismatch.**

Problem (a), mathematical:
- O′ = {o″ ∣ type(o″)≠𝒱 ∧ ∀o′ (type(o′)=𝒱 ⇒ dist(o′,o″) > dist(o,o″))}.
- The ∀ ranges over o′ = o as well. That gives dist(o,o″) > dist(o,o″), which is false. **O′ = ∅**, and in
  the same way **E′ = ∅**.
- Adams et al. quantify over o′ ≠ o.
- Two smaller points:
  - an unconnected o″ (every distance ∞) gives ∞ > ∞, which is false. That is fine, but it should be
    stated;
  - O′ never includes the viewpoint object o itself, even though the rest of the thesis treats o as part
    of the execution.

Problem (b), the code builds executions differently (`process_generation.py:154–383`, `related_nodes`):
1. Start from the viewpoint object o. Add its direct O2O neighbours, then expand
   `added_depth` more O2O hops: 0 for Order Management, 2 for Logistics and CargoPickup.
   - Only object types listed in `unique_ids` are expanded.
   - Other viewpoint objects are never added (`process_generation.py:241–252`).
2. E′ is **every event linked through E2O to any of those objects** (l.256).
3. Objects of the remaining "shared" types (Customers, Products, Employees, …) that occur in those events
   are added as well (l.284–287).
4. For CargoPickup, Truck events are kept only inside the assignment window (`episode_scoped_ids`).

**Consequence:** an event or shared object can belong to several executions. Earlier check 1.4 showed
this: 88% of FailedDelivery events touch more than one order. The "closest viewpoint object" rule
does not describe the data the models were trained on.

**Recommendation:**
- Keep the Adams et al. definition and fix the quantifier.
- Then add a short definition of the variant actually used. Chapter 4 (models.tex:70) describes it in
  prose only.

Suggested replacement:
```latex
- $O'=\{o''\in O \mid \pi_{otype}(o'')\neq\mathcal{V} \land \forall o'\in O\setminus\{o\}:\ \pi_{otype}(o')=\mathcal{V} \implies dist(o',o'') > dist(o,o'')\}\cup\{o\}$
- $E'=\{e\in E \mid \forall o'\in O\setminus\{o\}:\ \pi_{otype}(o')=\mathcal{V} \implies dist(e,o') > dist(e,o)\}$
```
and, after the definition:
```latex
\begin{definition}[Process Execution by Bounded Object Traversal]
\label{def:proc_exec_impl}
Let $U\subseteq OT$ be the set of object types owned by a single execution and $d\in\mathbb{N}_0$ a traversal depth. For a viewpoint object $o$, let $O_0=\{o\}\cup\{o'' \mid (o,s,o'')\in O2O \lor (o'',s,o)\in O2O \land \pi_{otype}(o'')\in U\}$ and, for $j=1,\dots,d$,
$O_j = O_{j-1}\cup\{o'' \mid \pi_{otype}(o'')\in U\setminus\{\mathcal{V}\},\ \exists o'\in O_{j-1}: (o',s,o'')\in O2O \lor (o'',s,o')\in O2O\}$.
The execution's events are $E'=\{e\in E \mid \exists o'\in O_d, s: (e,s,o')\in E2O\}$, and its objects are $O' = O_d \cup \{o''\mid \pi_{otype}(o'')\notin U,\ \exists e\in E', s: (e,s,o'')\in E2O\}$. Arcs are defined as in Definition~\ref{def:proc_exec}.
\end{definition}
```
Two choices for you:
- whether the reverse-O2O step for `unique_ids` is worth formalising (`process_generation.py:206–220`);
- whether the CargoPickup time window is enough as a sentence (models.tex:61 already says it).

**8b. Arcs (l.137). Verdict: Notation, but correct against the code.**
- `⟨e,e′⟩ ⊆ π_trace(o*)` should mean "e′ directly follows e in π_trace(o\*)". That is what
  `ocel_generator.py:355–358` builds (consecutive pairs per object).
- The code takes those pairs over *all* objects of the execution, including the viewpoint object and
  shared objects. The text says o\* ∈ O′.

Suggested replacement:
```latex
$A=\{\{e,\top,e'\} \mid \exists o^*\in O',\, \exists i: \pi_{trace}(o^*)_i=e \land \pi_{trace}(o^*)_{i+1}=e'\}\cup\{\{a,s,b\}\in I \mid a\in N, b\in N\}$
```
Keep O′ including o, as in the fix above.

**9. "Each process execution … is a connected component of the full OCEL graph" (l.140). Verdict: Code mismatch.**
- An execution is connected, but it is a *subgraph* of OG_L, not a component of it. A component would be
  maximal, and executions overlap.
- Suggested wording: "Each process execution is a connected subgraph of $OG_L$; executions may share
  objects and events, and the dataset is a list of these subgraphs rather than a partition of one graph."

## 10–13. Prefix, KPI, prediction problem, training set (l.145–174)

**10. Prefix (l.147–151). Verdict: Notation, and Code mismatch.**
- A′ uses `(a,s,b)`; use the same form as A.
- The code differs in two ways (`hetero_graphs.py:142–147, 165–240`):
  1. Prefixes are built one event at a time, so t ranges over event timestamps. That is consistent.
  2. Events at or after the KPI event's timestamp are excluded (`timestamp < end_time`). The label
     therefore always refers to a prefix that does not yet contain its target.
- One sentence after the definition should say: "In this thesis $t$ ranges over $\pi_{time}(e)$ for the
  events $e$ of $p$ that strictly precede the target event, yielding one prefix per event."
- Small fix: "Each prefix $\overline{p}$" (l.153) should be p′, the symbol def. 12 uses.

**11. Object-centric KPI (l.157). Verdict: Notation.**
- 𝒲_ko is never defined.
- The KPI "returns a vector", but in the code each viewpoint node has a scalar target:
  - `hetero_graphs.py:274–301`: one y per viewpoint instance, with a mask for viewpoint nodes outside
    the tracked set;
  - `HGT.forward` returns one value per viewpoint node.

Suggested replacement:
```latex
An object-centric KPI is a function $K: P\times T \nrightarrow \mathcal{W}_{k}^{\,|O_{\mathcal{V}}|}$ that, given $p\in P$ and $t\in T$, returns one KPI value in $\mathcal{W}_k$ for each viewpoint object $o\in O_{\mathcal{V}}(p)$ of $p$; for the remaining-time KPIs of this thesis $\mathcal{W}_k=\mathbb{R}_{\ge 0}$ (seconds, reported in hours).
```

**13. Training set (l.169–174). Verdict: Notation.**
- l.169 calls the training set a "multiset", and l.174 calls it "distinct pairs". Keep "multiset": two
  prefixes can encode identically.
- `y=K(p',t)` is the KPI of the *complete* execution p evaluated at t. Def. 12 says this too, so l.174
  should be `y = K(p,t)` with `p'=Prefix(p,t)`. Otherwise the label would not depend on the future.
- The citation at the end of l.174 is missing its full stop.

## 14. Message passing (l.182–187). Verdict: Notation.
- The definition uses n as the iteration index, and the prose at l.179 uses k for the same thing.
  "n" is also the number of events elsewhere in the chapter.
- `\newline` inside inline math produces a broken line.
- Display the formula in an `align*` environment:
```latex
\begin{align*}
g_u^{(k+1)} &= \mathrm{UPDATE}^{(k)}\Bigl(g_u^{(k)},\ \mathrm{AGGREGATE}^{(k)}\bigl(\{g_v^{(k)} : v\in\mathcal{N}(u)\}\bigr)\Bigr)\\
            &= \mathrm{UPDATE}^{(k)}\bigl(g_u^{(k)},\ m_{\mathcal{N}(u)}^{(k)}\bigr)
\end{align*}
```
- AGGREGATE acts on a *multiset* of neighbour messages, not on "∀v". Writing the multiset makes the
  permutation invariance explicit.
- The model is HGT, which this definition does not describe. See M2.

## 15–19. Perturbation methods (l.199–249)

**15. LOO (l.199–203). Verdict: OK, with three additions.**
- Matches `explainer.py:339` exactly: `signed_shift = baseline − pred`, one node's whole feature row set
  to 0, edges kept. Three additions:
- **Zero is the training mean.** Features are z-scored with training statistics (models.tex:76), so
  replacing x_j with **0** sets every feature of v_j to its training mean. The node stays connected and
  keeps its type. l.205 explains why the node is not removed; one clause would make the meaning of 0
  explicit: "…replacing $x_j$ with $\mathbf{0}$, which, since features are z-normalized with
  training-set statistics, corresponds to imputing the training mean of every feature of $v_j$."
- **The viewpoint is excluded.** `reg_explanation` (explainer.py:360–365) never perturbs the viewpoint
  node. Add "$v_j\neq v$".
- **The prediction is de-normalised.** Φ here means the de-normalised prediction,
  ŷ = Φ_z·σ_y + μ_y (explainer.py:46), so δ is in seconds and is reported in hours. See M1.

**16. Permutation Shapley (l.212–217). Verdict: Notation.**
- `X=\{x_j,v_j \in p\}` should be `X=\{x_j \mid v_j\in p\}`, as in def. 15.
- `M/S` should be `M\setminus S`.
- `0` should be `\mathbf{0}`.
- val(S) = Φ(p, X^S) is the raw prediction, and the marginal is val(S∪{v_j}) − val(S). This matches
  `shapley_node_importance` (explainer.py:484–505), whose sign convention agrees with LOO.
- Worth adding one sentence (see M7): LOO is the single marginal term with S = M∖{v_j}, and the values
  satisfy Σφ = val(M) − val(∅). Both were checked numerically.

**17. Edge Shapley (l.220). Verdict: Code mismatch.**
- "The same overall definition can be applied" hides a different value function. For edges, the code
  **deletes** the edge from `edge_index` (explainer.py:547–571; LOO at 368–381). There is no edge
  feature to set to zero.
- Each candidate is one *directed* stored edge. Every arc is stored twice (`to` and `rev_to`, or both
  directions of `Events→Events`), so removing a candidate cuts the messages in one direction only.
  Its reverse copy is a separate candidate.

Suggested sentence:
```latex
When $M\subseteq A$ is a candidate set of arcs, $val(S)=\Phi\bigl((N, A\setminus(M\setminus S)), X\bigr)$, i.e.\ arcs outside the coalition are deleted rather than zeroed. Because the message-passing implementation stores every undirected arc as two directed edges, one per message direction, each direction is treated as a separate element of $M$.
```

**18. ApproShapley (l.226–227). Verdict: Notation.**
- `\hat{\phi}` should be `\hat{\phi}(v_j)`.
- The evaluation count R·|M| is correct: `_permutation_shapley` evaluates val once per permutation step
  and caches val(∅).
- Optionally state which R each experiment uses. It is n_samples in the code, and results.tex gives
  the values.

**19. GNNExplainer (l.237–243). Verdict: Code mismatch.**
- The MI form is from Ying et al. and assumes a *classification* distribution P_Φ(Y∣·).
- The code uses PyG GNNExplainer with `mode='regression'`, `node_mask_type='attributes'` and
  `edge_mask_type=None` (explainer.py:4038–4045). PyG then minimises the squared error between the
  masked and unmasked prediction, plus size and entropy penalties on the mask.
- Masks are learned over **node features only**. l.245 already says this in prose.
- GNNExplainer is only a comparison point, so a short remark is enough:
```latex
For regression, the mutual-information objective is replaced, as in the PyTorch Geometric implementation used here, by minimizing $\bigl(\Phi(p,X\odot\sigma(F))[v]-\hat y\bigr)^2 + \lambda_1\lVert\sigma(F)\rVert_1 + \lambda_2 H(\sigma(F))$ over a feature mask $F$, where $H$ is the element-wise entropy of the mask.
```
Before citing exact λ values, check them against the installed PyG version's `GNNExplainer.coeffs`.

## 20–22. Gradient methods (l.255–280)

**20. Setup and attribution scores (l.255–261). Verdict: Notation.**
- `NT=OT\cup{ev}`: the braces vanish when compiled. Write `NT=OT\cup\{ev\}`. The same problem appears
  at l.292.
- N_t = E′ for t = ev is right, but the type of the viewpoint node is never given. The viewpoint lives in
  O′, which only holds after the fix to def. 8.
- The "target node v_i" is always the viewpoint node: `index=0` in explainer.py:3484. The model returns
  only viewpoint outputs (`HGT.forward` ends with `self.lin(x_dict[self.viewpoint])`). Say
  "$v_i=v$, the viewpoint node".
- In `l-th`, the "-th" is set in math mode. Write `$l$-th`.

**21. Gradient·Input (l.269). Verdict: OK.**
- This is what Captum `InputXGradient` computes.
- **Units:** the attributions are taken on the model's raw, z-normalised output (`return_type='raw'`).
  So S_t is in standard deviations of the target, not hours. Either say so, or note that multiplying
  by σ_y (220 h for Order Management PayOrder) converts it. The ranking is unaffected.

**22. Integrated Gradients (l.277). Verdict: OK, with notes.**
- `\overline{X_t[k,l]}` should be `\overline{X}_t[k,l]`.
- The baseline is Captum's default, which is all zeros. That matches l.280, and with z-scored inputs it
  equals the training mean. Say so, as in item 15.
- The integral is computed as a 50-step Riemann approximation (`n_steps=50`, explainer.py:3465). Add:
  "approximated with $m=50$ steps, $S^{IG}_t[k,l]\approx (X_t[k,l]-\overline{X}_t[k,l])\cdot\frac1m\sum_{r=1}^{m}\partial_{X_t[k,l]}\Phi(p,\overline X+\tfrac rm(X-\overline X))[v]$."
- **Completeness:** Σ S^IG = Φ(X) − Φ(X̄). This is the property l.280 alludes to; stating it would
  support the claim.

## 23–28. Dissimilarity (l.290–336)

**23–27.** All of these match `explainer.py:2055–2112` term by term:
- l.292: write `\{ev\}`;
- the per-seed L2 term is normalised by mean‖X′_t‖ + ‖X_t[k,:]‖ + ε;
- the cosine term is averaged over j and mapped to [0,1];
- d_feat averages over the shared types;
- d_type, d_edge and d_struct use multiset Jaccard over counts and an edge count normalised by the larger
  graph.

**Bounds, confirmed analytically and numerically:**
- ℓ_t(k) ≤ 1 by the triangle inequality: mean_j‖a − b_j‖ ≤ ‖a‖ + mean_j‖b_j‖.
- c_t ∈ [0,1].
- Edge counts include the `rev_to` copies, but the counts double uniformly, so d_edge and d_struct are
  unchanged.

Notation fixes:
- l.307: write `\overline{\lVert X'_t\rVert}` and define it before its first use, not in the next item.
- l.310: `\frac{1}{|N_t|}\sum_{k\in N_t}` is fine, but say that the sum runs over **all shared types,
  including the viewpoint type**.
- def. 23: the reference "Definition \ref{def:dissim}" (l.299) is fine. The four components are defined
  after D. Either add "defined in Definitions \ref{def:feat_dissim}–\ref{def:struct_dissim}" or move D
  after the components.

**28. Asymmetry (l.336). Verdict: Notation.**
- As written, "$D(p,p')\neq D(p',p)$" claims the two values always differ. In the scratch check the
  largest difference was 0.031, and many pairs are symmetric.
- Replacement: "…it is not symmetric in general: $D(p,p')$ and $D(p',p)$ may differ, because…".
- "Not a true distance metric" is right. D can also be 0 for distinct graphs with identical features
  and counts.

## 29–30. Explanation-quality metrics (l.342–361)

**29. Fidelity and characterization (l.346–349). Verdict: Code mismatch.**

`evaluate_explanation_quality` (explainer.py:245–323) does the following:
- **The explanation is a node set and an edge set:** m_N is the top-10 nodes plus the viewpoint, and m_A
  is the top-15 edges, in the ranking passed in.
- **p^{−m}:** zero the m_N features *and delete the m_A edges*.
- **p^{m}:** zero every node feature outside m_N and **delete every edge outside m_A**. The viewpoint
  node always keeps its features.
- **Units:** the values are absolute shifts in hours.
- **Characterization:** Fid⁺/(Fid⁺ + Fid⁻), set to 0 when the denominator is 0.

Points to fix in the text:
- **Edges.** The definition says "features zeroed out", but the computation also removes edges.
- **The "accuracy" wording at l.342.** In this regression setting Fid⁺ is not a drop in accuracy; it is a
  change in the prediction.
- **Citation.** The characterization in the GraphFramEx line of work cited by Nandan et al. is a
  weighted harmonic mean of Fid⁺ and 1 − Fid⁻, both bounded in [0,1] for classifiers. The ratio used
  here is a different quantity that suits unbounded regression shifts. Cited as it is, it reads as the
  survey's metric. Call it "adapted" and give the reason.

Suggested replacement:
```latex
Let $m=(m_N,m_A)$ be an explanation, with $m_N\subseteq N$ the explanation nodes (always including the viewpoint node $v$) and $m_A\subseteq A$ the explanation arcs. Let $(p^{-m},X^{-m})$ be $p$ with the features of $m_N\setminus\{v\}$ set to $\mathbf{0}$ and the arcs $m_A$ deleted, and $(p^{m},X^{m})$ be $p$ with the features of $N\setminus m_N$ set to $\mathbf{0}$ and the arcs $A\setminus m_A$ deleted. With $\hat y=\Phi(p,X)[v]$, in hours,
\[
Fid^{+}(m)=\bigl|\hat y-\Phi(p^{-m},X^{-m})[v]\bigr|,\qquad
Fid^{-}(m)=\bigl|\hat y-\Phi(p^{m},X^{m})[v]\bigr|,
\]
\[
Char(m)=\begin{cases}\dfrac{Fid^{+}(m)}{Fid^{+}(m)+Fid^{-}(m)} & Fid^{+}(m)+Fid^{-}(m)>0\\[4pt] 0 & \text{otherwise.}\end{cases}
\]
Unlike the harmonic-mean characterization used for classifiers, which requires both fidelities to lie in $[0,1]$, this ratio is scale-free and therefore applicable to unbounded regression shifts.
```
In this thesis the explanation is the top 10 nodes and top 15 arcs; that should be stated where the
experiments are described.

**30. Sparsity (l.356–360). Verdict: Code mismatch.**
- `m_n` (l.356) should be `m_N`.
- In the code:
  - |N| counts every node of every type, including the viewpoint;
  - |m_N| includes the viewpoint (explainer.py:258, 300–302);
  - |A| is the number of **stored directed edges**, twice the number of undirected arcs (explainer.py:304).
- So the 97.6% edge sparsity reported at results.tex:290 is 1 − 15/|A_stored|. Counted on undirected
  arcs it would be lower, because a top-15 list can contain both directions of an arc.
- Two ways to fix it:
  - define A as the directed message edges (cleanest, and consistent with item 17);
  - or keep A undirected and change the code. Not recommended now: it would change reported numbers.

Suggested sentence:
```latex
Here $|A|$ counts directed message edges, i.e.\ each undirected arc of Definition~\ref{def:proc_exec} contributes two, one per message direction.
```

---

## Missing equations

Each item was checked against models.tex and results.tex before being listed, so none of them is already
defined elsewhere.

**M1. Standardisation and de-normalisation.** Needed by every explanation in hours. Suggested place: the
start of §3.4, or models.tex:76, which currently has only prose.
```latex
\tilde x_{t,l} = \frac{x_{t,l}-\mu_{t,l}}{\sigma_{t,l}},\qquad \tilde y=\frac{y-\mu_y}{\sigma_y},\qquad \Phi(p,X) = \sigma_y\,\Phi_z(p,\tilde X)+\mu_y,
```
where μ and σ are training-set statistics. This is also what makes **0** mean "training mean" in
defs. 15–17 and 22.

**M2. The HGT layer.** The chapter defines only generic message passing, but every result uses HGT
(`model_classes/HGT.py`: type-specific input projection with PReLU, L HGTConv layers with PReLU, then a
linear head on the viewpoint). Suggested place: right after def. 14, citing hu2020, which is already in
the bib. Draft, following Hu et al. (2020):
```latex
\begin{definition}[Heterogeneous Graph Transformer Layer \cite{hu2020}]
\label{def:hgt}
For a target node $u$ with type $\tau(u)$, a source node $v\in\mathcal{N}(u)$ connected by an edge of type $\phi(e)$, and head $i\in\{1,\dots,h\}$:
\begin{align*}
\alpha^i(v,e,u) &= \operatorname{softmax}_{v\in\mathcal{N}(u)}\Bigl(\bigl(K^i_{\tau(v)}(g_v)\,W^{ATT}_{\phi(e)}\,Q^i_{\tau(u)}(g_u)^{\top}\bigr)\,\frac{\mu_{\langle\tau(v),\phi(e),\tau(u)\rangle}}{\sqrt{d/h}}\Bigr),\\
\mathrm{Msg}^i(v,e,u) &= M^i_{\tau(v)}(g_v)\,W^{MSG}_{\phi(e)},\\
\tilde g_u &= \big\Vert_{i=1}^{h}\ \textstyle\sum_{v\in\mathcal{N}(u)} \alpha^i(v,e,u)\,\mathrm{Msg}^i(v,e,u),\\
g_u^{(k+1)} &= \beta_{\tau(u)}\,A_{\tau(u)}\bigl(\sigma(\tilde g_u)\bigr) + (1-\beta_{\tau(u)})\,g_u^{(k)},
\end{align*}
where $K,Q,M,A$ are node-type-specific linear maps, $W^{ATT},W^{MSG}$ edge-type-specific matrices, $\mu$ a learnable prior per relation triple, $\beta_{\tau}$ a learnable skip weight and $\Vert$ concatenation. The prediction for the viewpoint node is $\Phi_z(p,X)[v]=w^\top g_v^{(L)}+b$.
\end{definition}
```
Checked against the installed PyG 2.8.0 `HGTConv`:
- σ is GELU;
- β_τ = sigmoid(s_τ), with one learnable s_τ per node type;
- μ is the per-relation prior `p_rel` (one value per head);
- the score is divided by √(d/h).

In that version the relation-specific matrices act on the key and the value (`k_rel`, `v_rel`) rather
than as a separate W^ATT between K and Q. The two forms are equivalent up to a reparametrisation; say
so, or write K^i W^K_φ and M^i W^V_φ.

**M3. The training objective.** models.tex:143 says "L1Loss" in prose. One displayed equation would
show the viewpoint mask (`training.py:372`, `hetero_graphs.py:274–290`):
```latex
\mathcal{L}=\frac{1}{\sum_{(x,y)\in\mathcal{B}}|\mathcal{M}_x|}\sum_{(x,y)\in\mathcal{B}}\ \sum_{o\in\mathcal{M}_x}\bigl|\Phi_z(x)[o]-\tilde y_o\bigr|,
```
where 𝓜ₓ is the set of tracked viewpoint nodes of prefix x. Suggested place: models.tex:143.

**M4. Global (aggregate) Shapley pooling.** The new global-Shapley results draft
(`global_shapley_results_draft.tex`) relies on this, and it is defined nowhere. Suggested place: after
def. 18, or as a definition at the start of the draft's subsection. Code:
`explainer.py:1530–1960` (`explain_aggregate_shapley`, `pooling='flat'`, `normalize=None|'total_duration'`).
```latex
\begin{definition}[Global Pooled Importance]
\label{def:global_pool}
Let $\mathcal{P}$ be the prefixes of a sample of test executions and, for an element label $\ell$ (an event type, an object identifier, or a node-type/feature pair), let $\mathrm{Occ}(\ell)=\{(p',v_j) \mid p'\in\mathcal{P},\ v_j\in p' \text{ has label } \ell\}$. With a per-prefix weight $w(p')$, the pooled LOO score is
\begin{gather*}
\bar\delta(\ell)=\frac{1}{|\mathrm{Occ}(\ell)|}\sum_{(p',v_j)\in\mathrm{Occ}(\ell)} \frac{\delta_{p'}(v_j)}{w(p')},\\
w(p') = \begin{cases} 1 & \text{flat (hours)}\\ t_{\mathrm{elapsed}}(p') + y(p') & \text{normalized by total duration (unitless)}\end{cases}
\end{gather*}
where $t_{\mathrm{elapsed}}(p')$ is the time since the execution started and $y(p')$ the true remaining time, so $w$ is the execution's total duration (available offline only). The $k$ labels with the largest $|\bar\delta|$ are re-quantified by averaging $\hat\phi(v_j)/w(p')$ (Definition~\ref{def:Shapley_approx}) over $r$ sampled occurrences of each.
\end{definition}
```
Before pasting, confirm k = 20 and the revisit sampling (r = 8) against the global draft's method
paragraph.

**M5. Event-node feature encoding.** Elapsed time, waiting time, sin/cos of hour and weekday, running
activity counts (c3) and object counts (o1) appear in the global feature figures, but they are never
defined (`hetero_graphs.py:170–232`, names in `training.py:194–220`). They belong in models.tex near
l.76 rather than here:
```latex
x_{e_i} = \bigl[\ \mathrm{onehot}(\pi_{act}(e_i))\ \Vert\ t_i-t_1\ \Vert\ t_i-t_{i-1}\ \Vert\ \sin\tfrac{2\pi h_i}{24},\cos\tfrac{2\pi h_i}{24},\sin\tfrac{2\pi d_i}{7},\cos\tfrac{2\pi d_i}{7}\ \Vert\ (c_a(i))_{a\in A}\ \Vert\ (|O'_{ot}(i)|)_{ot\in OT}\ \bigr],
```
- c_a(i) = |{j ≤ i ∣ π_act(e_j) = a}|.
- O′_ot(i) are the objects of type ot in the prefix.
- hᵢ and dᵢ are the hour and weekday of tᵢ.

The activity counts include eᵢ itself (`hetero_graphs.py:187`, "inclusive count for this event"), so the formula is right.

**M6. Counterfactual selection.** Only D is defined. How a counterfactual is chosen is described in prose
only (models.tex:177). Suggested place: after item 28 in this chapter, or as a definition in
models.tex §4.x. Code: `find_counterfactuals`, explainer.py:2147–2297.
```latex
\mathrm{CF}(p') = \operatorname*{arg\,min}_{q'\in\mathcal{C}(p')} D(p',q'),\qquad
\mathcal{C}(p')=\bigl\{q'\in\mathcal{P}_{test}\setminus\{p'\} \mid \sigma\,(\Phi(q')-\Phi(p'))\ge\Delta_{\min},\ \bigl||q'|_E-|p'|_E\bigr|\le\kappa\bigr\},
```
- σ ∈ {−1, +1} picks lower or higher target values.
- Δ_min is the minimum meaningful difference.
- κ is the prefix-depth tolerance.

In the code (explainer.py:2201–2231):
- candidates are filtered on **predicted** values, with Φ(q′) on the requested side of Φ(p′);
- in the default `target_band='opposite'`, they must also lie beyond the pool's first or third quartile
  (Q1 or Q3);
- |Φ(p′) − Φ(q′)| ≥ Δ_min (`min_gap_hours`);
- the depth window κ widens step by step until enough candidates exist.

The n results with the smallest D are returned, not only the argmin. Add the quartile condition to 𝒞.

**M7. Shapley efficiency and the link to LOO.** Suggested place: right after def. 16. This supports the
argument at l.248 that LOO under-estimates redundant elements:
```latex
\sum_{v_j\in M}\phi(v_j)=val(M)-val(\emptyset),\qquad \delta(v_j)=val(M)-val(M\setminus\{v_j\}).
```
- δ(v_j) is the marginal of v_j for the single coalition S = M∖{v_j}.
- ApproShapley keeps efficiency exactly, because each sampled permutation telescopes.
- The scratch check reproduced this exactly (27.30 h = 27.30 h).

**M8. Stability metrics.** These are used by the global draft (`tab:global_stability`) and by
results.tex:120 (Spearman ρ). Put them in Results, next to the table, not in this chapter:
```latex
J_k(R_1,R_2)=\frac{|\mathrm{top}_k(R_1)\cap\mathrm{top}_k(R_2)|}{|\mathrm{top}_k(R_1)\cup\mathrm{top}_k(R_2)|},\qquad
\rho = 1-\frac{6\sum_i d_i^2}{n(n^2-1)}.
```
The ρ formula holds when there are no ties; with ties, ρ is the Pearson correlation of the ranks.

**Already defined, so not flagged:** MAE, RMSE and R² (models.tex:92–107).

---

## Priority for revision

1. **Must fix: incorrect as written.**
   - Item 8: O′ and E′ are empty.
   - Item 7: the dist signature.
   - Item 3: the remaining-time target.
2. **Should fix: the text disagrees with the reported numbers.**
   - Items 8 and 9: execution extraction.
   - Item 29: fidelity with edges and the characterization citation.
   - Item 30: sparsity on directed edges.
   - Item 17: the edge value function.
   - Item 21: units of the gradient attributions.
3. **Missing material the results depend on.**
   - M2: HGT.
   - M4: global pooling (needed if the global draft is accepted).
   - M1: de-normalisation.
   - M7: efficiency.
4. **The remaining notation fixes.**
