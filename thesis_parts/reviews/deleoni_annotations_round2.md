# de Leoni's second-round annotations: list and proposals

**Sources.**
- `files/annotated_thesis_2.pdf`: the 2026-11-16 build (121 pp), annotated in PDF Annotator and
  modified on 2026-11-27.
- `files/de_leoni_comment.txt`: a structural comment, transcribed verbatim in section S.

**Compiled:** 2026-11-27. No `.tex` file has been changed. This file holds proposals only.

**Extraction method.**
- As in round 1, the annotations are flattened ink and highlight images. I found the pages carrying
  them via their extra image streams (PyMuPDF), then rendered and transcribed them by eye.
- **Pages already annotated in round 1** (thesis pp. 1, 2, 7, 8, 10, 15) are carried over unchanged,
  except for one addition on p.15 (R1). All round-1 items are already applied; see
  `deleoni_annotations_ch1_2.md`.
- **New pages** (20): thesis pp. 22–25, 29–31, 33, 42, 43, 45, 54, 55, 57, 58, 60, 61, 67, 69, 70, 72.
- **Renders:** in `deleoni_annotations_round2/thesis_pNN.png`.

**Line numbers.**
- Line numbers refer to the current working tree (`thesis_parts/latex_template/chapters/`).
- Chapter, section and figure numbers are those of the annotated build: Ch. 3 Preliminaries, Ch. 4
  Models, Ch. 5 Results.
- The source has changed since the 11-16 build, mainly through the round-1 fixes, so some sentences
  differ slightly.

**Markers:** ✗ open, ✅ applied, — no action. Uncertain readings are marked *[?]*.

## Summary

| ID | Thesis p. | Where (current source) | Comment (short) | Kind | Status |
|---|---|---|---|---|---|
| S | 30, 33, 43, 45 + txt | Ch. 3 §3.4, Ch. 4, Ch. 5 | Separate existing material from own contribution: new Ch. 4 "framework", Ch. 5 "Experimental Setup", Ch. 6 "Experimental Results" | Restructure | ✅ |
| R1 | 15 | `related_works.tex` Choice of methods | "Zhai et al. refers to counterfactuals, right?" | Clarify | ✅ |
| R2 | 22 | `preliminaries.tex:191` | 𝒳: "This is a set of graphs?" | Clarify | ✅ |
| R3 | 22 | `preliminaries.tex:193` | Strike "trace (or …)" | Wording | ✅ |
| R4 | 22–23 | `preliminaries.tex:196–197` | Replace the training-set definition with his formula | Formalism | ✅ |
| R5 | 25 | `preliminaries.tex:258` | "What if features are categorical?" | Clarify | ✅ |
| R6 | 29 | `preliminaries.tex:369` | "What do you mean with the dataset?" | Wording | ✅ |
| R7 | 30 | `preliminaries.tex:381–416` | Zhai adaptations are contribution, not preliminaries | → S | ✅ (via S) |
| R8 | 31 | `preliminaries.tex:417` | Asymmetry of D: "is that a problem or not?" | Clarify | ✅ |
| R9 | 33 | `models.tex:3` | "Models" → "Experimental Setup"; §4.3 becomes its own chapter | → S | ✅ (via S) |
| R10 | 42 | `models.tex:190` | Aggregate pooling: "an example would help" | Addition | ✅ |
| R11 | 43 | `models.tex:211` | §4.3.4 Fidelity metrics stays in this chapter | → S | ✅ (via S) |
| R12 | 45 | `results.tex:3` | "Results" → "Evaluation" | → S | ✅ (via S) |
| R13 | 54 | `results.tex:101` | Insert "After" | Wording | ✅ |
| R14 | 54 | `results.tex:101` + 6 places | "Why four? … 3 components + 1 evaluation" | Reframe (thesis-wide) | ✅ |
| R15 | 55 | `results.tex:111` | "by construction": why? | Clarify | ✅ |
| R16 | 55 | `results.tex:111` | Validation paragraph "not well explained" | Rewrite | ✅ |
| R17 | 55 | `results.tex:120` + Fig 5.9 caption | "What do I see in the figure? What are the axes?" | Rewrite | ✅ |
| R18 | 55 | `results.tex:136` + thesis-wide | "trace" → "process execution" | Terminology sweep | ✅ (text) |
| R19 | 57 | `results.tex:139` | Broken "Section ??" | Already fixed | — |
| R20 | 58 | `results.tex:198` | "elsewhere in this section" → "in the experiments" | Wording | ✅ |
| R21 | 60 | (removed sentence) | Stroke through the "o" of "holistic" | Moot | — |
| R22 | 61 | `results.tex:204` | Parentheses around "and therefore their shifts" | Punctuation | ✅ |
| R23 | 61 | `results.tex:204` | "What's a flat view? … better to explain!" | Clarify | ✅ |
| R24 | 67 | `results.tex:311` | Missing comma | Punctuation | ✅ |
| R25 | 69 | `results.tex:344–346` | Graphs 1/2; two-step rewrite; "condition"; "depth"; "query" | Rewrite + sweeps | ✅ (text) |
| R26 | 70 | Fig 5.25 legend | "query" is an unknown term | Figures | ✅ |
| R27 | 72 | `results.tex:379` | Metrics compared against the wrong average? | Clarify | ✅ |

Marks needing no action:
- stray dots on pp. 23, 24 and 58;
- a short dash near the §3.4 heading on p.24;
- the colon after "Holistic aggregate view" on p.58.

---

## S. Restructure: separate existing material from the contribution ✅ applied 2026-11-27

**The comment (`files/de_leoni_comment.txt`, verbatim):**
> The main issue is structure: the thesis needs to separate what already exists from what you
> contribute. Section 3.4 is meant to be preliminaries, but much of it, such as the per-type seeds and
> the redefined dissimilarity components, is your adaptation of Zhai et al. That is your contribution,
> so it should be in its own chapter, as new Chapter 4. The current Section 4.3 should contribute to
> this new chapter
> The current Chapter 4 should be renamed as something like "Experimental Setup", which would become
> Chapter 5. Current Chapter 5 would become some Chapter 6 named "Experimental Results", and should
> focus on that, only.

**Handwritten notes saying the same thing:**
- **p.30, under the blue-highlighted "difference from Zhai" paragraphs (R7):**
  > "This section is about preliminaries, which is not part of your contribution. But many parts are
  > in fact adaptations of Zhai et al.'s, which is your contribution. You need to make the effort to
  > split existing (here) and novel aspects (next chapter)."
- **p.33, chapter opening (R9).** The title "Models" is struck and replaced by *"Experimental Setup"*,
  with a header note:
  > "*[For]* 4.3 should become a different chapter before this. You should have a clear separation
  > between your adaptation of the framework and the experimental experience."
- **p.43, bracket on §4.3.4 Fidelity metrics (R11):**
  > "This remains in this chapter, as it's not really your contribution."
- **p.45, Ch. 5 title (R12):** *"Evaluation"* is written before "Results".

### Proposed chapter structure

| New chapter | Title | Content |
|---|---|---|
| 1–2 | Introduction, Related Works | unchanged; update the chapter outline (`introduction.tex:27`) |
| 3 | Preliminaries | **existing material only** (see the move table) |
| **4 (new)** | **Explainability Framework** (new file `chapters/framework.tex`) | the thesis's own adaptations, from §3.4, plus current §4.3.1–4.3.3 |
| 5 | **Experimental Setup** (was Ch. 4 "Models") | use cases, log processing, split, architecture, sweep, training, baselines, plus §4.3.4 (how the fidelity metrics are used, per his p.43 note) |
| 6 | **Experimental Results** or **Evaluation** (was Ch. 5) | results only |
| 7 | Conclusion | unchanged; update chapter cross-references |

### Move table: Preliminaries §3.4 (`preliminaries.tex:233–455`)

| Lines | Block | Existing or own? | Destination |
|---|---|---|---|
| 233–237 | §3.4 intro: the four methods and why they were chosen | mixed | Keep a one-paragraph intro listing the *standard* methods in Ch. 3. The "chosen because…" sentence moves to Ch. 4. |
| 239–245 | standardized-input convention ($\tilde X$, $\Phi=\sigma_y\Phi_z+\mu_y$, "0 = training mean") | own design choice | Ch. 4, opening section "Conventions" |
| 247–256 | Def. 13 Leave-One-Out perturbation | existing (LOO), in own notation | stays in Ch. 3 |
| 258–261 | masking by zeroing vs node removal; arcs deleted | own design choice | Ch. 4 (perturbation component) |
| 263–288 | Defs 14–15 Shapley value and ApproShapley, efficiency/LOO relation | existing (Castro) | stays in Ch. 3 |
| 290 | LOO identifies, Shapley quantifies, explanation subgraph | **own** | Ch. 4 |
| 292–304 | Def. 16 Global Pooled Importance, flat/normalized, feature labels | **own** | Ch. 4 (global view) |
| 306–321 | Def. 17 GNNExplainer and its PyG regression objective | existing | stays in Ch. 3 |
| 323–327 | GNNExplainer's limitations; evolution from GNNExplainer+LOO to LOO+Shapley; redundancy example | own reasoning | Ch. 4 (motivation of the perturbation component) |
| 329–361 | Defs 18–20 feature attribution, Gradient·Input, IG; IG baseline choice | existing (Zhai, Sundararajan) | stays in Ch. 3. The baseline choice $\overline X=0$ ("In the experiments…") moves to Ch. 5. |
| 363–365 | factual vs counterfactual explanations | existing | stays in Ch. 3 |
| 367–369 | Zhai's 1-hop subgraph vs this thesis's prefixes; retrieval instead of generation | **own** | Ch. 4 (counterfactual component) |
| 371–379 | Def. 21 subgraph dissimilarity $D=d_{feat}+d_{type}+d_{edge}+d_{struct}$ | existing (Zhai) | stays in Ch. 3, stated **as Zhai define it** (single node type, station-type one-hot) |
| 381–416 | per-type seeds; Defs 22–25 redefined (feature over shared types, multiset-Jaccard node and edge types, structure over edge count) | **own** (his blue highlights) | Ch. 4, as "Adapted dissimilarity", each definition prefaced by what differs from Zhai |
| 417 | asymmetry of $D$ (see R8) | own | Ch. 4 |
| 418–425 | candidate set $\mathcal C(p')$, band $B(p')$, $\Delta_{\min}$, κ, top-n | **own** | Ch. 4 |
| 426–455 | Defs 26–27 Fidelity and sparsity | existing (Nandan, Stevens) | stays in Ch. 3. The adaptation to regression ("expressed in hours") is one sentence and can stay. |

### Move table: Models §4.3 (`models.tex:182–212`)

| Lines | Block | Destination |
|---|---|---|
| 182–183 | §4.3 intro ("four distinct components") | Ch. 4 intro, reworded per R14 |
| 185–192 | §4.3.1 Perturbation: top-K, bar graphs, subgraph, aggregate pooling, zero-vector validation | Ch. 4 (perturbation component). The GNNExplainer comparison *protocol* sentence (l.188) goes to Ch. 5. |
| 194–198 | §4.3.2 Gradient: trace-level bars, Shapley quantification of features, aggregate | Ch. 4 (gradient component) |
| 201–209 | §4.3.3 Counterfactual: retrieval, LORELEY adaptation, ranking, what the stakeholder sees | Ch. 4 (counterfactual component), merged with Prelim l.367–425 |
| 211–212 | §4.3.4 Fidelity metrics | **stays in Ch. 5 Experimental Setup** (his p.43 note) |

### Results (`results.tex`): keep results only
- **Move framework description to Ch. 4, or cut it to a back-reference:**
  - "The stakeholder is then shown / provided with…" passages around l.139;
  - the counterfactual procedure at l.344 ("relies on selecting…"; see R25);
  - the metrics procedure at l.379 ("An explanation is generated for the full graph…").
- **Move the experimental protocols to Ch. 5:**
  - the LOO-vs-GNNExplainer comparison setup at l.111 (sample size, equal size, exclusions);
  - the LOO-vs-Shapley sample at l.120.

  Results then keeps only the numbers and their reading. This is a decision for the user; see below.

### Applied 2026-11-27
**User decisions:**
- Ch. 6 is titled **"Experimental Results"**;
- the experiment protocols **move to Experimental Setup**;
- Ch. 4 is titled **"Explainability Framework"**.

**New chapter order:** 1 Introduction · 2 Related Works · 3 Preliminaries · **4 Explainability
Framework** · **5 Experimental Setup** · **6 Experimental Results** · 7 Conclusion.

**`chapters/framework.tex` (new, label `chp:framework`).** The moved text is kept verbatim, apart from
the join sentences.
- **Intro:** the old §3.4 intro (l.235), merged with the old §4.3 intro.
- **§4.1 Conventions** (`sec:fw_conventions`): standardized inputs.
- **§4.2 Perturbation-based explanation** (`sec:fw_perturb`):
  - the framework sentences of the old l.249;
  - masking vs node removal;
  - LOO identifies, Shapley quantifies;
  - the stakeholder presentation (old §4.3.1);
  - GNNExplainer as a comparison point only;
  - subsections "From GNNExplainer to LOO and Shapley Values" (old l.325–327), "Global view"
    (`sec:fw_global`: old §4.3.1 aggregate paragraph, Def. *Global Pooled Importance*, feature-label
    rules) and "Validation of the masking choice".
- **§4.3 Gradient/feature-based explanation** (`sec:fw_gradient`): the old §4.3.2, plus the IG
  reference-set choice moved from Preliminaries.
- **§4.4 Counterfactual explanation** (`sec:model_counterfactual`, label kept):
  - the old §4.3.3 intro;
  - Zhai's 1-hop shape vs prefixes;
  - retrieval instead of generation;
  - subsection "Adapted dissimilarity" (`sec:fw_dissim`): per-type seeds, Defs feat/node/edge/struct
    with their difference-from-Zhai paragraphs, and the asymmetry note;
  - subsection "Candidate selection" (`sec:fw_cf_selection`): CF/$\mathcal C(p')$ plus the LORELEY
    adaptation, ranking and presentation.

**Preliminaries (Ch. 3).**
- §3.4 is renamed **"Explainability methods"**. Its intro now lists only the existing methods and
  points to Ch. 4.
- **Kept:** LOO def., Shapley + ApproShapley, GNNExplainer and its limitations, feature attribution,
  G·I, IG, factual vs counterfactual, Def. *Subgraph Dissimilarity*, fidelity and sparsity.
- **Def. Subgraph Dissimilarity** now ends "the sum of a feature, a node-type, an edge-type and a
  structure component". It is followed by a paragraph describing Zhai et al.'s original components,
  taken only from facts already stated in the thesis: one-hot station type, ordinal edge types,
  node-count structure. The paragraph points to §4.4.1.
- **LOO definition:** its "imputing the training mean" parenthetical now cites
  `sec:fw_conventions`.
- **Removed:** the worked-example/GNNExplainer arc note from the metrics section; it moved to Setup.

**Models → "Experimental Setup" (Ch. 5).**
- The intro's last sentence now announces the explainability experiments.
- Old §4.3 is replaced by **§5.3 "Explainability experiments"** (`sec:setup_xai`), which contains:
  - "Validation of the perturbation-based component" (`sec:setup_validation`): the LOO-vs-GNNExplainer
    protocol (3 KPIs; 50 executions, 47 for PayOrder; equal size; metrics; Wilcoxon) and the
    LOO-vs-Shapley protocol (20 executions, top-10, Spearman ρ), both moved from Results;
  - "Fidelity metrics" (`sec:setup_metrics`): the old §4.3.4, which stays here per his p.43 note, plus
    the metrics arc note.

**Results → "Experimental Results" (Ch. 6).**
- The intro points to Ch. 4.
- The validation paragraphs now open with a reference to `sec:setup_validation` instead of the
  protocol.
- The counterfactual paragraph's two procedure sentences (graph 1/graph 2, condition, depth) are
  replaced by "The counterfactual is retrieved as described in Section~\ref{sec:model_counterfactual}."
- The metrics paragraph's procedure sentences are replaced by a reference to `def:fidelity` and
  `sec:setup_metrics`.

**Other files:**
- **`dissertation.tex`:** `\include{chapters/framework}` added after preliminaries.
- **`introduction.tex`:** the chapter outline is rewritten for seven chapters.

**Build:** clean, **125 pp**, 0 errors, no undefined references, 5 overfull boxes (was 6). The TOC
was checked.

**Backups:** every chapter file and `dissertation.tex` from before S are in the session scratchpad,
`pre_S/`.

**Effect on the remaining items** (their old anchors are now stale):
- **R5** (masking of categorical features), **R10** (aggregate example), **R23** (definition of
  "flat") → now in `framework.tex` §4.2.
- **R6** ("the dataset"), **R8** (asymmetry) → now in `framework.tex` §4.4.
- **R25 a–d:** the Results sentences they annotate were cut by S. Apply (a), (c) and (d) to the
  procedure text in `framework.tex` §4.4.2, which still says "query", "factual graph" and "the
  query's depth". (b), his inline rewrite, no longer has a target; apply its spirit to §4.4's opening
  two-step description.
- **R27:** the metrics paragraph's first sentences were replaced. The highlighted sentence remains and
  still needs the clarification.
- **R2–R4** (Preliminaries §3.3), **R13–R24, R26** unaffected apart from line shifts.

### Mechanics
- **New file:** `chapters/framework.tex`, `\include`d in `dissertation.tex` between preliminaries and
  models.
- **Labels:** existing `\label`s (`def:global_pool`, `def:feat_dissim`, …, `sec:model_counterfactual`)
  move with their text, so every `\ref` survives. New labels: `chp:framework`, `chp:setup`.
- **Hard-coded numbers to fix:**
  - `introduction.tex:27`: the chapter outline lists Chapters 2–6 by number. Rewrite it for seven
    chapters with `\ref`s.
  - `introduction.tex:21` ("Chapter 2").
  - `preliminaries.tex:189` ("Section 2").
  - `models.tex:66` ("Section 2.1.1").
- **Other cross-references:** `appendix_examples.tex` and `conclusion.tex` refer to `chp:results`.
  They will still compile, but check that their wording still fits the new structure.
- **Order:** apply S before the other items, because most of R2–R27 land in moved text.

---

## Items

### R1. "Zhai et al. refers to counterfactuals, right?" (p.15, Choice of methods) ✅
![p15](deleoni_annotations_round2/thesis_p15.png)

**Annotation.** Appended to the round-1 note "This discussion and the table is nice but misses the
motivation why LOO?":
> "Zhai et al. refers to counterfactuals, right?"

**Interpretation.** He reads "Zhai et al." as the source of the counterfactual component only. The
subsection does not say which parts of the framework come from Zhai et al.

**Proposal.** Add one sentence to the first paragraph of "Choice of methods", after "…three types of
XAI methods: ablation analysis, feature attribution methods and counterfactual explanations.":
> Zhai et al.'s work therefore underlies more than the counterfactual component: its feature
> attribution methods (Gradient·Input and Integrated Gradients) are adopted for the gradient-based
> component, its graph dissimilarity is adapted for the counterfactual component, and its ablation
> analysis is replaced by LOO and Shapley Values for the perturbation-based component, as motivated
> below.

**Applied 2026-11-27.** The proposed sentence was inserted in `related_works.tex` §Choice of
methods, after "…ablation analysis, feature attribution methods and counterfactual explanations.",
with "of this thesis" added after "the counterfactual component" and the thesis's own spelling
"Gradient ⋅ Input". Build: 125 pp, 0 errors, no undefined refs, 5 overfull boxes (unchanged).
Backup: `scratchpad/pre_R1/related_works.tex`.

### R2. 𝒳: "This is a set of graphs?" (p.22, `preliminaries.tex:191`) ✅
![p22](deleoni_annotations_round2/thesis_p22.png)

**Annotation.**
- $\mathcal X$ is highlighted, and "encodes the independent variables (also known as features) with
  their values" is underlined.
- A note above the section title reads:
  > "This is a set of graphs?"

**Proposal.** Yes, it is. Make it explicit:
> …defined as a set of pairs $(x,y)\in\mathcal X\times\mathcal Y$, where $\mathcal X$ is the set of
> encoded prefixes, each a heterogeneous graph whose nodes carry feature vectors (the independent
> variables), and $\mathcal Y$ is the dependent variable…

**Applied 2026-11-27.** `preliminaries.tex:191` now reads "…defined as a set of pairs
$(x,y)\in\mathcal X\times\mathcal Y$, where $\mathcal X$ is the set of encoded prefixes, each a
heterogeneous graph whose nodes carry feature vectors (the independent variables, also known as
features, with their values), and $\mathcal Y$ …" (also fixed "defined as set of" → "a set of").
Build: 125 pp, 0 errors, no undefined refs, 5 overfull. Backup: `scratchpad/pre_R2/preliminaries.tex`.

### R3. Strike "trace (or …)" (p.22, `preliminaries.tex:193`) ✅

**Annotation.** "trace (or" and the closing ")" are struck.

**Proposal.** "…requires the definition of a trace-to-instance encoding function
$\rho:P\to\mathcal X$ which maps each process execution $p$, or a prefix $p'$ of it, to an element
$\rho(p)\in\mathcal X$."
- Also rename "trace-to-instance" to "execution-to-instance", to match R18.

**Applied 2026-11-27.** `preliminaries.tex:193` now reads "…an execution-to-instance encoding
function $\rho:P\to\mathcal X$ which maps each process execution $p$, or a prefix $p'$ of it, …"
(article "a" → "an"; "trace-to-instance" occurred only here). Build: 125 pp, 0 errors, no undefined
refs, 5 overfull. Backup: `scratchpad/pre_R3/preliminaries.tex`.

### R4. Definition of the training set (p.22–23, `preliminaries.tex:196–197`) ✅

**Annotation.**
- He strikes "$\mathcal D$ is a multiset of pairs $(x,y)\in(\mathcal X\times\mathcal Y)$, where
  $x=\rho(p')$ and $y=K(p,t)$ computed for each prefix $p'=Prefix(p,t)$ of each process execution
  $p\in P$".
- On p.23, "$p \in P$" is also struck.
- In the bottom margin he writes:
  > "Let $P_L \subset P$ be the set of process execution in log $L$. Let
  > $T=\bigcup_{e\in L}\pi_{time}(e)$ be the timestamp*[s]* in $L$.
  > $\mathcal D=\bigcup_{p\in P_L}\bigcup_{t\in T}\bigl(\rho(Prefix(p,t)),K(p,t)\bigr)$"

**Proposal.**
> The prediction model is then trained on a data set $\mathcal D$ created from an object-centric event
> log $L$. Let $P_L\subseteq P$ be the set of process executions in $L$ and, for each $p\in P_L$, let
> $T_p=\{\pi_{time}(e)\mid e\in E_p,\ \pi_{time}(e)<\pi_{time}(e_n)\}$ be the timestamps of its events
> that precede the KPI's target event $e_n$. Then
> $$\mathcal D=\bigcup_{p\in P_L}\ \bigcup_{t\in T_p}\bigl\{\bigl(\rho(Prefix(p,t)),\,K(p,t)\bigr)\bigr\}.$$
> The resulting prediction model can be abstracted as an oracle function
> $\Phi_{\mathcal D}:\mathcal X\to\mathcal Y$.

- **Why $T_p$ instead of his global $T$.** The thesis builds one prefix per event of $p$ strictly
  before the target event (`preliminaries.tex:174`). With a global $T$, the union would also
  produce prefixes at timestamps of *other* executions and after the target event.
- **Decision needed:** keep his formula literally, or use the restricted $T_p$ (recommended).
- **Notation check:** "$E_p$" stands for the events of $p$. Use whatever symbol Def. 6/7 uses.

**Applied 2026-11-27 (decision: restricted $T_p$).** The struck multiset sentence in
`preliminaries.tex` is replaced by the proposal, with $E_p$ written as $E\cap N$ for $p=(N,A)$ to match
the Prefix definition, and $\mathcal D$ as a displayed equation. The "$\Phi_{\mathcal D}$" oracle
sentence follows it unchanged. Build: 125 pp, 0 errors, no undefined refs, 5 overfull; render checked
(thesis p.39 of the PDF). Backup: `scratchpad/pre_R4/preliminaries.tex`.

### R5. "What if features are categorical?" (p.25, `preliminaries.tex:258`) ✅
![p25](deleoni_annotations_round2/thesis_p25.png)

**Annotation.** "which equates to setting its associated feature values to 0" is highlighted, with
this note:
> "What if features are categorical?"

**Facts (checked).**
- Categorical values enter the model one-hot encoded: the activity, `models.tex:92–94`. Object roles
  and statuses are categorical too (e.g. employee roles, truck weighing status).
- Every feature is then z-standardized with training statistics (`models.tex:98`;
  `preliminaries.tex:239–245`).
- So zeroing a standardized feature, one-hot or not, sets it to its **training mean**: for a one-hot
  column, the training frequency of that category. It does not set it to "category absent".

**Proposal.** Add after the highlighted sentence:
> Because all features, including the one-hot columns that encode categorical attributes such as the
> activity, are z-standardized, setting them to $0$ replaces them with their training-set mean. For a
> categorical attribute this is the average frequency of each category rather than any valid category,
> so the masked node carries no information about which category it had, which is the intended
> effect of the mask.

**Check before applying:** confirm in the encoding code (`Modelling` / feature builder) that object
roles and statuses are one-hot encoded rather than ordinal codes. If any are ordinal, say so instead.

**Code check (done).** `files/config.yml` + `ocel_generator.py`: every categorical input is one-hot,
with no ordinal codes. These are:
- the activity (`_build_ev_encodings`);
- object IDs (`encoding`; a constant `[1]` placeholder when a type has more than 50 IDs);
- Employees by role, and CargoPickup_IoT Truck by `Is_normal` (`role_encoding`, `_build_role_encodings`).

The plain `attributes` / `time_attributes` are all numeric (price, weight, amounts, temperature,
humidity).

**Applied 2026-11-27.** Inserted in `framework.tex` §4.2 (the masking paragraph, since moved by S),
after "…setting its associated feature values to 0.":
> "Because every feature is z-standardized (Section 4.1), including the one-hot columns that encode
> categorical attributes such as the activity of an event, the role of an employee or the weighing
> status of a truck, setting it to $0$ replaces it with its training-set mean. For a categorical
> attribute this is the training frequency of each category rather than any valid category, so the
> masked node no longer reveals which category it had, which is the intended effect of the mask."

Build: 125 pp, 0 errors, no undefined refs, 5 overfull. Backup: `scratchpad/pre_R5/framework.tex`.

### R6. "the dataset" (p.29, `preliminaries.tex:369`) ✅
![p29](deleoni_annotations_round2/thesis_p29.png)

**Annotation.** "the dataset" is highlighted, with these notes:
> "What do you mean with the dataset?"

> "Do you perhaps mean 'for the problem of object-centric PPM'?"

**Proposal.** "…here the dissimilarity function provided by Zhai et al. is adapted for the problem of
object-centric predictive process monitoring."

**Dependency (S):** this sentence moves to Ch. 4.

**Applied 2026-11-27.** In `framework.tex` §4.4 (moved there by S), "…adapted for use with the
dataset." now reads "…adapted for the problem of object-centric predictive process monitoring." The
comma splice before "here" became a semicolon. Build: 125 pp, 0 errors, no undefined refs,
5 overfull. Backup: `scratchpad/pre_R6/framework.tex`.

### R7. Zhai adaptations are a contribution (p.30, `preliminaries.tex:381–416`) ✗
![p30](deleoni_annotations_round2/thesis_p30.png)

He highlights in blue the three paragraphs on differences from Zhai et al.: per-type seeds, categorical
edge types, structure over edge count. The note is transcribed in S. **Handled by S.**

### R8. Asymmetry of D: "is that a problem or not?" (p.31, `preliminaries.tex:417`) ✅
![p31](deleoni_annotations_round2/thesis_p31.png)

**Annotation.** "may differ" is underlined, with this note:
> "So, is that a problem or not?"

**Proposal.** Append to the asymmetry sentence:
> This is not a problem for its use in this thesis: $D$ is always evaluated with the factual prefix as
> its first argument and is only used to rank the candidates for that fixed prefix, so the ranking
> never compares $D(p,p')$ with $D(p',p)$. It would only matter if $D$ were used as a symmetric
> distance, e.g. for clustering executions.

**Dependency (S):** this sentence moves to Ch. 4.

**Code check (done).** `explainer.py` has one call site of `_graph_dissimilarity` (l.2306), and it
always passes `query_graph` (the factual prefix) first.

**Applied 2026-11-27.** Appended to the asymmetry sentence in `framework.tex` §4.4.1 (moved there by
S), using the $D(p',q')$ notation of the candidate-selection section:
> "This is not a problem for its use in this thesis: $D$ is always evaluated with the factual prefix
> as its first argument, as $D(p',q')$ for a candidate $q'$ (Section 4.4.2), and is only used to rank
> the candidates for that fixed prefix, so two dissimilarities with swapped arguments are never
> compared. The asymmetry would only matter if $D$ were used as a symmetric distance, for example to
> cluster executions."

Build: 125 pp, 0 errors, no undefined refs, 5 overfull. Backup: `scratchpad/pre_R8/framework.tex`.

### R9. "Models" → "Experimental Setup" (p.33, `models.tex:3`) ✗
![p33](deleoni_annotations_round2/thesis_p33.png)

Transcribed in S. **Handled by S.** The chapter intro (`models.tex:6`) must also stop announcing "a
rundown of the explainability framework", since §4.3.1–4.3.3 move out.

### R10. Aggregate pooling: "an example would help" (p.42, `models.tex:190`) ✅
![p42](deleoni_annotations_round2/thesis_p42.png)

**Annotation.** In the right margin, next to the aggregate paragraph ("LOO is run on every prefix of
the sample, … re-quantified with Shapley values on a sample of their occurrences"):
> "I know what's written here, but an example would help a reader."

**Proposal.** Add a short worked example after the paragraph. It uses the label that tops Fig 5.15
(PackageDelivered, final prefixes):
> For example, the label `Events=ConfirmOrder` occurs once in the final prefix of almost every
> PackageDelivered execution of the sample. LOO yields one shift per occurrence, and their mean places
> the label among the top $k$. Its Shapley value is then computed on up to three of those occurrences
> and averaged, giving the $-11.07 \pm 0.77$ hours ($n=3$) shown in Figure~\ref{fig:agg_shapley_global_om_packagedelivered}: confirming an order lowers the predicted time to delivery by about eleven hours.

- **Check before applying:** the occurrence count of `ConfirmOrder` in the sample. The figure only
  shows $n=3$ Shapley executions, so drop the "almost every" claim if the count isn't available.
- **Dependency (S):** this paragraph moves to Ch. 4.

**Applied 2026-11-27, with a different example from the proposal.** The paragraph (now
`framework.tex` §4.2 Global view) describes the **all-prefix** procedure: every prefix, $r$ revisits,
flat/normalized. Fig 5.15 is the final-prefix view, and its `ConfirmOrder` value (−11.07, n=3) comes
from that other procedure. So the example uses the all-prefix PayOrder flat view (Fig 6.19), which
the FailedDelivery case study also discusses.

Values checked in
`files/explainer_outputs/order_management/aggregate_all_prefixes_flat_TimeFrom_Orders_to_PayOrder_revisit8/`:
- `loo_pooled_nodes.csv`: `Events=FailedDelivery` has 54 occurrences in 13 executions, and the
  largest $|$LOO mean$|$ of any node label (−32.74 h).
- `aggregate_explanation_bars.csv`: Shapley mean −17.09 h over 8 revisits, matching the thesis
  figure and text.

Inserted after Definition `def:global_pool`:
> "For example, in the flat variant for Order Management's PayOrder KPI (Figure 6.19), the label of
> the event type FailedDelivery has $|\mathrm{Occ}(\ell)|=54$ occurrences among the 554 prefixes of
> the sample, spread over 13 of its 50 executions. LOO yields one shift per occurrence, and their
> mean, $\bar\delta(\ell)=-32.7$ hours, is the largest pooled shift of any node label, so the label
> is selected for quantification. Its Shapley Value is then computed on $r=8$ of the 54 occurrences,
> drawn at random, and their mean, $\bar\phi(\ell)=-17.1$ hours, is the bar shown to the
> stakeholder: over the sample, the presence of a failed delivery lowers the predicted time until
> payment by about 17 hours. The LOO mean is used only to select the label; the reported value is
> the Shapley mean."

Build: 125 pp, 0 errors, no undefined refs, 5 overfull. An overfull line from
`\texttt{Events=FailedDelivery}` was removed by rewording. Render checked (PDF p.50). Backup:
`scratchpad/pre_R10/framework.tex`.

### R11. §4.3.4 Fidelity metrics stays (p.43, `models.tex:211`) ✗
![p43](deleoni_annotations_round2/thesis_p43.png)

> "This remains in this chapter, as it's not really your contribution."

**Handled by S:** §4.3.4 stays in the Experimental Setup chapter.

### R12. "Results" → "Evaluation" (p.45, `results.tex:3`) ✗
![p45](deleoni_annotations_round2/thesis_p45.png)

He writes *"Evaluation"* before the title "Results". The txt suggests "Experimental Results".
**Decision for the user**; handled by S.

### R13. "After" (p.54, `results.tex:101`) ✅
![p54](deleoni_annotations_round2/thesis_p54.png)

**Annotation.** *"After"* is written in the margin before "Having described…".

**Proposal.** "After having described the predictive model's results, the output of the proposed
explainability framework on the created models is now shown."

**Applied 2026-11-27.** `results.tex:101` now reads "After having described the predictive model's
results, the output of the proposed explainability framework on the created models is now shown."
(the missing comma was added too). Build: 125 pp, 0 errors, no undefined refs, 5 overfull. Backup:
`scratchpad/pre_R13/results.tex`.

### R14. "Why four? … 3 components + 1 evaluation" (p.54, `results.tex:101`) ✅

**Annotation.** "four distinct components" is highlighted in green, with this note:
> "Why four? Is the fourth the validation on fidelity, etc.? Then, I'd say you have 3 components + 1
> evaluation."

**Interpretation.** The fidelity metrics evaluate the other three components; they are not an
explanation themselves.

**Proposal.** Reframe the framework everywhere as **three explanation components (perturbation-based,
gradient-based, counterfactual) plus an explanation-quality evaluation (fidelity and sparsity
metrics)**. Places to change:
- `abstract.tex:4`: "a four-component explainability framework" → "an explainability framework with
  three explanation components and a set of explanation-quality metrics";
- `introduction.tex:21` ("composed of four complementary elements, each covering a distinct question a
  stakeholder might ask…"). Keep the four stakeholder questions, but call the fourth "an evaluation of
  the explanations" rather than a component;
- `related_works.tex:6`;
- `models.tex:183`, which moves to Ch. 4 under S;
- `results.tex:101` and `:344` ("its four components": this one is the four *dissimilarity*
  components, which are correct and stay);
- `conclusion.tex:6`;
- `appendix_examples.tex:6` ("all four components").

**Applied 2026-11-27.** The framework is now "three explanation components + an evaluation of their
explanations" in all 10 places that called it four components:
- `abstract.tex`: the framework sentence plus the list sentence. The metrics now "evaluate" the
  three components' explanations.
- `introduction.tex:21`: "three complementary explanation components and an evaluation of the
  explanations they provide, together covering four distinct questions…". The four stakeholder
  questions are kept. The last item now reads "Finally, the explanations of these three components
  are evaluated with a set of fidelity metrics. These metrics are not an explanation in themselves,
  but…"
- `related_works.tex`: the chapter intro, and l.141 "Additionally a fourth component is added…",
  now "the explanations provided by these three components are evaluated with a set of metrics…".
- `framework.tex` intro (the old `models.tex:183`, moved by S): "three explanation components,
  together with an evaluation of the explanations they provide"; "Finally, the evaluation is not an
  explanation in itself: it measures…".
- `results.tex:101`, `conclusion.tex:6`, `appendix_examples.tex:6`.

The "four components" of the dissimilarity (`framework.tex`, `results.tex:344`,
`preliminaries.tex:350`) are correct and unchanged. A grep for "four-component", "fourth component",
"four distinct components" and "four complementary" now returns 0 hits. Build: 125 pp, 0 errors, no
undefined refs, 5 overfull. Backups: `scratchpad/pre_R14/` (7 files).

### R15. "by construction": why? (p.55, `results.tex:111`) ✅
![p55](deleoni_annotations_round2/thesis_p55.png)

**Annotation.** "by construction" is highlighted, with an arrow to:
> "why?"

**Proposal.** "Since both explanations contain exactly the same number of nodes, node sparsity is
identical for the two methods by construction, and Figure~\ref{fig:loo_comparison} reports
characterization and edge sparsity instead."

**Applied 2026-11-27.** In `results.tex:111`, "Node sparsity is therefore identical … by
construction, and Figure … reports characterization and edge sparsity instead." is replaced by:
> "In every prefix, both explanations therefore contain the same number of nodes (the ten
> highest-ranked non-viewpoint nodes plus the viewpoint node) out of the same graph. Since node
> sparsity depends only on these two numbers ($1-|m_N|/|N|$, Definition 3.x `def:sparsity`), it is
> identical for the two methods by construction. Edge sparsity, in contrast, depends on which nodes
> are chosen, through the arcs induced between them, so Figure 6.x reports characterization and edge
> sparsity instead."

Build: 125 pp, 0 errors, no undefined refs, 5 overfull (a 1 pt overfull from the first wording was
removed by rephrasing). Backup: `scratchpad/pre_R15/results.tex`.
Note: R16 rewrites the same paragraph and should keep this explanation.

### R16. Validation paragraph "not well explained" (p.55, `results.tex:111`) ✅

**Annotation.** The paragraph from "Figure 5.8 reports characterization…" to "…at a comparable
explanation size" is highlighted in orange, with this note:
> "It is not well explained. Here what's a characterization on KPIs? A difference between what? Why is
> it linked to characterization?"

**Proposal.** Rewrite the middle of the paragraph so that it says what is measured, on what, and why:
> For each of the final prefixes, the characterization of each explanation was computed
> (Definition~\ref{def:fidelity}): it combines how much the prediction changes when the explanation
> is removed ($Fidelity^+$) with how well the explanation alone reproduces the prediction
> ($Fidelity^-$), and is higher for an explanation that is more faithful to the model.
> Figure~\ref{fig:loo_comparison} reports, for each KPI, the mean characterization of the LOO
> explanations and of the GNNExplainer explanations over the same prefixes, together with their edge
> sparsity. The explanations built from LOO's ranking obtain a higher mean characterization than
> those built from GNNExplainer's on all three KPIs, and the paired Wilcoxon signed-rank test, which
> compares the two methods prefix by prefix, finds the difference significant in each case (PayOrder
> 0.837 vs. 0.789, $p=0.037$; …).

The numbers are unchanged and already verified; only the explanation is added. The paragraph's second
half (edge sparsity, overall conclusion) stays.

**Dependency (S):** the protocol half (sample, exclusions, equal size) may move to Ch. 5.

**Applied 2026-11-27.** In `results.tex:111`, the user's opening sentence ("In order to validate LOO as
the identification step, …", with a comma added) and the R15 sparsity explanation are kept. A new
paragraph, built from the proposal and the wording of Def. `def:fidelity`, follows them:
> "For each final prefix, the explanation built from each method's ranking was scored with the
> characterization of Definition 21. Characterization compares two shifts of the prediction:
> $Fidelity^+$, the change when the explanation's elements are removed from the graph, and
> $Fidelity^-$, the change when only the explanation's elements are kept. It is close to $1$ when
> removing the explanation changes the prediction a lot while keeping it alone barely changes it,
> that is, when the explanation contains the elements the prediction actually depends on. A higher
> characterization therefore means a more faithful explanation. Figure 6.8 shows, for each KPI, the
> mean characterization of the LOO explanations and of the GNNExplainer explanations over the same
> prefixes. LOO's mean is higher on all three KPIs, and the paired Wilcoxon signed-rank test, which
> compares the two methods prefix by prefix, finds the difference significant in each case (…)."

The numbers, the edge-sparsity part and the conclusion are unchanged.

**Side effect fixed:** the added text pushed three `[t!]` floats (Tables 6.1, 6.2 and Fig 6.22) onto
one page, which gave 2 overfull vboxes (7.7 pt, 0.7 pt). Fig 6.22's placement (`results.tex:297`)
was changed from `[t!]` to `[t]`, which removed both.

Build: 125 pp, 0 errors, no undefined refs, 5 overfull. Render checked (PDF p.75). Backup:
`scratchpad/pre_R16/results.tex`.

### R17. Fig 5.9: "What do I see? What are the axes?" (p.55, `results.tex:116`, `:120`) ✅

**Annotation.** "Figure 5.9 shows the result of this analysis" is highlighted, with an arrow to the
left margin:
> "What do I see in figure? What are the axes? A reader can't be 'abandoned' to understand what's
> pictured."

**Proposal.**
- **Caption:**
  > Agreement between LOO and Shapley Values for the top-10 LOO elements of the final prefixes of 20
  > test executions per KPI. Panels 1–3 (one per KPI): each point is one element of one execution,
  > with its LOO signed shift on the x-axis and its Shapley value on the y-axis, both in hours; points
  > on the dotted line $y=x$ have the same value under both methods. Panel 4: distribution over the 20
  > executions of the Spearman's $\rho$ between the two rankings, one box per KPI.
- **Text (l.120):** add one sentence before the numbers: "Points far from the diagonal in the first
  three panels are elements whose impact LOO under- or over-states; the fourth panel shows how well
  the two methods agree on the *ordering* of the elements within each execution."

**Applied 2026-11-27.** The axes were checked against the figure image
(`figures/loo_vs_shapley_agreement.png`).
- **Caption of `fig:loo_shapley_comp`:** replaced by the proposal, plus "with each execution shown as
  a point" (panel 4 overlays the executions). A short LoF entry was added.
- **Text (`results.tex:122`):** after "…following the protocol of Section 5.3.1.", a description of
  the figure was inserted:
  - panels 1–3: one point per LOO-selected element per execution; x = LOO signed shift and
    y = Shapley value, in hours;
  - points on the diagonal have equal values, and points far from it are under- or over-stated by LOO;
  - panel 4: per-KPI distribution over 20 executions of the Spearman's ρ, i.e. agreement on the
    ordering.

Build: 125 pp, 0 errors, no undefined refs, 5 overfull. Backup: `scratchpad/pre_R17/results.tex`.

### R18. "trace" → "process execution" (p.55, `results.tex:136` + thesis-wide) ✅ text / ✗ figures

**Annotation.** "single-trace" is highlighted, with this note:
> "'trace' suggests sequences, while you are here talking about graphs, which are object-centric
> process executions (the latter is maybe a better term?)"

**Proposal.** Sweep "trace" → "process execution" or "execution", and "single-trace" →
"single-execution".
- **Hit counts** (grep, case-insensitive, `\btrace`): Results 18, Preliminaries 11, Models 5, Related
  Works 1.
- **Keep:** the formal $\pi_{trace}$ (an object's event sequence, `preliminaries.tex:119`, `:169`),
  which is OCEL notation. Check each remaining hit.
- **Figures:** titles and axis labels say "traces", e.g. "over n=50 traces" in Figs 5.14–5.17. These
  need the figure scripts re-run. **Decision for the user.**

**Applied 2026-11-27 (thesis text; figures still open).** 47 occurrences were replaced by
"execution" or "process execution", and "single-trace" / "trace-level" by "single-execution":
- `framework.tex`: 4;
- `models.tex`: 6, including the `tab:dataset_summary` column header "Traces" → "Executions" and the
  CargoPickup_IoT paragraph;
- `related_works.tex`: 3;
- `results.tex`: 34, including 8 caption and LoF texts and the quoted heuristic name
  "slow trace" → "slow execution".

**Kept, deliberately:**
- the case-centric definitions in `preliminaries.tex` (single-id log $Tr$, $\tau$, the KPI function,
  the Case-Centric prediction problem), where a trace *is* a sequence of events;
- $\pi_{trace}$, and "in the trace of some object" (an object's event sequence);
- the verb in "the gap traces to…" (`results.tex:53`).

A grep for `\btraces?\b|single-trace|trace-level` outside `preliminaries.tex` now returns only that
verb. The longer caption of the Integrated Gradients figure overflowed in the LoF, so short captions
were added to both feature-importance figures (Gradient ⋅ Input and IG). Build: 125 pp, 0 errors, no
undefined refs, 5 overfull. Backups: `scratchpad/pre_R18/` (4 files).

**Still open (decision for the user): figure text.** The PNGs carry "traces" in their titles, from
`explainer.py`: "(n=50 traces)" at l.814/1463/1910 (holistic aggregate Figs 6.14–6.17 and the
aggregate showcase), plus l.2524/4495/4497/4553/5043. Changing them means editing the strings and
re-running the aggregate jobs.

### R19. Broken "Section ??" (p.57, `results.tex:139`) —
![p57](deleoni_annotations_round2/thesis_p57.png)

He marked it *"broken"*. It was already fixed on 2026-11-15 (Results minor 24): the reference now
resolves to `sec:results_gradient`, and the current build has no undefined references. **No action.**

### R20. "elsewhere in this section" → "in the experiments" (p.58, `results.tex:198`) ✅
![p58](deleoni_annotations_round2/thesis_p58.png)

**Proposal.** "…pooled across the final (last-event) prefixes of the same 50 test executions per KPI
used in the experiments, showing every node identity…"

**Applied 2026-11-27.** `results.tex:200`: "…of the same 50 test executions per KPI used in the
experiments, showing…". Build: 125 pp, 0 errors, no undefined refs, 5 overfull. Backup:
`scratchpad/pre_R20/results.tex`.

### R21. Stroke through "holistic" (p.60) —
![p60](deleoni_annotations_round2/thesis_p60.png)

A red stroke runs through the "o" of "holistic" in "This holistic analysis provided a stepping stone
into…". That sentence no longer exists in the current source, and the mark's meaning is unclear.
**No action.**

### R22. Parentheses (p.61, `results.tex:204`) ✅
![p61](deleoni_annotations_round2/thesis_p61.png)

**Proposal.** "…simply because their predictions (and therefore their shifts) are larger in absolute
terms."

**Applied (found already in place, 2026-11-27).** `results.tex` already reads "…simply because their
predictions (and therefore their shifts) are larger in absolute terms." The backups show the change
was made between the R20 and R23 fixes, outside this session's edits. No edit was needed.

### R23. "What's a flat view?" (p.61, `results.tex:204`) ✅

**Annotation.** On "Two variants of this pooling are reported side by side. In the first (flat)…",
with an arrow to "flat view" at the end of the paragraph:
> "What's a flat view? I guess, but better to explain!"

**Proposal.**
- Define the term where it is first introduced, in Def. 16's surrounding text (moving to Ch. 4 under
  S), and repeat it briefly here:
  > In the first, *flat* variant, every prefix in which an element occurs contributes its impact with
  > the same weight, without any normalization, so the pooled impact is an average in hours.
- Replace the later "the flat view" with "the flat (unnormalized) variant".

**Applied 2026-11-27.**
- **`framework.tex` §4.2 Global view** (the first use, moved there by S). "Two variants are reported:
  *flat*, in hours, and *normalized*…" is now: "Two variants are reported. In the *flat* variant,
  every prefix in which an element occurs contributes its impact with the same weight and without any
  normalization, so the pooled impact is a plain average in hours. In the *normalized* variant, each
  impact is first divided by the total duration of the execution it was measured in, which prevents
  long executions from dominating the ranking."
- **`results.tex:206`.**
  - "In the first (flat), …" is now "In the first, *flat* variant (Section 4.2.2), every prefix in
    which an element occurs contributes its impact with the same weight and without any
    normalization, so the pooled impact is an average expressed in hours, as in the rest of this
    chapter."
  - "In the second (duration-normalized)," is now "In the second, duration-normalized variant,",
    which also removed an overfull line.
  - "complement to the flat view" is now "complement to the flat (unnormalized) variant".

The later "flat view" uses (l.230, l.266) are kept, since the term is now defined. Build: 125 pp,
0 errors, no undefined refs, 5 overfull. Backups: `scratchpad/pre_R23/`.

### R24. Comma (p.67, `results.tex:311`) ✅
![p67](deleoni_annotations_round2/thesis_p67.png)

**Proposal.** "…exclusively through the use of the perturbation-based method, their associated feature
values follow a different methodology."

**Applied 2026-11-27.** "…exclusively through the use of the perturbation-based method, their
associated feature values follow a different methodology." Backup: `scratchpad/pre_R24_R25/`.

### R25. Counterfactual paragraph (p.69, `results.tex:344–346`) ✅ text / ✗ figures
![p69](deleoni_annotations_round2/thesis_p69.png)

**Annotations** (four pens on one paragraph):
- **(a)** Orange, above the heading, with "graph 1" and "graph 2" highlighted:
  > "Graphs 1 and 2 are process executions, right? Let's make clear."
- **(b)** Inline rewrite in red, green and blue:
  - "relies on selecting" → *"is based on two steps: first,"*;
  - "that" → *"is selected for which"*;
  - "and then finding" → *"second,"* … *"is found"*.
- **(c)** Magenta; "a given condition … Section 4.3.3)" is highlighted:
  > "I guess the condition is the 'threshold', right? Yes, the threshold depends on the KPI. If I'm
  > wrong, explain better."
- **(d)** Red, left margin; "has a depth similar to that of graph 1" is highlighted:
  > "This is new to me, as I've not read about 'depth'; also 'depth' is for trees, not graphs."
- **(e)** Red, bottom; "query's" is highlighted:
  > "This was an old term, right? It's the factual process execution."

**Proposal: rewritten opening.**
> The proposed counterfactual explanation is based on two steps. First, the factual process execution
> $p'$, i.e. the prefix for which the stakeholder wishes to obtain an explanation, is selected. Second,
> the most similar process execution $q'$ is found among the test prefixes that satisfy a condition on
> the predicted value. The condition depends on the chosen KPI: for the remaining-time KPIs of this
> thesis, $q'$ must be predicted below a threshold, namely the first quartile of the candidates'
> predictions (and below $\Phi(p')$ itself), it must differ from $\Phi(p')$ by at least
> $\Delta_{\min}$, and it must contain a similar number of events as $p'$ (within κ events), as
> described in Section~\ref{sec:model_counterfactual}.

**Proposal: sweeps.**
- **"depth" (d):** wherever it means the number of events in a prefix, replace it with "number of
  events" or "prefix length".
  - About 24 hits: Models 7, Results 6, Preliminaries 2, Conclusion 1.
  - This includes "MAE by prefix depth" and the depth figure (Fig 5.7, `fig:depth`), whose axis label
    would need the plot script re-run.
  - **Keep:** genuine graph uses, e.g. "number of layers" or "hop".
- **"query" (e):** replace it with "factual execution" (or "factual prefix") in the text.
  - About 20 hits: Results 4, Appendix 9, Models 1, Preliminaries 1.
  - The figures also use "query"; see R26.

**Applied 2026-11-27 (text; figures still open).** The annotated Results sentences were cut by S, so
(a)–(c) were applied to the same procedure at the opening of `framework.tex` §4.4:
> "…the proposed counterfactual explanation is based on two steps. Both the input and the explanation
> are process executions: the *factual* process execution $p'$ is the prefix of the running execution
> that the stakeholder wishes to have explained, and the *counterfactual* process execution $q'$ is a
> prefix of another execution, already observed in the test set. First, a set of candidate executions
> is selected for which the model's prediction satisfies a condition. This condition is a threshold
> that depends on the KPI: for the remaining-time KPIs of this thesis, where a lower value is
> desirable, a candidate must be predicted below the first quartile of the candidates' predictions
> and below the factual prediction (above the third quartile when a higher value is desirable); in
> addition, its prediction must differ from the factual one by at least a user-chosen minimum, and it
> must contain a similar number of events (Section 4.4.2). Second, among these candidates, the
> counterfactual process execution $q'$ most similar to $p'$ is found by computing the dissimilarity
> between $p'$ and each candidate."

The old "factual graph" (twice) is gone; "a graph representation of the factual graph" became "…of
the factual process execution as well as the chosen counterfactual process execution".

**(d) "depth" → prefix length / number of events** (12 hits):
- `framework.tex`: "prefix-depth tolerance" → "a tolerance on the number of events"; "match the
  query's depth" → "match the factual prefix's number of events";
- `results.tex`: l.79 ×2, the Fig 6.7 caption ("by prefix length (number of events)"), l.92 ×2,
  l.93 ×3;
- `models.tex:180`; `conclusion.tex:9` ("prefix-length bin").

Kept as genuine depths: layer depth (`models.tex:51`, `:161`), traversal depth $d$
(`preliminaries.tex:148`, `models.tex:70`, `:74`), tree depth (`models.tex:178`).

**(e) "query" → factual** (16 hits):
- `framework.tex` ×4;
- `results.tex` ×6: Fig 6.26 caption, l.348 ×2, the `cf_vwpnt_diff` and `cf_event` captions;
- `appendix_examples.tex` ×9: the 5 short captions "query N" → "execution N", plus "factual prefix"
  in the text.

The only "query" left is "SQL queries".

R24 + R25 build: 125 pp, 0 errors, no undefined refs, 5 overfull; render checked (PDF p.51).

**Still open (figures, with R26):**
- `thesis_scripts/mae_by_depth_summary.py:98` x-label "Prefix depth (events)" (Fig 6.7);
- `explainer.py` CF plot strings "Query #…" / "unique to query" / "(query only)" (l.2546–2818), shown
  in Figs 6.26–6.30 and the appendix CF figures.

### R26. "query" in Fig 5.25 (p.70) ✅
![p70](deleoni_annotations_round2/thesis_p70.png)

**Annotation.** "query" is highlighted twice in the legend, with this note:
> "In theory, this is an unknown term to indicate the factual process execution."

**Proposal.** Re-run the counterfactual figure scripts with "factual" in place of "query". This
affects:
- the legends and titles of Figs 5.25–5.29;
- the appendix counterfactual figures;
- titles such as "Query #1771 vs. CF #1944".

If the figures are not regenerated, at minimum add to each caption: "'query' denotes the factual
execution". **Decision for the user.**

**Applied 2026-11-27 (figures regenerated).**
- **Code.** Every user-visible "query" in the counterfactual plots became "factual":
  - `explainer.py`: union-graph title/subtitle/legend ("only in factual", "link only in factual",
    "labelled \"factual / CF\""), the event-type and viewpoint-feature difference tables
    (titles + "Factual (#id)" column), and the node-type, breakdown, structure and diff plot titles
    and legends;
  - `thesis_scripts/appendix_examples.py:299` (candidates title "factual execution N");
  - `counterfactual_showcase.py` (title of the unused separate factual-graph image).

  Variable names and CSV/JSON keys (`query_id`, `query_count`…) are unchanged. The dashboard uses the
  same `explainer.py` plots, so it now shows "factual" too.
- **Results showcase.** `counterfactual_showcase.py --order-id 1771 --n-events 5` was re-run: same CF
  (#1944), same 18/1/1 union counts, and a byte-identical candidates table. `cf_showcase_union_graph`,
  `_viewpoint_feature_diff` and `_event_type_diff` were copied to `latex_template/figures/`. The
  thesis breakdown figure is a title-cropped copy with no "query" in it and was left as is. The
  union-graph layout differs from before because the spring layout is random; its content is
  identical.
- **Appendix.** Only the counterfactual step was regenerated, for all 5 KPIs, by
  `scratchpad/regen_appendix_cf.py`: step 4 of `appendix_examples.py collect`, one KPI per process.
  - It asserts the same CF and the same 3 candidates/dissimilarities as the stored `data.json`;
    all 5 passed.
  - `a_*_cf_union.png` and `a_*_cf_candidates.png` were rewritten in `figures_tables/appendix/` and
    `latex_template/figures/appendix/`.
  - `--collect` was NOT re-run, because it would resample the Shapley values quoted in the appendix.

Build: 125 pp, 0 errors, no undefined refs, 5 overfull. Backups: `scratchpad/pre_R26/` (old
PNGs + the 3 code files).

### R27. Metrics compared against the wrong average? (p.72, `results.tex:379`) ✅
![p72](deleoni_annotations_round2/thesis_p72.png)

**Annotation.** "this particular trace is a comparatively less faithful case rather than the typical
one" is highlighted, with an arrow to:
> "I'm not sure about this, as you are comparing the counterfactual's fidelity with the average from
> LOO and not from counterfactuals."

**Interpretation.**
- The metrics in §5.2.4 are those of order **1801's LOO+Shapley explanation**: characterization 0.565,
  compared with the LOO mean of 0.837. So the comparison is like for like.
- The reader assumes otherwise because the subsection directly follows the counterfactual example on
  order **1771**, and nothing says which explanation is measured. Fidelity metrics are not defined for
  the counterfactual at all.

**Proposal.**
- Open the metrics subsection with:
  > The fidelity metrics apply to the factual explanations. This subsection reports them for the
  > perturbation-based explanation of PayOrder order 1801 shown in Section~\ref{…perturbation}; they
  > are not defined for the counterfactual, which is an existing execution rather than a subset of the
  > input.
- Replace "this particular trace" with "this particular execution" (R18).

**Applied 2026-11-27.**
- `results.tex`: added `\label{sec:results_perturb}` to the Perturbation-based results subsection.
- The metrics opening now says the metrics apply to the factual explanations: "This subsection
  reports them for the perturbation-based (LOO and Shapley Values) explanation of PayOrder order 1801
  shown in Section 6.2.1, not for the counterfactual of the previous subsection: they are not defined
  for a counterfactual, which is an existing execution rather than a subset of the input graph."
- The comparison is made explicitly like-for-like: "below the mean characterization of 0.837 obtained
  by the LOO explanations of the PayOrder executions in the validation of Section 6.2.1".
- "this particular trace" was already changed to "execution" (R18).

Build: 125 pp, 0 errors, no undefined refs, 5 overfull. Backup: `scratchpad/pre_R27/results.tex`.

---

## Decisions for the user
1. **Ch. 6 title** (R12): "Experimental Results" (txt) or "Evaluation" (his p.45 note).
2. **R4:** restrict the timestamps per execution ($T_p$, recommended) or use his global $T$ literally.
3. **Figures** (R18, R25d, R26): should the terminology sweeps (trace, depth, query) also regenerate
   the figure text, or should the captions explain the old terms?
4. **S:** move the experimental protocols (LOO-vs-GNNExplainer setup, LOO-vs-Shapley sample) from
   Results to Experimental Setup, or keep each protocol next to its results?
5. **S:** name of the new Ch. 4. The proposal is "Explainability Framework"; an alternative is
   "Explaining Object-Centric Process Predictions".

## Suggested order of application
1. **S.** Create `framework.tex`, move the blocks per the move tables, rename Ch. 4 and Ch. 5, fix the
   chapter outline and the hard-coded section numbers, and rebuild.
2. **R14**, the framing of "three components + evaluation". It touches the new Ch. 4 intro and six
   other places.
3. **Local edits in Preliminaries / new Ch. 4:** R1–R6, R8, R10, R23 (Def. 16 part).
4. **Local edits in Results:** R13, R15–R17, R20, R22, R24, R25 (a–c), R27.
5. **Terminology sweeps last:** R18 (trace), R25d (depth), R25e/R26 (query), plus any figure
   regeneration.
