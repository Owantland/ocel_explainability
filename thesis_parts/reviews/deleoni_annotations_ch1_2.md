# de Leoni's annotations on Chapters 1–2: list and proposals

**Source:** `files/annotated_thesis_1.pdf`, the thesis build of 2026-11-16 (121 pp), annotated in PDF
Annotator. The file was modified on 2026-11-24.

**Compiled:** 2026-11-24. No `.tex` file has been changed. This file holds proposals only.

**Extraction method.**
- The annotations are *flattened*: they are drawn into the page as ink and highlight images, so
  there are no PDF comment objects to export.
- I found the six pages that carry an extra image stream with PyMuPDF, then rendered and transcribed
  them by eye. Renders are in `deleoni_annotations_ch1_2/thesis_pNN.png`.
- Every other page of the PDF has an empty annotation layer, so these are all the comments.

**Line numbers.**
- Line numbers refer to the current working tree (`thesis_parts/latex_template/chapters/`).
- The annotated PDF predates some edits, so its wording can differ slightly. For example,
  `introduction.tex:6` now uses a colon after "paradigm".

**Markers:** ✗ open, ✅ applied. Transcription uncertainties are marked *[?]*.

## Summary

| ID | Thesis p. | Where | Comment (short) | Kind | Status |
|---|---|---|---|---|---|
| D1 | 1 | `introduction.tex:6` | Replace the definition of object-centric processes | Rewrite | ✅ |
| D2 | 2 | `introduction.tex:11` | Paragraph implies GNNs are unnecessary; motivate graphs through explainability, after XAI | Restructure | ✅ |
| D3 | 2 | `introduction.tex:14` | "Additional research showed": which? Reference missing | Citation | ✅ |
| D4 | 2 | `introduction.tex:17` | "raw features": what is that? | Wording | ✅ |
| D5 | 2 | `introduction.tex:17` | Missing: LOO aggregates over instances, counterfactuals don't | Addition | ✅ |
| D6 | 7 | `related_works.tex:22–23` (§2.2) | Some work on PPM for case-centric processes? | Addition (+refs) | ✅ |
| D7 | 7 | `related_works.tex:25` | Can't have a 2.2.1 without a 2.2.2: just group | Structure | ✅ |
| D8 | 7 | `related_works.tex:34` | Missing comma | Typo | ✅ |
| D9 | 8 | `related_works.tex:48` | Untyped nodes/edges also impoverish explanations | Addition | ✅ |
| D10 | 8 | `related_works.tex:50` | Tie information loss to explanations, not prediction quality | Rewrite | ✅ |
| D11 | 10 | `related_works.tex:80` | OC-PPM works sentence belongs in §2.2 | Move | ✅ |
| D12 | 15 | `related_works.tex:149`, `:163` | Caption should say the bold row is the foundational method | Caption / table | ✅ |
| D13 | 15 | `related_works.tex:140` | Heading "Methodological template" → "Choice of methods" | Heading | ✅ |
| D14 | 15 | `related_works.tex:141` | "template" → "explanation foundational method" | Wording | ✅ |
| D15 | 15 | after `related_works.tex:141` | Discussion and table nice, but why LOO? | Addition | ✅ |
| G | all | manuscript-wide | PPM *of object-centric processes*, not *of OCELs* | Terminology sweep | ✅ |

Some marks carry no text and need no action:
- p.1: a tick between "m" and "odeling", and a tick at the end of the "information." line;
- p.15: three small dots under the table.

---

## Chapter 1: Introduction

### D1. Definition of object-centric processes (p.1, `introduction.tex:6`) ✅ applied 2026-11-24
![p1](deleoni_annotations_ch1_2/thesis_p01.png)

**Annotation.**
- He strikes through "follow a different paradigm[:] rather than being executed in isolation, a
  process instance interacts with other instances of the same or different processes [2]".
- An arrow points to his replacement, written above the chapter title:
  > "a process delineates as a collection of objects with independent flows that synchronize and
  > exchange data at defined points. The same object can be connected to several other objects."

**Interpretation.** He wants the object-centric process defined by its objects and their
synchronisation points, not by "instances interacting with other instances".

**Proposal.** Replace the sentence "Object-centric processes, on the other hand, … \cite{galanti2023a}."
with:
> Object-centric processes, on the other hand, can be delineated as a collection of objects with
> independent flows that synchronize and exchange data at defined points, where the same object can be
> connected to several other objects \cite{galanti2023a}.

- The next sentence ("This paradigm aligns more closely…") still follows naturally.
- Check that `galanti2023a` supports the new definition. If it does not, cite `vanderaalst2019`, the
  OCPM paper already in the bib.

**Dependencies.** G: the sentence at l.7 that follows also needs the OCEL/process fix.

**Applied 2026-11-24.**
- **Wording:** the proposed sentence was applied as written.
- **Citation:** `galanti2023a` (Galanti, de Leoni et al., "Object-centric process predictive
  analytics") is kept.
- **Consequential edit:** in the next sentence, "This paradigm aligns…" became "This view aligns…",
  because "paradigm" no longer has an antecedent.
- **Not applied:** the optional G distinction sentence is left for G.
- **Build:** clean, 121 pp, 0 errors, no undefined references.

### D2. The GNN paragraph undermines the thesis (p.2, `introduction.tex:11`) ✅ applied 2026-11-24
![p2](deleoni_annotations_ch1_2/thesis_p02.png)

**Annotation.** The whole paragraph "Recent research has shown success … real operational
consequences." is highlighted in orange, with this note:
> "This part suggests that the use of GNN is not really necessary, invalidating your work. The native
> use of graphs enable*[s]* explanations in terms of concepts (object-related nodes and connecting
> edges) that process stakeholders understand, in comparison with explanations based on features from
> technical encodings of graphs to vectors. (THIS NEEDS TO BE SAID AFTER DISCUSSING THE IMPORTANCE OF
> XAI)"

**Interpretation.** Two problems:
- **Accuracy is the wrong motivation.** The paragraph motivates GNNs by accuracy and then lists
  inconclusive or negative accuracy results, so it argues against the thesis's own choice.
- **The real motivation is missing.** Explanations over a native graph are expressed in process
  concepts, objects and their relations, rather than in columns of a vectorised encoding. That
  argument has to come *after* the XAI paragraph (l.14), because it depends on why explanations
  matter.

**Proposal.**
1. **Shorten l.11** to the facts, without arguing for or against GNNs on accuracy:
   > Recent research has applied graph-based encodings that respect the object-centric structure of
   > the process \cite{adams2022}, allowing GNNs to be used for prediction, and more recent works have
   > moved from homogeneous to heterogeneous graph structures \cite{smit2024}
   > \cite{deleonieVolpato}. In terms of accuracy alone the evidence is mixed: some works report a
   > noticeable improvement \cite{adams2022}, others match or under-perform traditional models
   > \cite{galantiDeleoni2024} \cite{smit2024}. Like their non-graph counterparts, GNNs offer limited
   > transparency …

   The last two sentences of l.11 stay as they are.
2. **Add a new paragraph after l.14** (the XAI and gap paragraph), before l.17:
   > This is where a graph-based model has an advantage that does not depend on accuracy. When the
   > model works on a native heterogeneous graph, its explanations can be expressed in terms of the
   > concepts stakeholders already reason with: the objects of the process (an order, an item, a
   > package), the events, and the relations between them. Explanations of a model trained on a
   > tabular or sequential encoding instead refer to engineered columns of a vector, which have no
   > direct counterpart in the process. The choice of a heterogeneous GNN in this thesis is therefore
   > motivated primarily by explainability.
3. **Align Preliminaries.** `preliminaries.tex:198` already makes this trade-off argument. Keep the
   two consistent, and consider citing the Introduction paragraph from there.

**Dependencies.** D3 and D5 edit the neighbouring paragraphs; apply D2, D3, D4 and D5 together. D9
gives the Related Works counterpart.

**Applied 2026-11-24.**
- **l.11, wording:** the original citations keep their original roles.
  - `smit2024` and `deleonieVolpato` support the mixed heterogeneous-vs-homogeneous result.
  - `adams2022` and `galantiDeleoni2024` support the mixed GNN-vs-traditional result.
- **l.11, bridge sentence:** "Accuracy alone therefore does not settle whether a graph-based model
  should be used; as argued below, the stronger case for it rests on explainability."
- **Placement of the new paragraph.** The l.14 paragraph was split after the Mehdiyev sentence, and the
  new "advantage that does not depend on accuracy" paragraph sits there. It comes after the XAI
  discussion, as he asked, and before the gap paragraph (D3), so "In order to address this issue"
  (l.17) still refers to the gap.
- **Preliminaries:** `preliminaries.tex:198` already makes the same trade-off argument and is
  consistent with the new paragraph, so it was left unchanged.
- **Build:** clean, 121 pp, 0 errors, no undefined references, 7 overfull boxes (unchanged).

### D3. "Additional research showed": which research? (p.2, `introduction.tex:14`) ✅ applied 2026-11-24

**Annotation.** "Additional research showed" is highlighted and an arrow leads to the margin:
> "Which? REF. MISSING?"

**Proposal.** Replace "Additional research showed that of the existing works focused on
explainability methods for object-centric processes none apply…" with:
> A review of the predictive monitoring literature on object-centric processes (Section~\ref{…§2.4.2})
> shows that, of the existing works \cite{adams2022} \cite{galanti2023a} \cite{smit2024}
> \cite{deleonieVolpato} \cite{gherissi2026}, only two include an explainability component, and
> none apply explainability techniques to object-centric processes encoded as heterogeneous graphs,
> …

This matches the claim at `related_works.tex:80`.

**Applied 2026-11-24.**
- **Wording:** applied as proposed. The sentence now opens its own paragraph, followed by the existing
  "A possible reason for this research gap…" text.
- **New label:** `\label{sec:rw_xai_ppm}` was added to §2.4.2 (`related_works.tex:78`) for the
  cross-reference.

### D4. "raw features": what is that? (p.2, `introduction.tex:17`) ✅ applied 2026-11-24

**Annotation.** "raw features" is highlighted in green:
> "← WHAT'S THAT?"

**Proposal.** The term is undefined at this point. It appears twice in l.17 (the question list, and
"which raw features drive the important elements"). Change both:
- "which raw features drive them" → "which attributes of those elements (for example an order's price
  or an item's weight) drive them";
- "which raw features drive the important elements previously highlighted" → "which node features,
  i.e. the attributes of the events and objects, drive the important elements previously
  highlighted".

**Related change.** For consistency, also change `preliminaries.tex:227` "projects the raw features of
every node type" → "projects the input features of every node type".

**Applied 2026-11-24.**
- **First occurrence:** "which attributes of those elements (for example, the price of an item) drive
  them". The example is shortened to price only.
- **Second occurrence:** applied as proposed.
- **Preliminaries:** `preliminaries.tex:227` now reads "input features".
- **Check:** "raw feature" no longer appears in any chapter.

### D5. LOO aggregates over instances, counterfactuals don't (p.2, `introduction.tex:17`) ✅ applied 2026-11-24

**Annotation.** An orange bracket runs along the whole of l.17, with this note in the left and bottom
margin:
> "I miss a discussion that LOO can aggregate multiple instances while counterfactuals, potentially
> more explanatory, cannot be easily integrated without losing comprehensibility."

**Interpretation.**
- **What is missing.** The framework description lists the four components but never says why both
  factual and counterfactual components are needed.
- **The argument he wants.** Perturbation explanations can be aggregated over many process instances
  (the global view). Counterfactuals are instance-specific: richer for one instance, but they cannot
  be merged across instances without becoming unreadable.

**Proposal.** Insert after the counterfactual sentence ("Third, a counterfactual explanation …
associated with a different prediction."):
> The two kinds of explanation are complementary. Counterfactuals can be the more explanatory of the
> two for a single process instance, since they show a concrete alternative execution, but they do
> not aggregate: integrating the counterfactuals of many instances into a single view would quickly
> lose comprehensibility. Perturbation-based importances, on the other hand, are additive quantities
> that can be pooled across many instances and prefixes, which is what allows the framework to offer
> a global view of the elements a model relies on (Section~\ref{…global results}).

**Dependencies.** Echo this argument in D15 (Related Works, "why LOO").

**Applied 2026-11-24.**
- **Placement:** inserted in `introduction.tex:17` between the counterfactual sentence and "And,
  finally, a set of fidelity metrics…".
- **Wording:** "perturbation-based importances" is made concrete as "obtained through Leave-One-Out and
  Shapley Values", since the global view pools the Shapley values of LOO-identified elements.
- **Cross-reference:** points to `\ref{sec:results_global_allprefix}` (Results §5.2.1, the global view
  over all prefixes).
- **Build:** clean, 121 pp, 0 errors, no undefined references, 7 overfull boxes.
- **Still open:** D15 should repeat this argument in Related Works.

---

## Chapter 2: Related Works

### D6. Case-centric PPM work is missing (p.7 top, §2.2, `related_works.tex:22–23`) ✅ applied 2026-11-24
![p7](deleoni_annotations_ch1_2/thesis_p07.png)

**Annotation.** Written at the top of the page, above the struck 2.2.1 heading:
> "SOME WORK ON PPM FOR CASE-CENTRIC?"

**Interpretation.**
- **What is missing.** §2.2 jumps straight to object-centric PPM, and the case-centric PPM literature
  is never surveyed.
- **Where it should go.** It is needed as the baseline against which object-centric PPM is
  introduced.
- **What already exists.** It is currently touched only indirectly, in §2.4.2, and only for
  explainability.

**Proposal.** Restructure §2.2 into one flowing section (see D7) that opens with a short paragraph on
case-centric PPM:
- Its typical prediction targets: remaining time, outcome, next activity.
- The progression from feature-based or tabular models to sequential deep models such as LSTMs. Part
  of this already exists in the 2.2.1 text at l.27–28 and can be moved up.
- Cite `deleoni2016`, which is already in the bib and is a general case-centric predictive and
  correlation framework.

**Decision needed (user).** Add 2–3 standard case-centric PPM references:
- Tax et al. 2017, LSTM next-event and remaining time;
- Teinemaa et al. 2019, outcome-oriented benchmark;
- Verenich et al. 2019, remaining-time benchmark.

These are new `references.bib` entries and have not been verified yet.

**Dependencies.** D7 and D11 edit the same section; apply all three together.

**Applied 2026-11-24.**
- **Placement:** a new case-centric PPM paragraph opens the merged §2.2 body, right after the §2.2
  definition paragraph.
- **Content:**
  - prefix-based prediction of next activity, outcome and remaining time, cited to `mehdiyev2025`;
  - de Leoni et al.'s tabular feature-extraction framework, cited to `deleoni2016`, with the
    control-flow, data, resource and time perspectives;
  - LSTM-based predictors, cited to `weinzierl2020` and `wickramanayake2022`.
- **Citations:** only references already in the bib were used. The optional new references (Tax 2017,
  Teinemaa 2019, Verenich 2019) were **not** added and remain the user's call.
- **Flow:** the existing tabular → sequential (LSTM) text follows directly and continues the story.
- **Not done:** D11 (moving the object-centric PPM works sentence here) and the G fix of the l.23
  definition, as neither was requested.

### D7. A 2.2.1 without a 2.2.2 (p.7, `related_works.tex:25`) ✅ applied 2026-11-24

**Annotation.** The heading "2.2.1 From tabular to object-centric encodings" is struck through, with
this note:
> "CAN'T HAVE A 2.2.1 WITHOUT 2.2.2. JUST GROUP"

**Proposal.** Delete `\subsection{From tabular to object-centric encodings}` (l.25) and keep its text
as the body of §2.2.

The resulting §2.2 order:
1. definition of PPM of object-centric processes (l.23, rewritten per G);
2. case-centric PPM (D6);
3. tabular → sequential → flattened-OCEL → graph encodings (current l.26–35);
4. object-centric PPM models (moved sentence from D11).

**Check.** Nothing refers to the removed subsection: grep for a `\label` after l.25 and for
`\ref`s to it.

**Applied 2026-11-24.**
- The `\subsection{From tabular to object-centric encodings}` line is removed, and its text is now part
  of §2.2.
- The subsection had no label or `\ref`, so no reference broke.
- **Build:** clean, 121 pp, 0 errors, no undefined references, 7 overfull boxes.

### D8. Missing comma (p.7, `related_works.tex:34`) ✅ applied 2026-11-24

**Annotation.** A comma is inserted after "quality".

**Proposal.** "To combat this loss in feature quality, Adams et al. proposed …"

**Applied 2026-11-24.** Comma added.

### D9. Untyped nodes and edges also impoverish explanations (p.8, `related_works.tex:48`) ✅ applied 2026-11-24
![p8](deleoni_annotations_ch1_2/thesis_p08.png)

**Annotation.** In the margin, after "…between objects of different types and their associated
events.":
> "The lack of an explicit typing of nodes and *[edges]* also reduces richness of the explanations,
> which can't be based on these types."

The word read as *[edges]* looks like "ones".

**Proposal.** Append to the end of the first paragraph of §2.3.1:
> The lack of an explicit typing of nodes and edges also reduces the richness of the explanations
> that can be obtained from such a model, since they cannot be expressed in terms of these types,
> e.g. which *kind* of object or relation drove a prediction.

**Dependencies.** This is the Related Works counterpart of D2's argument.

**Applied 2026-11-24.** Appended as proposed to the end of the first paragraph of §2.3.1. *Kind* is not italicised.

### D10. Tie information loss to explanations, not prediction quality (p.8, `related_works.tex:50`) ✅ applied 2026-11-24

**Annotation.** "information loss and less precise predictions," is highlighted, with an arrow to:
> "link info loss to explanations as linking to prediction quality is more debatable (and not supported
> here by refs.)"

**Proposal.** Replace the end of l.50, "…require aggregating across multiple objects, leading to
information loss and less precise predictions, especially when there is significant variability.",
with:
> …require aggregating across multiple objects. This leads to information loss, especially when there
> is significant variability: once aggregated, an attribute can no longer be attributed to the
> individual object it belongs to, so an explanation of the model's prediction cannot refer to that
> object either.

The unsupported "less precise predictions" is dropped. The next subsection (§2.3.2, "In order to
address this loss of information…") still follows.

**Applied 2026-11-24.** Applied as proposed.

### D11. Object-centric PPM works belong in §2.2 (p.10, `related_works.tex:80`) ✅ applied 2026-11-24
![p10](deleoni_annotations_ch1_2/thesis_p10.png)

**Annotation.** This passage is highlighted:
> "On the other hand, works such as Adams et al. [3], Gherissi et al. [27], Smit et al. [4] and de
> Leoni & Volpato [5] focus on the use of graph-based encodings and GNNs for generating predictions on
> object-centric processes while Galanti et al. [2] generated predictions through the use of tabular
> encoding."

The note reads:
> "This should be in Sect. 2.2"

**Proposal.**
- **Move** the highlighted sentence to the end of §2.2, as the "object-centric PPM models" paragraph
  of the restructure in D7. Expand it slightly, one clause per work stating its encoding and model,
  so that §2.2 surveys the predictors themselves.
- **In §2.4.2**, replace it with a back-reference that keeps the explainability point:
  > Of the object-centric predictive monitoring works reviewed in Section~\ref{…§2.2}, only Adams et
  > al. and Galanti et al. offer a preliminary explainability component, …

  The rest of the current sentence stays unchanged.
- **Wording:** "generating predictions on object-centric processes" is already correct under G and can
  stay.

**Applied 2026-11-24.**
- **New label:** `\label{sec:rw_ocppm}` was added to §2.2.
- **Moved sentence:** it is now the closing paragraph of §2.2:
  > Several works have since generated predictions on object-centric processes through graph-based
  > encodings and GNNs, such as Adams et al., Gherissi et al., Smit et al. and de Leoni & Volpato,
  > while Galanti et al. generated predictions through the flattened tabular encoding described above.
- **Not expanded.** The one-clause-per-work expansion was deliberately not done: it would add
  per-paper claims (on Gherissi et al. in particular) that have not been checked against the papers.
- **§2.4.2:** now reads "Of the object-centric predictive monitoring works reviewed in
  Section~\ref{sec:rw_ocppm}, on the other hand, only Adams et al. and Galanti et al. offer…". The
  rest is unchanged; "the remaining three" and "none of the five" still match the five works named in
  §2.2.
- **Build:** clean, 121 pp, 0 errors, no undefined references, 7 overfull boxes.

**Dependencies.** D6 and D7.

### D12. Table 2.1 caption and the "Template" role (p.15, `related_works.tex:149`, `:163`) ✅ applied 2026-11-24
![p15](deleoni_annotations_ch1_2/thesis_p15.png)

**Annotation.** Written after the caption:
> "The bold is the *[one used]* as explanation fund*[a]*tional method in this thesis"

- The words read as "one used" look like "uost os". The intended meaning is clear.
- A long vertical stroke runs from this note down through the Role column and ends at the bold Zhai
  et al. row. I read it as a leader line from the note to the "Template" cell, not as deleting the
  column.

**Proposal.**
- **Caption:** append "The row in bold is the method used as the foundation of this thesis's
  explanation framework."
- **Role cell (l.163):** `\textbf{Template}` → `\textbf{Foundation}`. This matches D13/D14.
- **Decision needed (user).** If the stroke was in fact meant to delete the Role column, the caption's
  "Role: …" sentence goes as well. I recommend keeping the column: it is the only place the
  rejected/comparison status of each method is summarised.

**Applied 2026-11-24.** The user decided that the vertical stroke means **the Role column must be
removed**.
- **Table 2.1:**
  - the Role column and its header are deleted, leaving six columns;
  - the caption's "Role: …" sentence is replaced by "Each method is discussed in
    Section~\ref{sec:rw_hetero_xai} and the sections before it. The highlighted row, in bold, is the
    method used as the foundation of this thesis's explanation framework."
- **Lead-in text:** the sentence before the table no longer says the table shows "how each was
  ultimately treated in this project".
- **Zhai et al. row:**
  - every cell is highlighted: grey row shading via `\rowcolor{tablehighlight}`, plus bold.
  - Text cells use a local `\hlb{}` macro (fontspec `FakeBold=2`), and symbols use `\pmb`.
- **Font limitation found.** The installed EB Garamond has **no bold face**: only Regular, Italic and
  SC are present. So `\textbf` renders as regular weight in the body font throughout the thesis (log:
  "Font shape `TU/EBGaramond(..)/b/n' undefined"). This is why FakeBold plus shading was used.
- **Preamble:** `Dissertate.cls` gains `\usepackage{colortbl}` and
  `\definecolor{tablehighlight}{gray}{0.88}` after `booktabs`.
- **Build:** clean, 121 pp, 0 errors, no undefined references, 7 overfull boxes. Checked visually on
  the render of p.15.

### D13. Heading "Methodological template" → "Choice of methods" (p.15, `related_works.tex:140`) ✅ applied 2026-11-24

**Annotation.** "Methodological template" is struck through and replaced by:
> "CHOICE OF METHODS"

**Proposal.** `\subsubsection{Choice of methods}`. Check that no `\ref` targets the heading text; it
has no label.

**Applied 2026-11-24.** The heading is renamed, and `\label{sec:rw_choice}` is added so that D15's back-reference can point to it.

### D14. "template" → "explanation foundational method" (p.15, `related_works.tex:141`) ✅ applied 2026-11-24

**Annotation.** The final word "template" in "…was chosen as this thesis's template." is struck
through, and an arrow from the left margin reads:
> "explanation fundational method"

**Proposal.**
- "…was chosen as this thesis's template." → "…was chosen as the foundational explanation method of
  this thesis."
- Earlier in the same paragraph, "make it the closest existing template for this thesis's needs" →
  "make it the closest existing foundation for this thesis's needs". This removes "template" from the
  subsection entirely.
- Checked by grep on 2026-11-24: "template" appears only at `related_works.tex:140`, `:141` and
  `:163`. No other chapter uses it.

**Applied 2026-11-24.**
- "closest existing template" → "closest existing foundation";
- "chosen as this thesis's template" → "chosen as the foundational explanation method of this thesis".

"template" no longer appears in any chapter. The table cell went with the Role column in D12.

### D15. Why LOO? (p.15, after `related_works.tex:141`) ✅ applied 2026-11-24

**Annotation.** Below the paragraph:
> "This discussion and the table is nice but misses the motivation why LOO?"

**Interpretation.**
- **What the subsection says.** It explains why Zhai et al. is the foundation.
- **What it leaves out.** It never says why the perturbation component is LOO + Shapley rather than
  Zhai's ablation or GNNExplainer.
- **Where the reasoning sits now.** It exists, but is scattered:
  - l.101–102 (GNNExplainer's PyG limitation; LOO as a cost-efficient identifier);
  - l.136 ("the ablation analysis, … was replaced by … exhaustive LOO … and Shapley Values").

**Proposal.** Add a paragraph at the end of "Choice of methods" and shorten l.136 so it does not
repeat it:
> Zhai et al.'s ablation analysis is a global, feature-level technique, whereas a process stakeholder
> needs to know which events and objects of *their* process instance drove its prediction. For this
> reason the perturbation component replaces it with Leave-One-Out (LOO) analysis \cite{limonroejurafsky2017}
> combined with Shapley Values \cite{castro2009}. LOO was preferred for four reasons. First, it is
> model-agnostic and works directly on the heterogeneous graph: a node or edge of any type is masked
> and the trained model is simply re-run, with no retraining and no learned mask, which side-steps
> the limitation of the available GNNExplainer implementation on heterogeneous edges (Section~\ref{…}).
> Second, it costs a single forward pass per element, so it can be run exhaustively and used to
> pre-select the elements passed to the (sampled, and much more expensive) Shapley estimation. Third,
> its results are expressed directly in the units of the KPI and in terms of the process's own events
> and objects. Fourth, unlike counterfactuals, perturbation importances are additive and can be pooled
> over many process instances, giving the global view discussed in Section~\ref{…}. LOO is then
> validated against GNNExplainer at equal explanation size in Chapter~\ref{chp:results}, where it
> achieves a significantly higher characterization score on all three KPIs tested.

**Checks before applying.**
- **Forward reference to Results.** The last sentence refers ahead to Results (Fig 5.8: PayOrder 0.837
  vs 0.789, Depart 0.926 vs 0.898, LoadToVehicle 0.732 vs 0.566). Keep it only if forward references
  to results are acceptable in Related Works; otherwise move it to Models.
- **Accuracy of the reasons.** Reasons one and two must stay consistent with l.101–102 as currently
  worded.

**Dependencies.** D5 makes the same aggregation argument; D13/D14 rename the subsection this paragraph
goes into.

**Applied 2026-11-24.**
- **Placement:** the paragraph is added as proposed, as the second paragraph of "Choice of methods".
- **Back-references:**
  - GNNExplainer's limitation → `\ref{sec:rw_pert_exp}`;
  - global view → `\ref{sec:results_global_allprefix}`;
  - validation → `\ref{chp:results}` and `\ref{fig:loo_comparison}`.
- **Forward reference to Results:** kept. §2.4.3.1 (the GNNExplainer passage) already cites
  Fig.~\ref{fig:loo_comparison}, so a Results figure was already referenced from Related Works.
- **Wording tweak:** "For this reason the perturbation-based component of this thesis replaces it" was
  shortened to "For this reason, this thesis replaces it", which removes a new overfull line.
- **Duplicate reasoning:** the duplicate at the earlier "Given this difference…" sentence (in
  §2.4.3.6) now ends with "(the motivation for this choice is given in Section~\ref{sec:rw_choice})"
  instead of being cut.
- **Build:** clean, 121 pp, 0 errors, no undefined references, 7 overfull boxes (unchanged).

---

## G. General comment: monitoring object-centric *processes*, not OCELs ✅ applied 2026-11-24

**Comment (verbatim).**
> "I think that you should pay attention to the fact that your thesis is about predictive monitoring
> of object centric processes and it's NOT about monitoring of OCELs. You don't monitor the logs, but
> you use OCELs to train your model to monitor running object-centric process instances. Ensure that
> this distinction is clear throughout the manuscript."

**Rule for the sweep.**
- **"OCEL" / "object-centric event log"** names *historical data only*: what the model is trained on
  and what the graph encoding is built from.
- **"object-centric process" / "process instance" / "execution"** names *what is monitored and
  predicted*.
- **Standard replacements:**
  - "PPM on/for OCELs" → "PPM of object-centric processes";
  - "predictions on OCELs" → "predictions for running object-centric process instances, learned from
    OCELs";
  - "applied to OCELs" (of a model) → "trained on OCELs".
- The thesis title, "Explainable Predictive Monitoring for Object-Centric Processes", already follows
  the rule.

**Inventory.** These come from grepping `OCEL|object-centric event (log|data)` over `chapters/*.tex`
and `frontmatter/abstract.tex`.

**To change**

| Where | Current | Proposed |
|---|---|---|
| `abstract.tex:2` | "…on currently active processes by analyzing the information found in object-centric event logs." | "…on currently running process instances, using models learned from historical object-centric event logs." (borderline, but the abstract sets the framing) |
| `abstract.tex:4` | "…for use with predictive process monitoring on object-centric event logs." | "…for use with predictive monitoring of object-centric processes." |
| `introduction.tex:7` | "Contemporary predictive process monitoring research has begun focusing on performing their predictions by using Object-centric Event Logs (OCELs)." | "Contemporary predictive process monitoring research has begun training its models on Object-centric Event Logs (OCELs), in order to predict the behaviour of running object-centric processes." |
| `introduction.tex:9` (×2) | "…cannot be directly applied to object-centric event data." / "…can successfully be applied to OCELs, they require…" | "…cannot be directly applied to object-centric processes." / "…can successfully be trained on OCELs, they require…" |
| `introduction.tex:23` | "…related works on predictive process monitoring on object-centric event logs…" | "…related works on predictive monitoring of object-centric processes…" |
| `related_works.tex:6` (×2) | "…early approaches using flattened Object-Centric Event Logs (OCELs)…" / "…explainability analysis on heterogeneous predictive process monitoring for OCELs." | First: "…early approaches, which flattened Object-Centric Event Logs (OCELs) before training…" (acceptable once reworded). Second: "…explainability analysis for heterogeneous predictive monitoring of object-centric processes." |
| `related_works.tex:23` **(key)** | "Predictive process monitoring (PPM) on object-centric event logs (OCELs) refers to a process that monitors the running instances of a given object-centric process…" | "Predictive monitoring of object-centric processes refers to monitoring the running instances of an object-centric process and providing predictions on key performance indicators (KPIs). The predictive models are trained on historical executions of the process, recorded in object-centric event logs (OCELs)." |
| `related_works.tex:31` | "In order to apply traditional process enhancement techniques on OCELs initial implementations flattened the OCELs…" | "In order to apply traditional techniques to object-centric processes, initial implementations flattened their OCELs…" |
| `preliminaries.tex:184` | "The prediction problem on Object-Centric Event Logs can be formulated as…" | "The prediction problem for a running object-centric process instance can be formulated as… (the model being learned from the executions recorded in $L$)" |
| `preliminaries.tex:189` | "…the native object-centric presentation of OCELs can be maintained and used to obtain predictions." | "…the native object-centric structure recorded in OCELs can be maintained, both when training the model and when encoding the running instances whose outcome is predicted." |
| `preliminaries.tex:198` | "…GNNs for predictive process monitoring tasks using OCELs…" | "…GNNs for predictive monitoring of object-centric processes…" (also re-check this paragraph against D2) |
| `preliminaries.tex:235` | "…predictive process monitoring on object-centric event logs…" | "…predictive monitoring of object-centric processes…" |
| `conclusion.tex:6` | "…explainability applied to predictive process monitoring on object-centric event logs." | "…explainability applied to predictive monitoring of object-centric processes." |
| `conclusion.tex:24` | "…the predictive process monitoring model being applied to object-centric event logs." | "…a predictive monitoring model for object-centric processes, trained on object-centric event logs." |

**To keep** (correct data-level use: training data, encoding source, dataset description, OCEL
identifiers)
- **Abstract and Introduction:**
  - `abstract.tex:6` ("trained on three object-centric event logs");
  - `introduction.tex:19` ("three synthetic OCEL 2.0 datasets").
- **Related Works:**
  - `related_works.tex:20` (OCELs store information…);
  - `related_works.tex:33–34` (flattening the OCEL; graph structure of the OCEL);
  - `related_works.tex:43`, `:48` (graph encoding of the OCEL);
  - `related_works.tex:135`.
- **Preliminaries:** `preliminaries.tex:6`, `:55`, `:62`, `:90`, `:135`, `:166`, `:179` (formal
  definitions of the log).
- **Models and Results:**
  - `models.tex:11`, `:41`, `:66`, `:69`, `:100`, `:104` (datasets and the SQL extraction);
  - `results.tex:138` (OCEL identifier).

**Beyond word swaps.**
- Read the text once more for sentences that say the *model* or the *framework* explains or monitors
  "the log". The grep catches the noun, not every paraphrase. Search terms: "event log", "the
  dataset", "the data".
- Make the Introduction state the distinction once, explicitly. Suggested place: right after D1's new
  definition, with a sentence such as:
  > The executions of such processes are recorded in object-centric event logs (OCELs); in predictive
  > monitoring these logs are the historical data from which a model is learned, while the predictions
  > themselves concern the process instances that are still running.

**Aside (not his comment).** `abstract.tex:4` has the typo "cosists" → "consists".

**Applied 2026-11-24.** Every row in the "To change" table was applied as proposed, with the
deviations listed below.
- **Introduction, distinction sentence:**
  - l.7 now reads: "The executions of such processes are recorded in Object-centric Event Logs (OCELs),
    which represent process flows … \cite{galanti2023a}. Contemporary predictive process monitoring
    research has begun using OCELs as the historical data from which its models are learned: the logs
    themselves are not what is monitored, but the source from which a model learns to predict the
    behaviour of the object-centric process instances that are still running."
  - This replaces the old opening sentence of l.7 and states the distinction right after D1's
    definition.
- **§2.2 definition** (`related_works.tex:24`):
  > Predictive monitoring of object-centric processes refers to monitoring the running instances of an
  > object-centric process and providing predictions on key performance indicators (KPIs). The
  > predictive models used for this purpose are trained on historical executions of the process,
  > recorded in OCELs: the logs are the source of the training data, while the predictions concern the
  > instances that are still running.
- **Preliminaries:**
  - l.184: "The prediction problem for a running object-centric process execution can be formulated as…".
  - l.189: "…the native object-centric structure recorded in OCELs can be maintained, both when training
    the model and when encoding the running process executions whose KPI is predicted."
- **Conclusion:** l.24 now reads "…insights into predictive monitoring models for object-centric
  processes, trained on object-centric event logs."
- **Found on re-scan, not in the original inventory:** the definition titles.
  - Def. 10 "Prediction Problem on Object-Centric Event Logs" → "Prediction Problem for
    Object-Centric Processes".
  - For parallelism, Def. 3 "Prediction Problem on Single-ID Event Logs" → "Prediction Problem for
    Case-Centric Processes".
  - The labels are unchanged, so no `\ref` broke.
- **Aside applied:** the abstract typo "cosists" → "consists".
- **Verification:**
  - **Re-scan:** a scan of every OCEL / object-centric event log mention in `chapters/*.tex` and
    `abstract.tex` finds no remaining "PPM / monitoring / prediction problem on|for|using OCELs"
    phrasing. The remaining hits are all data-level uses from the "keep" list.
  - **Build:** clean, 121 pp, 0 errors, no undefined references, 6 overfull boxes (down from 7).
- **Backups:** the pre-G copies of the five edited files are in the session scratchpad, `pre_G/`.

---

## Suggested order of application
1. **§2.2 restructure:** D7, D6 and D11 together, plus the G fix of l.23, since they all rewrite the
   same section.
2. **Introduction rework:** D1 (+ the G distinction sentence), D2, D3, D4 and D5, plus the G fixes at
   l.7, l.9 and l.23.
3. **Local edits in Related Works:** D8, D9, D10, D12, D13 and D14.
4. **D15 paragraph:** after D13/D14, so it lands in the renamed subsection; shorten l.136 at the
   same time.
5. **G sweep** of the remaining chapters (abstract, Preliminaries, Conclusion). Then rebuild with
   `latexmk -xelatex` and check for undefined references (the new `\ref`s in D3, D5, D11 and D15) and
   the page count.

**Open decisions for the user:**
- D6: whether to add new case-centric PPM references to the bib.
- D12: keep the Role column (recommended) or delete it.
- D15: whether a forward reference to Results is acceptable in Related Works.
