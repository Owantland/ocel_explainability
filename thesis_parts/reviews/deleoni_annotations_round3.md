# de Leoni annotations, round 3 (`files/annotated_thesis_3.pdf`, 2026-11-29)

**Source:**
- The 11-28 build, annotated in PDF Annotator 8 with flattened ink, so the file contains no
  annotation objects.
- Marked pages were found by detecting extra content streams that contain an image `Do`.
- **Only PDF pp. 95–97, the Conclusion (printed pp. 79–81), are marked.** Renders:
  `deleoni_annotations_round3/thesis_p79.png`, `…_p80.png`, `…_p81.png`.
- The annotated text matched `chapters/conclusion.tex` exactly, including the user's edits made after
  the C1–C11 rewrite.

**Markers:** ✗ open · ✅ applied.

## Summary

| ID | p. | Annotation (short) | Fix | |
|---|---|---|---|---|
| T1 | 79 | "STAY SHORT BECAUSE ACCURACY ISN'T THE FOCUS" + suggested paragraph | ¶2 replaced by a short accuracy-vs-explainability paragraph built on his sentences | ✅ |
| T2 | 79 | "You say something … in the last paragraph (in green) but should be earlier" | the closing paragraph's content fills his "because ___" in ¶2 | ✅ |
| T3 | 80 | "explain better: what do you mean 'activity counts stored in later event nodes'??" | the encoding is spelled out, with a reference to §5.1.4 | ✅ |
| T4 | 80 | comma | "…explanations, it does have…" | ✅ |
| T5 | 81 | the split-sensitivity limitation is about model training; "talk of the lack of a user evaluation. How do you know that stakeholders understand?" | split sentences removed; a no-user-evaluation limitation and a user study in future work added; claims of understanding toned down (T8) | ✅ |
| T6 | 81 | "Also, can one aggregate the counterfactual graphs?" | limitation (counterfactuals don't merge into one view) + future work (summarise their differences across executions) | ✅ |
| T7 | 81 | green closing paragraph: "This should be earlier (see my previous comment)" | the closing paragraph is deleted; the chapter ends with future work | ✅ |
| T8 | — | (unmarked; follows from T5) | "clear and understandable insights" → "insight"; "the stakeholder is able to understand" → "the framework shows" | ✅ |
| T9 | — | (unmarked; typos from later edits) | "adress this this" fixed; the duplicate "trained per KPI" sentence removed; "lower (or, where desirable, higher) predicted value" | ✅ |

## Transcriptions

**T1** (p.79, red, above the chapter title):
> "STAY SHORT BECAUSE ACCURACY ISN'T THE FOCUS: The explainability framework builds on heterogeneous
> graphs neural models where edges and nodes are typed. Compared with homogeneous graphs, the
> experiments on three OCELs and five KPIs do not show improved prediction accuracy. However, the
> explainability based on heterogeneous graphs are closer to the concepts that stakeholders understand
> because ___."

The whole of ¶2 is highlighted in orange, up to "…technical vector encoding of the process." at the
top of p.80.

**T2** (p.79, red, with an arrow into ¶2):
> "YOU SAY SOMETHING – I THINK – IN THE LAST PARAGRAPH (IN GREEN) BUT SHOULD BE EARLIER, AS I SUGGEST"

**T3** (p.80, orange). "leaves the running activity counts stored in later event nodes untouched" is
highlighted, with this note:
> "I understand this, but explain better here: what do you mean 'activity counts stored in later event
> nodes'??"

**T4** (p.80, red tick between "explanations" and "it"): a comma.

**T5** (p.81, red). The split-sensitivity sentences are highlighted, with this note:
> "I guess you refer to the model training and not to your explanation framework. The main focus of
> your work is on explaining, so improving the model training is of secondary importance. If you want
> to state some limitation you can certainly talk of the lack of a user evaluation. How do you know that
> stakeholders understand?"

**T6** (p.81, red):
> "Also, can one aggregate the counterfactual graphs?"

**T7** (p.81, green). The closing paragraph "Ultimately, …" is highlighted, with this note:
> "This should be earlier (see my previous comment)"

## Applied 2026-11-27/29 (`chapters/conclusion.tex`)

- **¶1 (T8, T9):** "To address this gap, this thesis proposes an explainability framework made up
  of three explanation components and an evaluation of the explanations they provide, meant to give
  stakeholders insight into the predictive model being used. By providing both factual and
  counterfactual explanations, the framework shows which specific elements in a stakeholder's input
  are driving the model's prediction, as well as how a similar execution with a lower (or, where
  desirable, higher) predicted value differs from theirs."
- **¶2 (T1, T2):**
  > The explainability framework builds on heterogeneous graph neural models, in which nodes and edges
  > are typed. Compared with a homogeneous graph model, the experiments on three OCELs and five KPIs do
  > not show a consistent improvement in prediction accuracy: the heterogeneous model is better on two
  > KPIs and statistically indistinguishable on the other three (Section 6.1.3). However, explanations
  > based on heterogeneous graphs are closer to the concepts that stakeholders reason with, because
  > they can be stated in terms of the process itself: which events, objects and relations a
  > prediction responds to and by how much, and how a similar real execution with a better prediction
  > differs.

  The dataset list, the per-KPI training detail, the PayOrder mean-predictor caveat and the
  CargoPickup_IoT scale caveat were dropped from the Conclusion. They remain in §5.1 and §6.1.
  "Better on two, indistinguishable on three" comes from `results.tex:82`.
- **¶3–¶5:** unchanged.
- **¶6, limitations (T3, T4, T5, T6):**
  - the comma after "explanations";
  - Shapley cost (kept);
  - **T3:** "the features of each event node include the number of events of each activity observed
    so far in the prefix (Section 5.1.4). Masking a single event node therefore leaves that event
    counted in the features of every later event node, so the model can still partly detect its
    presence, and node-level explanations may understate how much the model relies on the event
    overall." The source is the $c_a(i)$ term of the event encoding, `models.tex:94–96`.
  - model associations ≠ process (kept);
  - **T6:** "a counterfactual relates one factual execution to one specific alternative execution,
    so, unlike the additive perturbation-based importances, counterfactuals cannot be merged into a
    single view over many executions";
  - **T5:** "Finally, the framework has not been evaluated with process stakeholders: whether they
    understand the explanations, and whether the explanations help them act on a prediction, has not
    been tested."
  - The split-sensitivity sentences were removed; they remain in `results.tex:52`, `:83`.
- **¶7, future work:** "Three further extensions". Added:
  - **T6:** summarising counterfactual differences across executions (event and object types that
    differ, mean dissimilarity breakdowns), as a counterpart to the global view.
  - **T5:** "A user study with process stakeholders is also needed to assess whether the explanations
    are understood and support their decisions."
- **¶8 (T7):** the "Ultimately, …" paragraph is deleted; its content is now in ¶2.

**Follow-up (user request).** The PayOrder caveat is restored as one clause in ¶2: "…statistically
indistinguishable on the other three, and on PayOrder no graph model improves on predicting the
training mean (Section 6.1.3)." Build is clean (5 overfull). Backup: `scratchpad/pre_payorder_clause/`.

**Result.**
- 1,243 words, against 1,371.
- Build: 125 pp, 0 errors, 0 undefined refs or citations, 5 overfull boxes. Render checked
  (pp. 79–80).
- The sweeps (trace, depth, query, four-component, OCEL as the monitored object, "understandable",
  typos) are clean.
- Backup: `scratchpad/pre_round3/conclusion.tex`.
