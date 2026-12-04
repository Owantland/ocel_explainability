# Conclusion revision proposal (2026-11-27)

**Why.** de Leoni suggests rewriting the Conclusion because of his remarks on the Introduction:
- round C: D1–D5 and G;
- round D: R14 (three components plus an evaluation), S, and the terminology sweeps.

The intro now argues that a heterogeneous GNN is chosen for its explanations rather than its accuracy,
poses four stakeholder questions, explains why factual and counterfactual explanations are
complementary, and states a research gap. The current Conclusion (`chapters/conclusion.tex`, 7
paragraphs, ~1500 words) received only terminology fixes. It closes none of these threads, and it
doesn't reflect what later revisions added to Results.

**Scope (user decision).** Restructure at a similar length. Proposal first; nothing is applied until
the user picks items.

**Markers:** ✗ open, ✅ applied.

## Identified changes

| ID | Gap | Intro / source it mirrors | Proposed change | |
|---|---|---|---|---|
| C1 | The intro's central claim is not closed: the GNN is chosen because its explanations can be stated in process terms. The Conclusion only calls lower accuracy "an accepted trade-off". | intro l.11, l.16 (D2) | ¶1 restates the claim; ¶8 answers it (explanations in terms of events, objects, relations). | ✅ |
| C2 | The research gap is never closed. | intro l.18 (D3) | ¶1: "none of the works reviewed in Ch. 2 applies… this thesis proposed…" (same hedge as the intro: scoped to the reviewed literature, not "the first ever"). | ✅ |
| C3 | The findings are not organised by the intro's four stakeholder questions. | intro l.21 (R14 wording) | ¶3–¶4 answer the questions in order: elements → attributes → similar execution → trust. | ✅ |
| C4 | The global view appears only in passing; its results appear only as limitations. | intro l.21 (D5 complementarity) | ¶5: additivity lets LOO/Shapley be pooled where counterfactuals can't; flat and normalized agree; features stable, nodes not. | ✅ |
| C5 | FailedDelivery is framed only as a limitation, but the intro (l.25) presents it as something the framework exposed. | intro l.25; Results §6.2 "Checking a counter-intuitive explanation" | ¶5 presents it as a finding; the limitation stays in ¶6 in one sentence. | ✅ |
| C6 | The framework's own contributions (Ch. 4) are not named. | `framework.tex` | Named briefly inside the answers: masking instead of removal; LOO identifies and Shapley quantifies; retrieval of real executions instead of LORELEY-style generation; the adapted Zhai dissimilarity; the union graph. | ✅ |
| C7 | The metrics: R27 (they apply to factual explanations only) and #21 (LoadToVehicle's bimodality). | `results.tex:114`, metrics subsection | ¶4: "computed for every factual explanation"; adds the LoadToVehicle median 0.995 vs. 19/50 below 0.5. | ✅ |
| C8 | The predictive-results paragraph is long, while the intro now treats accuracy as secondary. | intro l.11, l.25 | ¶2 compressed. **Drops the unsupported last-event figure** (see the fact-check). | ✅ |
| C9 | The limitations are one ~450-word block mixing method, model and data issues. | — | ¶6 split into framework limitations (4, numbered in prose) and evaluation limitations (temporal splits, condensed). | ✅ |
| C10 | Consistency. | intro l.21; Ch.4 | The counterfactual is "lower (or, where desirable, higher)" (the current text says only "lower"); "factual / counterfactual process execution"; OCEL used only as training data (G); chapter refs via `\ref`; "three explanation components and an evaluation" (R14). | ✅ |
| C11 | The closing paragraph is generic. | intro l.11 (trust and adoption) | ¶8 returns to trust, with explanations stated in process terms. | ✅ |

## Fact-check of the numbers (current sources)

| Claim in the Conclusion | Source | Status |
|---|---|---|
| HGT 167.2 h vs. mean predictor 163.2 h, PayOrder, all prefixes | `results.tex:53` (167.2); Fig 6.6 table; `combined_baseline_comparison.csv` (163.23) | ✅ keep |
| **HGT 98.0 vs. mean 150.0 h on last-event prefixes** (current Conclusion l.9) | Not in the thesis body (last-event columns were dropped in the Nov results review). CSV: HGT 97.96, mean 149.99, **but k-dim GNN 95.72, which is better than the HGT** | ⚠ **drop.** It is unsupported in the text, and "clearly better" ignores k-dim. |
| On par with HomoGNN on 3 KPIs; better on LoadToVehicle and CargoPickup_IoT; k-dim trails on all 5 | `results.tex:82` | ✅ |
| CargoPickup_IoT std 101.6 → 25.7 h | `results.tex:83` | ✅ |
| Characterization 0.837 / 0.926 / 0.732 vs. 0.789 / 0.898 / 0.566, all significant | `results.tex:114` | ✅ |
| Median per-execution ρ 0.75–0.90 | `results.tex:123` | ✅ |
| LoadToVehicle median 0.995; 19/50 below 0.5 | `results.tex:114` (fix #21) | ✅ |
| Appendix characterization 0.11–1.00 | `appendix_examples.tex:237` (0.110), `:147` (1.000) | ✅ |
| Flat and normalized agree (5–10 of 10 labels shared, same sign) | `results.tex:238` | ✅ |
| Features stable (Jaccard 0.47–0.82), nodes not (0.05–0.36, low support) | `results.tex:264`, Table `tab:global_stability` | ✅ |
| FailedDelivery: model lowers the prediction; orders paid later (median 312 vs. 285 h) | `results.tex:266–292`, Table `tab:faileddelivery_check` | ✅ |

## Paragraph map (current → proposed)

| Current ¶ | Content | Destination |
|---|---|---|
| l.6 aim and framework | motivation, three components + evaluation | ¶1, rewritten around C1/C2 |
| l.9 datasets and predictive results | numbers, baselines | ¶2, compressed; the last-event claim dropped (C8) |
| l.12 explainability findings | LOO vs. GNNExplainer, ρ, redundancy, gradients, metrics | ¶3–¶4, reorganised by the four questions (C3, C6, C7) |
| l.15 counterfactual | retrieval, differences | ¶4 (question 3) |
| l.18 trade-off + limitations | accuracy caveat; heterogeneous XAI; Shapley cost; FailedDelivery; running counts; node-ranking stability; temporal splits | caveat → ¶2; FailedDelivery → ¶5 (finding) + ¶6 (limitation); stability → ¶5; the rest → ¶6 |
| l.21 future work | process-level, support bars, log checks, HTGExplainer/DGL | ¶7, **unchanged** |
| l.24 closing | summary | ¶8, rewritten (C11) |

## Full proposed text (`chapters/conclusion.tex`)

```latex
%!TEX root = ../dissertation.tex

\chapter{Conclusion}
\label{chp:conclusion}

This thesis set out to make predictive monitoring of object-centric processes explainable. Process stakeholders are unlikely to act on predictions they cannot understand or trust, and the graph neural networks increasingly used to predict the behaviour of running object-centric process instances offer little transparency about how those predictions are computed. The thesis argued that the case for a heterogeneous graph model rests less on accuracy, where the evidence is mixed, than on explainability: when every object type has its own node type, explanations can be stated in terms of the events, objects and relations that stakeholders already reason with, rather than in terms of a technical vector encoding of the process. Since none of the works reviewed in Chapter~\ref{chp:relatedWorks} applies explainability techniques to object-centric processes encoded as heterogeneous graphs, this thesis proposed an explainability framework for that setting (Chapter~\ref{chp:framework}), made up of three explanation components and an evaluation of the explanations they provide.


The framework was tested on five remaining-time KPIs drawn from three simulated OCEL 2.0 event logs, which served as the historical data on which the models were trained: two KPIs each for Order Management and Logistics, and one for an IoT-enhanced cargo pickup process (CargoPickup\_IoT). One heterogeneous graph transformer was trained per KPI. Its accuracy reflects the mixed picture of the literature: it is statistically indistinguishable from a homogeneous GNN on three KPIs and better on LoadToVehicle and CargoPickup\_IoT, while Smit et al.'s k-dimensional GNN \cite{smit2024} trails it on all five. On PayOrder, however, no graph model improves on predicting the training mean over all prefixes (167.2 hours for the heterogeneous model against 163.2 hours for the mean predictor), and CargoPickup\_IoT's much lower absolute error mostly reflects the narrower spread of its test-split targets rather than a better fit. The models are therefore not shown to outperform the state of the art (Section~\ref{sec:results_baselines}). Given the explanatory aim of the thesis this is an accepted trade-off, but it qualifies what the explanations show, in particular for PayOrder: they describe what a model whose overall error is no lower than a constant predictor's responds to, not what drives the process.


The introduction framed the framework around four questions a stakeholder might ask, and the experiments of Chapter~\ref{chp:results} and Appendix~\ref{app:examples} answer each of them. Which elements of a running execution matter is answered by the perturbation-based component, in which exhaustive Leave-One-Out analysis identifies the most important nodes and arcs and Shapley Values quantify their impact in hours. Nodes are masked rather than removed, so that every explanation refers to a graph that can actually occur. At equal explanation size, the elements selected by LOO have a significantly larger effect on the prediction than those selected by GNNExplainer on all three KPIs tested (characterization 0.837, 0.926 and 0.732 against 0.789, 0.898 and 0.566), and LOO's ranking agrees well with the Shapley Values' (median per-execution Spearman's $\rho$ between 0.75 and 0.90). LOO does, however, understate the impact of redundant elements, whose information is also carried by other elements, which is why it is used only to select the elements that Shapley Values then quantify. Which attributes of those elements drive the prediction is answered by the gradient-based component: Gradient $\cdot$ Input and Integrated Gradients identify the most influential features, whose impact is again quantified with Shapley Values. The two gradient methods agree with the Shapley Values on the larger feature effects, but not always on the small ones.


How a similar execution with a different prediction differs is answered by the counterfactual component. It retrieves the most similar real execution in the test set whose prediction is lower (or, where desirable, higher) than the factual one, rather than generating a synthetic input as LORELEY does \cite{huang2022}. Similarity is measured with an adaptation of Zhai et al.'s subgraph dissimilarity \cite{zhai2025} to heterogeneous process executions, and the factual and counterfactual process executions are shown as a single union graph together with the breakdown of their dissimilarity. The counterfactual shows how a similar execution differs; the factual explanations show which of those differences the model responds to. Finally, how far an explanation can be trusted is answered by the evaluation: fidelity and sparsity metrics are computed for every factual explanation and shown alongside it. They vary widely between executions (characterization from 0.11 to 1.00 in Appendix~\ref{app:examples}), and a KPI's mean can hide a split between faithful and unfaithful explanations: LoadToVehicle's median characterization is 0.995, although 19 of its 50 explanations score below 0.5. This variation is why the metrics are shown with every explanation rather than reported once per model.


Unlike counterfactuals, the perturbation-based importances are additive, so they can also be pooled into a global view over all prefixes of a sample of executions. The flat and duration-normalized variants of this view largely agree, and feature-level rankings are stable across disjoint samples, whereas node-level rankings are not, because many top-ranked nodes are object instances that occur in only a few executions (Table~\ref{tab:global_stability}). The global view also showed what explanations can reveal beyond describing a model. In Order Management, the model lowers its prediction of the time until payment when a failed delivery is present, treating the event as a marker of a late stage, whereas in the event log orders with a failed delivery are in fact paid later (Table~\ref{tab:faileddelivery_check}). The explanation was faithful to the model, but the association it exposed is not a property of the process, and only checking it against the log could tell the two apart.


The framework has several limitations. First, few explainability methods support heterogeneous models: HGExplainer \cite{mika2023} has no open-source implementation and targets link prediction and recommendation rather than regression, while HTGExplainer \cite{li2023} is implemented in DGL, and an attempt to port it to PyTorch Geometric, the framework used in this thesis, was unsuccessful. Second, Shapley Values have a high computational cost, which limits their use as process executions grow in size and complexity, even with LOO restricting the elements they are computed for. Third, removing a single event node leaves the running activity counts stored in later event nodes untouched, so node-level explanations may understate how much the model relies on an event overall. Fourth, as the FailedDelivery case shows, the explanations describe associations learned by the model, and the framework does not itself test whether they hold in the process. The evaluation also has a limitation of its own: small chronological splits are sensitive to the particular window of time each one covers. PayOrder's validation targets are intrinsically less variable than its training targets, a pattern that could otherwise be mistaken for overfitting, and CargoPickup\_IoT's target standard deviation shrinks from 101.6 hours on the training split to 25.7 hours on the test split, because executions that start late in the simulated period have less time left to run. A validation scheme less sensitive to a single window, such as rolling-origin or k-fold temporal validation, could mitigate this.


The global view presented in this thesis aggregates explanations of execution-level predictions. Future work could extend the framework to explain process-level predictions, in the global predictive monitoring setting of de Leoni \& Volpato \cite{deleonieVolpato}. Two further extensions follow directly from the results. First, each bar of a global explanation could be shown together with its support (the number of executions in which the element occurs), since low-support elements are what make node-level rankings depend on the sample. Second, explanations could be paired with automatic checks against the event log, so that an association the model relies on, such as the FailedDelivery effect, is tested as a property of the process rather than left to the stakeholder. Similarly, a method seeking to use HTGExplainer could be constructed following a DGL-pipeline in order to validate its use on predictive process monitoring \cite{li2023}.


Ultimately, the proposed framework shows that predictions on running object-centric process instances, made by a heterogeneous graph model trained on object-centric event logs, can be explained in the terms of the process itself: which events, objects and relations a prediction responds to and by how much, how a similar real execution with a better prediction differs, and how far each explanation can be trusted. Explanations of this kind are a step towards the trust that stakeholders need before acting on such predictions.
```

**Length.** About 1,370 words, against 1,496 now.

**Consistency checks on the proposed text:**
- no "trace(s)", "depth", "query", "four-component" or "fourth component";
- OCEL appears only as training data ("event logs, which served as the historical data on which the
  models were trained"; "trained on object-centric event logs");
- all `\ref` labels exist: `chp:relatedWorks`, `chp:framework`, `chp:results`, `app:examples`,
  `sec:results_baselines`, `tab:global_stability`, `tab:faileddelivery_check`;
- all `\cite` keys exist in `references.bib`.

**Wording choices to confirm** (left as in the current text unless the user says otherwise):
- "simulated OCEL 2.0 event logs", whereas the intro says "synthetic OCEL 2.0 datasets";
- the HTGExplainer future-work sentence is kept verbatim, including "following a DGL-pipeline".

## Applied 2026-11-27
- The full proposed text replaced `chapters/conclusion.tex` verbatim (1,371 words; was 1,496).
- Build: 125 pp, 0 errors, 0 undefined refs or citations, 5 overfull boxes. The Conclusion runs from
  p.79 to p.81; render checked.
- Backup: `scratchpad/pre_conclusion/conclusion.tex`.

## Applying
After the user approves the whole text or picks C-items:
1. Back up `conclusion.tex` to the scratchpad.
2. Replace the text.
3. Run `latexmk -xelatex`. Expected: 0 errors, 0 undefined refs, 5 overfull boxes.
4. Mark the items ✅ here, and update memory.
