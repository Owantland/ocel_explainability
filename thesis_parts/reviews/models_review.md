# Review — Chapter 4, Models

**File reviewed:** `thesis_parts/latex_template/chapters/models.tex`, the working copy as of 2026-11-12
(184 lines). Line numbers in the original findings refer to that file. **Nothing in the thesis was changed.**

> **Re-check, 2026-11-12 (second pass).** The chapter is now 203 lines. Every item was re-checked
> against the new text, the code at `f4dc3e3`, and a full `latexmk -xelatex` build of a scratchpad
> copy. Each item has a status note with the **new** line numbers. Roughly, old line *n* ≥ 72 maps to
> new line *n* + 16 to 19. New problems found in this pass are under
> [New findings (second pass)](#new-findings-second-pass). The re-sweep running on branch
> `resweep-final-protocol` affects M1, M2 and M11. See the M1 note.

Each claim was checked three ways:
1. against the code and configuration ( `files/config.yml`, `model_params.json`, the Optuna sweep
   databases, the SQLite logs);
2. against the other chapters (Preliminaries now includes the adopted `def:proc_exec_impl`, `def:hgt`
   and `def:global_pool`; Related Works; Results);
3. against `references.bib`.

**Status markers** for later re-checks: ✗ open, ◐ partly resolved, ✅ resolved.

**Numeric checks.** These come from a read-only script, `models_checks.py`, in the session scratchpad. It
re-implements `TrainTestBuilder` without writing anything to disk.
- **Database counts:** run with `sqlite3` directly on `files/databases/*.sqlite`.
- **Event logs:** `ev_log.csv` is trimmed and rewritten by every run (`train_test_builder.py:43–55`),
  so each KPI's own cached copy was used:
  - `order_management/2000` (PayOrder);
  - `order_management/_packagedelivered_backup`;
  - `logistics/1000_customerorder_depart_backup`;
  - `logistics/1000` (LoadToVehicle);
  - `cargo_pickup_iot/2000`.

## Summary

| Group | Count | Open (first pass) | Second pass: ✅ / ◐ / ✗ |
|---|---|---|---|
| Major (M1–M12) | 12 | 12 | 8 / 2 / 2 (after third pass: M9, M11 fixed) |
| Minor (1–24) | 24 | 24 | 1 / 0 / 23 |
| Missing citations | 4 | 4 | 1 / 3 / 0 (three are cited but **not in the bib**: N1) |
| New findings (N1–N6) | 6 | — | 5 / 0 / 1 (only N6, the re-sweep dependency, open) |

Most of the chapter is accurate. The process descriptions match the logs, and the dataset table's
event, object and attribute counts are exact. The split, the HGT and GCN baselines, early stopping, the
NaN and soft-mask checks, and gradient-then-Shapley at trace level all match the code. The problems
fall into three groups:
- **Numbers the code no longer produces:** the hyperparameter table vs the sweep (M1), the Logistics
  trace count (M3) and the split percentages (M4).
- **Mechanisms described inaccurately:** the KPI target (M5), the event-to-event edges (M6), the
  LORELEY candidate selection (M7) and `to_hetero` (M12).
- **Promises the other chapters make that Models does not keep:** the U and d parameters (M8), the
  counterfactual selection procedure (M7) and the comparison with the k-dim GNN baseline (M11).

| Item | Lines (old → new) | Topic | Status |
|---|---|---|---|
| M1 | 113–139 → 130–156 | Table of final hyperparameters ≠ sweep winners; contradicts Results l.21 | ✗ (being superseded by the re-sweep) |
| M2 | 137, 143 → 154, 160 | Why AdamW (and wd = 0 for OM) is never explained | ◐ |
| M3 | 22–37, 57 | Logistics used 1,000 traces, not 2,000; "Fail to Load" never occurs | ◐ |
| M4 | 86 → 102 | Split description and actual percentages (CargoPickup's 70 % is of 2,000) | ✗ |
| M5 | 18, 49, 59 | The model predicts *remaining* time to the *last* target event, not elapsed time | ✅ |
| M6 | 72 → 88 | Event-to-event edges are wrong as described | ✅ |
| M7 | 177–179 → 194–198 | The counterfactual candidates are not LORELEY's; Preliminaries' promised procedure is missing | ✅ |
| M8 | 69–70 → 70–86 | U and d per dataset (promised by Preliminaries l.160) are missing | ✅ |
| M9 | 55, 74 → 55, 90 | What features the model actually sees (CargoPickup; event encoding) | ✅ |
| M10 | 162 → 181 | The aggregate perturbation description is out of date (def:global_pool) | ✅ |
| M11 | 89, 148–150 → 106, 165–169 | Baselines: homogeneous target, GBT encoding undescribed, k-dim GNN not reported | ✅ (one re-sweep caveat) |
| M12 | 90 → 107 | `to_hetero` duplicates per **edge** type, not per node type | ✅ |

---

> **Plan change 2026-11-12 (evening): deployed models are final; the re-sweep is optional.**
> - **M1 ✅:** l.154 now has the sweep-vs-deployed paragraph (`sec:models_sweep`): the grid ranges;
>   OM uses the 64 / 10⁻³ defaults, and "no weight decay was used for the Order Management models" is
>   stated neutrally; Logistics is re-tuned under AdamW; CargoPickup = the winner. The table is
>   unchanged and correct for the deployed models. CargoPickup's `model_params.json` is restored from
>   `_pre_resweep_backup`.
> - **M2 ✅ and N6 ✅:** the AdamW-for-Logistics wording at l.154/160 is correct for the deployed models,
>   so there is no change.
> - **M11 caveat ✅ (2026-11-13):** the retrain failed (MPS memory leak; see results_review.md R6
>   note). By user decision, the deployed baselines are kept, and l.174/176 now disclose that the
>   Logistics baselines use Adam at 0.01 / 0.001 instead of the HGT's AdamW at 0.005 / 0.003.

## Major findings

### M1. Hyperparameter table vs the sweep (l.113–139). ✗

> **Second pass 2026-11-12: still open, and now being superseded.** Table `tab:final_hyperparameters`
> (new l.130–152) and l.154 are unchanged in substance. They still give no grid ranges and do not
> separate the sweep from the deployed values. The re-sweep (`f4dc3e3`, "deployed models equal sweep
> winners") changes how this should be fixed:
> - **After the re-sweep, every KPI is trained with AdamW, wd = 10⁻⁵, and its sweep winner.** The
>   Optimizer, Learning-rate, Weight-decay and probably Hidden rows all change. The OM "wd 0.0"
>   question and the 0.005 / 0.003 off-grid lrs go away. The suggested paragraph below becomes
>   unnecessary: the table can simply say the values are the sweep winners.
> - **CargoPickup is already re-swept.** The winner is hidden 24 / lr **10⁻²** / AdamW / wd 10⁻⁵ (val
>   0.355), and `files/models/cargo_pickup_iot/2000/Hetero/model_params.json` has **already been
>   overwritten** with it. The deployed `.pth` (13 Oct) is still the old Adam / 10⁻³ model, and the
>   table's CargoPickup column (Adam, 0.001) matches that checkpoint, not the params file. They will
>   agree again once CargoPickup is retrained.
> - **The other four sweeps did not finish.** The run crashed on 12 Nov during PayOrder (memory
>   exhaustion), so their rows can't be filled in yet.
> - **Recommendation:** leave the table until all five KPIs are re-swept and retrained. Then
>   regenerate it from `model_params.json`, add the grid ranges (first sentence of the snippet below),
>   and update Results l.21 and Fig. `fig:hyper_sweep` (still "four KPIs", Results l.19) to match.

> **Audit 2026-11-12** (`hyperparameter_audit.md`):
> - **Where the OM values come from.** The OM sweep DBs are figure-only re-sweeps (17 Jul), and their
>   results were deliberately discarded (`hyperparameter_sweep_summary.py:125–160`). OM's 64/10⁻³ are
>   the `_DEFAULTS` adopted after the wd-bug fix (4 Jul). wd = 0 comes from the 7 Jul experiments; the
>   PackageDelivered checkpoint is bit-identical to them. **The reason wd = 0 was promoted is
>   undocumented.**
> - **Logistics.** Its lr and AdamW are documented promotions, and its checkpoints are bit-identical
>   to `fullsearch` seed 0 / seed 3.
> - **CargoPickup** matches the sweep.
> - **Also found:**
>   - CargoPickup's Silo projection is dead;
>   - PayOrder and LoadToVehicle deploy their epoch-1 weights;
>   - the Logistics baselines used the pre-AdamW learning rates.
> - The audit has an updated M1 paragraph that replaces the one below.

**What the text says.** l.137: "a grid search was performed over the model's number of hidden channels,
and its learning rate". The reader assumes the values in Table `tab:final_hyperparameters` are its
winners.

**What the code does.** `training.py:600–770`:
- grid: hidden ∈ {8, 16, 24, 32, 48, 64, 128, 256} for OM and CargoPickup, and {8, …, 64} for Logistics;
  lr ∈ {10⁻³, 10⁻²}; and, for Logistics only, layers ∈ {3, 4, 5};
- heads fixed at 2; layers fixed at 2 elsewhere;
- Adam with wd = 10⁻⁵, at most 30 epochs, patience 4, Optuna `GridSampler` with `MedianPruner`.

**The winners in the sweep databases** (`files/models/*/Hetero/sweep_*.db`, best completed trial) vs
what was deployed (`model_params.json`):

| KPI | Sweep winner (hidden / lr / layers) | Deployed (table) |
|---|---|---|
| OM PayOrder | **256** / 10⁻³ / 2 (val 0.424) | 64 / 10⁻³ / 2, wd **0.0** |
| OM PackageDelivered | **24** / **10⁻²** / 2 (val 0.722) | 64 / 10⁻³ / 2, wd **0.0** |
| Logistics Depart | 16 / **10⁻²** / 3 (val 0.647) | 16 / **0.005** / 3, **AdamW** |
| Logistics LoadToVehicle | 48 / 10⁻³ / 4 (val 0.641) | 48 / **0.003** / 4, **AdamW** |
| CargoPickup | 24 / 10⁻³ / 2 (val 0.244) | 24 / 10⁻³ / 2 ✓ |

- **Four of the five deployed configurations are not sweep outputs.** The lrs 0.005 and 0.003 are not
  even in the grid.
- **Results l.21 reports the sweep winners** ("PackageDelivered showing better results with 24 hidden
  dimensions … PayOrder … the maximum 256"). That contradicts the table, which gives 64 for both.

**Fix.** Add a paragraph after l.137 that separates the sweep from the final choice. The OM reason is
not recorded in the thesis, so it is left as a placeholder for you. Suggested LaTeX:
```latex
The grid covered $\{8,16,24,32,48,64,128,256\}$ hidden channels ($\{8,\dots,64\}$ for Logistics) and learning rates $\{10^{-3},10^{-2}\}$, with two attention heads, Adam with weight decay $10^{-5}$, at most 30 epochs and a patience of 4; for Logistics the number of layers $\{3,4,5\}$ was searched jointly. Table~\ref{tab:final_hyperparameters} reports the configuration that was finally deployed, which is not always the sweep's winner. For Order Management both KPIs use 64 hidden channels and no weight decay instead of the sweep's 256 (PayOrder) and 24 (PackageDelivered) because \textit{[reason]}. For the two Logistics KPIs the sweep's hidden size and depth were kept, but the optimizer and learning rate were re-tuned afterwards (Section~\ref{sec:models_training}).
```
- Results l.21 should then say that its 24 and 256 values are the sweep's winners, not the deployed
  models. Alternatively it can point to this paragraph.
- `sec:models_training` is a new label for the "Training and validation" subsection (l.142).

### M2. Why AdamW (l.137, l.143). ◐

> **Second pass 2026-11-12: partly resolved.** The suggested paragraph is in at new l.154, and l.160
> now says "The Adam optimizer \cite{kingma2015}". Still to fix:
> - **Both citations are undefined.** `loshchilov2019` and `kingma2015` are not in `references.bib`,
>   so the PDF shows "[?]" (natbib warnings, pp. 39–40). See N1.
> - ✅ *(fixed 2026-11-12, with the next point)* **Typo at l.154:** "howeverm". The sentence is also a comma splice: "…every model was re-swept,
>   howeverm the second issue persisted…". Use "…re-swept. However, the second issue persisted…".
> - ✅ *(fixed 2026-11-12: now "a hundred times the intended value of $10^{-5}$")* **l.154 contradicts the table.** It calls 10⁻⁵ "the value used in the final training", but the
>   table gives OM wd **0.0**. This resolves itself if the re-sweep is adopted, since every KPI then
>   uses 10⁻⁵ (M1 note).
> - **After the re-sweep,** AdamW is used for *every* KPI, not only Logistics. The end of l.154 ("the
>   learning rate was re-tuned under AdamW") and l.160 ("AdamW for the two logistics KPIs") then need
>   rewording. For example: "Because of this, all models were re-swept and trained with AdamW."

**l.137 is right about the first bug.** `sweep()` hard-coded wd = 0.001. The pre-fix backups
(`files/models/*/Hetero/_pre_fix_backup/model_params.json`) show wd 0.001 with lr 0.01, which
zeroed whole `lin_dict` projections.

**It doesn't explain the second one.** l.143 introduces AdamW "for the two logistics KPIs" with no
reason. AdamW fixes a separate mechanism:
- With Adam and L2 weight decay, the decay is mixed into the adaptive gradient. Node types whose true
  gradient is tiny, such as Forklift and HandlingUnit, therefore shrink by a near-constant fraction
  every batch until their input projection is zero.
- AdamW decouples the decay. The `optimizer` docstring at `training.py:446–458` records this, as does
  the training log's per-type `lin_dict` norm diagnostic (`training.py:509–516`).
- The lr was then re-tuned under AdamW, giving 0.005 for Depart and 0.003 for LoadToVehicle.

**Fix.** Replace the last two sentences of l.137 with:
```latex
During this search two training pathologies were found that zeroed the input projection $W_{\tau}$ of entire node types, making them invisible to the model. The first was a configuration error: the sweep used a weight decay of $10^{-3}$, a hundred times the value used in the final training ($10^{-5}$); it was corrected and every model was re-swept. The second persisted for the two Logistics KPIs at the corrected value: with Adam, the L2 penalty is added to the gradient and rescaled by Adam's per-parameter normalization, so node types with a very small true gradient (e.g.\ Forklift, HandlingUnit) were shrunk by a roughly constant fraction at every step until their projection collapsed. Switching to AdamW \cite{loshchilov2019}, which decouples weight decay from the gradient update, removed the collapse, and the learning rate was re-tuned under AdamW (Table~\ref{tab:final_hyperparameters}). The per-type projection norms are logged at every epoch to detect a recurrence.
```
At l.143, change "An ADAM optimizer" to "The Adam optimizer \cite{kingma2015}". Bib entries are under
"Missing citations".

### M3. Dataset table and trace counts (l.22–37, l.57). ◐

> **Second pass 2026-11-12: partly resolved.**
> - ✅ **Fail to Load (l.57)** is now acknowledged, but as a comma splice: "…(Determine the
>   Continuance of the Pickup), the log also defines a Fail to Load activity, but it never occurs." Use
>   parentheses or a full stop: "…(Determine the Continuance of the Pickup); the log also defines a
>   Fail to Load activity, but it never occurs."
> - ✗ **The Logistics row still says 2000 traces** (l.33), and the caption (l.24) is unchanged. The
>   table still mixes whole-database event and object counts with used-trace counts.
> - ✗ **There is still no sentence explaining why Logistics uses 1,000 traces.**

**Checked against the databases.** Events 20801 / 121913 / 74217, objects 10815 / 47591 / 4400,
object types 6 / 7 / 4, and attributes 7 / 7 / 20 (excluding `ocel_*` columns and `object_IoTobject`) are
**all exact**.

**What is wrong:**
1. **Logistics was not run on 2,000 traces.** Every Logistics model, cache and dashboard entry uses
   `cant = 1000` (`files/models/logistics/1000/`, `dashboard/kpis.py:40,45`). `ProcessGeneration`
   takes the first `cant` viewpoint objects by creation time (`process_generation.py:157–165`,
   `ORDER BY 2 LIMIT ?`). Logistics therefore uses the **first 1,000 of 2,000 customer orders**. All
   1,000 contain both Depart and LoadToVehicle.
2. **The table mixes populations.** Events and objects are counted over the whole database, but the
   "Traces" column counts the executions used, and CargoPickup's 1680 is after exclusion.
3. **CargoPickup "14" event types.** The schema declares 14 (`event_map_type`), but **Fail to Load has
   0 events**, so only 13 occur. l.57 describes "Fail to Load" as a step of the process.
4. **Not a finding:** CargoPickup's "over a quarter of the cargos served by more than one plan" was
   checked: 437 of 1,560 cargos with a plan (28 %) ✓. The 320 exclusions, 1,680 traces and 5.37
   events per trace (l.61) are also ✓.

**Fix.** In the table, set the Logistics row to `1000` traces and add a caption note:
```latex
\caption{Summary of the datasets used in this thesis. Event and object counts refer to the full event log; \emph{Traces} is the number of process executions used (Logistics: the first 1{,}000 customer orders by creation time; CargoPickup\_IoT: after the exclusions of Section~\ref{sec:dataset_cargo_pickup_iot}). CargoPickup\_IoT's schema declares 14 event types, one of which (Fail to Load) never occurs.}
```
- At l.57, change "and the loading itself may fail (Fail to Load)" to "(the log also defines a Fail to
  Load activity, but it never occurs)", or delete the clause.
- Add one sentence to §4.1.2 saying why 1,000 traces were used for Logistics (its traces are about 5×
  longer, at 62 events on average). The reason should be yours.

### M4. Train/validation/test split (l.86). ✗

> **Second pass 2026-11-12: still open.** l.102 is unchanged, and there is no `tab:split_sizes`. The
> l.85 spacing point is moot: l.94 and l.101 now have a space before `\cite`, though `~` would be
> better.

**The mechanics match** `train_test_builder.py:62–96`, with two details the text gets wrong or leaves out:
- **"70 % of the total process executions"** is 70 % of the *requested* number of viewpoints (`cant`),
  `round(0.7·cant)`, not of the executions that survive. For CargoPickup that is 1,401 of 2,000. Of
  the 1,680 usable traces it is **83.4 %**.
- **Validation** is the next `⌊0.5·|pool|⌋` positions in the end-time ordering, where the pool is the
  executions that start after the last training end. Only those that also start after the last
  training end are kept. Test executions must start after the last *validation* end. The text is
  close to this, but "first 50 % of the remaining" hides the second filter.

**The actual percentages** were recomputed with the code's own logic. They are % of `cant`, with `n`
the number of executions:

| KPI | Train | Val | Test | Excluded (gap) |
|---|---|---|---|---|
| OM PayOrder (2000) | 1401 (70.0) | 137 (6.8) | 235 (11.8) | 227 (11.4) |
| OM PackageDelivered (2000) | 1401 (70.0) | 193 (9.7) | 249 (12.4) | 157 (7.9) |
| Logistics Depart (1000) | 706 (70.6) | 120 (12.0) | 138 (13.8) | 36 (3.6) |
| Logistics LoadToVehicle (1000) | 701 (70.1) | 118 (11.8) | 140 (14.0) | 41 (4.1) |
| CargoPickup (2000 requested, 1680 used) | 1401 (70.0 / **83.4** of 1680) | 135 (6.8) | 142 (7.1) | 322 (incl. 320 without the KPI) |

CargoPickup matches the memory note (70 / 6.8 / 7.1 / 16.1 %).

**Fix.** Insert this table after l.86 (`booktabs`, same style as `tab:dataset_summary`) and add:
```latex
The 70\,\% cut-off is applied to the number of sampled viewpoint objects, so for CargoPickup\_IoT, whose 320 executions without an Evaluate the Truck Exit event are excluded beforehand, the training set holds 1{,}401 of the 1{,}680 usable executions (83.4\,\%). Table~\ref{tab:split_sizes} lists the resulting split sizes per KPI.
```
Also add a missing space at l.85: `de Leoni \& Volpato~\cite{deleonieVolpato}`.

### M5. The prediction target is remaining time (l.18, 49, 59). ✅

> **Resolved 2026-11-12 (second pass).** The remaining-time sentence is at the end of l.18, and l.49
> now says "until the last of its containers is loaded onto a vehicle". l.49 and l.59 refer back to
> it. The wording of those back-references is covered by N3.

**What the text says.** All five KPIs are introduced as "Elapsed time from X to Y … the time from the
creation of X until …".

**What the model learns.** The model never predicts the elapsed time. Each prefix's label is the **remaining** time from its last
event to the **last occurrence** of the target activity, clipped at 0:
- `train_test_builder.py:31–35` uses the last KPI event;
- `hetero_graphs.py:233–240` computes the label;
- Preliminaries def:ocel_kpi and l.35–40 define it.

**Two further inaccuracies:**
- **LoadToVehicle (l.49):** "until the container is loaded". There are on average 6.8 containers per
  order, and the target is the **last** one loaded.
- **PayOrder (l.18):** there is exactly one PayOrder per order (2000 events / 2000 orders), so "last"
  is harmless there.

**Fix.** After l.18, add one sentence in the first use case and refer back to it later:
```latex
For every KPI the model is trained on prefixes of the execution, and the label of a prefix is the remaining time from its last event until the \emph{last} occurrence of the KPI's target activity (Definition~\ref{def:ocel_kpi}); the KPI names below describe the full interval being forecast.
```
At l.49, change "until the container is loaded onto the vehicle" to "until the last of its containers
is loaded onto a vehicle".

### M6. Event-to-event edges (l.72). ✅

> **Resolved 2026-11-12 (second pass).** l.88 now describes the per-object directly-follows union and
> cites `def:ev_ob_graph`, which resolves to Preliminaries.

**What the text says.** "identifying events with related objects that have a 1-hop distance between
each other."

**What the code does.** `ocel_generator.py:355–392`:
- for every object, its events are sorted;
- each pair of **consecutive** events in that object's lifecycle is linked;
- EE arcs therefore form the per-object directly-follows relation;
- they are stored in both directions (Preliminaries review, numeric check).

Two events that merely share a 1-hop-related object are not linked unless they are consecutive for
some object. Preliminaries FIX #8 already uses this definition.

**Fix.**
```latex
It is important to note that while event-to-object and object-to-object relationships are directly provided by the database, event-to-event relationships need to be inferred from the data. For every object, its events are ordered by timestamp and each pair of consecutive events is connected; the event-to-event arcs are therefore the union of the objects' directly-follows relations (Definition~\ref{def:ev_ob_graph}).
```

### M7. Counterfactual selection (l.177–179). ✅

> **Resolved 2026-11-12 (second pass).** l.196–198 now carry the retrieval-based procedure (B, Δ_min,
> κ, top 3), and Preliminaries' forward reference is answered. Small leftovers:
> - **Comma splice at l.196:** "…for a classification task, this thesis keeps…". Use ";" or a full
>   stop.
> - **"the candidate pool" is never defined.** It is last-event test prefixes for a full-trace query,
>   and a depth-matched pool of all test prefixes otherwise. Half a sentence is enough.
> - **l.198 has lost its indentation** in the source (no effect on the output).

**LORELEY is the wrong source for this step.** "The first part of the process adapts the work of
Huang et al. and their LORELEY model … Their work outlines a way to identify possible candidate
subgraphs within the universe of process executions". LORELEY **generates** synthetic counterfactuals
with a genetic algorithm. It does not search existing executions (`reference_loreley2022` note). This
thesis **retrieves** real test prefixes. The same issue is open in Related Works (review M6/M7: the
LORELEY table row). LORELEY can stay as the source of the *idea* of a regression-adapted contrast
threshold, but not of the candidate search.

**The procedure Preliminaries promises is missing.** Preliminaries l.420–421 defines CF(p′) with
B(p′), Δ_min and κ and says "Chapter \ref{chp:models} describes the selection procedure". Models
never defines B, never gives κ, and says the single argmin is shown. The code
(`explainer.py:2147–2297`, `find_counterfactuals`):
- **Candidate pool:**
  - last-event test prefixes when the query is a full trace;
  - when a specific depth is queried, a depth-matched pool of all test prefixes, with the band
    computed within that pool.
- **B (`target_band='opposite'`):**
  - lower: predictions below Q₁ of the pool, or below the query's own prediction if that is already
    ≤ Q₁;
  - higher: the mirror image, using Q₃;
  - in both cases the candidate must be strictly lower or higher than the query.
- **Δ_min = `min_gap_hours`:** default 0. It is a hard filter that is never relaxed.
- **κ:** κ₀ = max(2, 0.2·|E′_{p′}|), doubled up to three times until at least 5 candidates exist. If
  none exist, the depth gate is dropped.
- **Output:** the **n = 3** lowest-D candidates, one per execution (its best prefix), not only the
  argmin.

**Fix.** Replace l.177–179 with:
```latex
The first part selects the candidate set $\mathcal{C}(p')$ of Section~\ref{sec:dataset_cf} by retrieval from the test set rather than by generation. Huang et al.'s LORELEY \cite{huang2022} generates synthetic counterfactuals for a classification task; this thesis keeps its idea of contrasting the query with outcomes on the other side of a decision boundary, but adapts it to regression and to real executions in three ways. First, the class filter is replaced by a band $B(p')$ on the model's \emph{predicted} values: with the default ``lower'' direction, candidates must be predicted below the first quartile $Q_1$ of the candidate pool (or below the query itself if it already lies below $Q_1$), and the ``higher'' direction mirrors this with $Q_3$, which supports use cases where a higher value is desirable. Second, the user may set a minimum meaningful difference $\Delta_{\min}$ between the two predictions, which is never relaxed. Third, candidates must match the query's depth within $\kappa=\max(2,\,0.2\,|E'_{p'}|)$ events; $\kappa$ is doubled up to three times until at least five candidates remain.

The second part adapts the dissimilarity metric of Zhai et al.~\cite{zhai2025} (Definition~\ref{def:dissim}). Candidates are ranked by $D(p',q')$, only the most similar prefix of each execution is kept, and the three most similar are reported; the first is shown to the stakeholder as the counterfactual.
```

### M8. U and d per dataset are missing (l.69–70). ✅

> **Resolved 2026-11-12:** the l.70 text now references the table, and `tab:exec_params` (Table 4.2)
> sits right after that paragraph. The build compiles with no undefined references and no overfull
> box from the table.

**Preliminaries makes a promise.** Preliminaries l.160 says "In the experiments, $U$ and $d$ are set
per dataset in Chapter \ref{chp:models}". Models never gives them, and l.70 describes the traversal
informally ("a sequence of related objects are identified through the use of the object_object
table").

**The values** (`files/config.yml`):
- **OM:** U = {Orders, Items, Packages}, d = 0.
- **Logistics:** U = {CustomerOrder, TransportDocument, Container, HandlingUnit}, d = 2.
- **CargoPickup:** U = {Pickupplan, Truck, Cargo, Silo}, d = 2, plus the Truck assignment window
  (`episode_scoped_ids`).

**Fix.** Replace the second half of l.70 (from "For each object of the chosen type…") with:
```latex
For each object of the chosen type, the related objects and events are collected with the bounded traversal of Definition~\ref{def:proc_exec_impl}. The viewpoint, the private object types $U$ and the extra depth $d$ used for each dataset are listed in Table~\ref{tab:exec_params}. The resulting events are ordered by timestamp, and each object is associated with its attributes.
```
Then add the table (`booktabs`, after l.78):

| Dataset | Viewpoint | U (private types) | d | Note |
|---|---|---|---|---|
| Order Management | Orders | Orders, Items, Packages | 0 | — |
| Logistics | CustomerOrder | CustomerOrder, TransportDocument, Container, HandlingUnit | 2 | — |
| CargoPickup_IoT | Pickup Plan | Pickup Plan, Truck, Cargo, Silo | 2 | Truck events restricted to [Assign, Drop] for the plan |

### M9. The features the model actually sees (l.55, l.74). ✅

> **Resolved 2026-11-12 (third pass).**
> - **l.55:** a sentence now says the model uses only the silos' temperature and humidity and the
>   trucks' weighing status, and that the static Pickupplan/Cargo attributes could not be extracted
>   (`config.yml`: their column names contain spaces).
> - **After l.90:** a new paragraph adds the event-encoding equation. It was checked against
>   `hetero_graphs.py:176–232`: one-hot activity, elapsed and waiting hours, sin/cos of hour and
>   weekday, inclusive activity counts, and per-type object counts. The paragraph also covers the
>   object-side encoding (role or status, placeholder, and OM's four order aggregates). It uses
>   Preliminaries' $\pi_{act}$, $A$ and $OT$ notation.
> - **Not stated in the text:** the hyperparameter audit found that CargoPickup's Silo projection is
>   dead in the deployed checkpoint. The silo readings are *inputs*, but the current model ignores
>   them. Revisit this after the re-sweep retrain.

> **Second pass 2026-11-12: still open.** l.55 (sensor readings, truck weight) and l.90 (old l.74,
> the feature examples) are unchanged. There is no event-encoding equation.

**What the text says:**
- l.55 says CargoPickup's objects carry "time-varying sensor readings (for example, a silo's
  temperature and humidity, or a truck's weight) in addition to static attributes";
- the table counts 20 attributes;
- l.74 lists "waiting time … or an aggregate count of object types" as examples.

**What the model uses** (`files/config.yml` and `hetero_graphs.py`):
- **CargoPickup:**
  - `attributes: {}`: no static attribute of Pickupplan or Cargo is used, because their column names
    contain spaces (the reason is recorded in config.yml);
  - the only object features are Silo Temperature and Humidity (`time_attributes`) and the Truck's
    `Is_normal` status (`role_encoding`);
  - Truck weight is not used.
- **OM:**
  - Employees are encoded by role (3-dim, not 18 ids);
  - Customers by a placeholder;
  - Orders get four aggregate features: number of items, total weight, number of distinct products,
    number of packages (`hetero_graphs.py:218–228`, OM only).
- **Event nodes** (`hetero_graphs.py:170–232`):
  - activity one-hot;
  - elapsed and waiting time;
  - sin/cos of hour and weekday;
  - running activity counts (inclusive);
  - running object counts per type.

  These names appear in the global feature figures but are defined nowhere (Preliminaries review M5).

**Fix.** Add after l.74:
```latex
Concretely, each event node $e_i$ of a prefix is encoded as
\begin{equation*}
x_{e_i} = \bigl[\ \mathrm{onehot}(\pi_{act}(e_i))\ \Vert\ t_i-t_1\ \Vert\ t_i-t_{i-1}\ \Vert\ \sin\tfrac{2\pi h_i}{24},\cos\tfrac{2\pi h_i}{24},\sin\tfrac{2\pi d_i}{7},\cos\tfrac{2\pi d_i}{7}\ \Vert\ (c_a(i))_{a\in A}\ \Vert\ (|O'_{ot}(i)|)_{ot\in OT}\ \bigr],
\end{equation*}
where $t_i$ is its timestamp, $h_i$ and $d_i$ its hour and weekday, $c_a(i)=|\{j\le i \mid \pi_{act}(e_j)=a\}|$ the number of events of activity $a$ so far (including $e_i$), and $|O'_{ot}(i)|$ the number of objects of type $ot$ in the prefix. Object nodes carry their (time-dependent) attributes; categorical object types with many identifiers are reduced to a role or status where one exists (Employees by role, CargoPickup\_IoT's trucks by their weighing status), and in Order Management each order additionally carries its number of items, their total weight, and its numbers of distinct products and packages.
```
At l.55, append: "Of these, the model uses the silos' temperature and humidity readings and the
trucks' weighing status; the remaining attributes could not be extracted reliably and are left out."
Adjust the wording to the actual reason.

### M10. The aggregate perturbation description is out of date (l.162). ✅

> **Resolved 2026-11-12 (second pass).** The suggested paragraph is at l.181, and `def:global_pool`
> resolves. Leftovers:
> - **Notation:** l.181 uses lower-case "$k$ labels", while l.177 lets the stakeholder choose "$K$".
>   Use one symbol, or say they are the same.
> - **Conditional:** the "(Section~\ref{…})" pointer to the global results is still pending, until the
>   global Shapley draft goes into Results.

**What the text says.** "obtained by calculating the feature's impact on its respective trace then
averaging it over the number of appearances of that particular feature."

**What the code does.** This is the old last-event aggregate, and it leaves out what changed:
- **LOO identifies, Shapley quantifies:** the top labels are re-quantified with Shapley revisits.
- **Two variants:** flat (hours) and normalized by total duration, both as in `def:global_pool`, which
  is now in Preliminaries.
- **Population:** the dashboard aggregate (`dashboard/app.py:324–333`) is the last-event aggregate
  over the first 50 last-event test traces (`explain_aggregate_shapley`). The global analysis uses all
  prefixes. Under the supervisor's scope decision, the global comparison is flat vs norm_total only.

**Fix.**
```latex
This analysis can also be performed at an aggregate level, over a sample of test executions instead of a single prefix. LOO is run on every prefix of the sample, the shifts of each element label (an event type, an object, or a node-type/feature pair) are pooled as in Definition~\ref{def:global_pool}, and the $k$ labels with the largest pooled shift are re-quantified with Shapley values on a sample of their occurrences. Two variants are reported: \emph{flat}, in hours, and \emph{normalized} by each execution's total duration, which prevents long executions from dominating the ranking. The stakeholder is shown the resulting ranking as a bar graph and a table, as for a single trace.
```
If the global draft (`global_shapley_results_draft.tex`) goes into Results, add "(Section~\ref{…})".

### M11. Baselines (l.89, l.148–150). ✅

> **Resolved 2026-11-12 (third pass).**
> - **k-dim description:** a paragraph after the homogeneous-GNN one now describes it: GraphConv +
>   PReLU + linear head, `to_hetero`, full heterogeneous graph, predicts from the viewpoint, reuses
>   the HGT's hyperparameters and budget. Checked against `model_classes/KDIM_GNN.py` and
>   `KDim_Reg_Modelling`.
> - **Optimizer wording:** the homogeneous GNN is now "trained with the heterogeneous model's
>   optimizer, learning rate and weight decay".
> - **Grammar and refs:** the l.167 grammar is fixed, and l.165 now reads "Section~\ref{sec:model_choice}".
> - **Results l.78** now says four baselines (N5).
> - **Caveat:** the optimizer wording describes the protocol at `f4dc3e3` and later. The
>   *current* Logistics homo and k-dim checkpoints were trained with Adam and the pre-AdamW learning
>   rates (hyperparameter audit), so the sentence becomes true for the figures only once the
>   baselines are retrained after the re-sweep.

> **Second pass 2026-11-12: partly resolved.** The homogeneous-GNN text (l.167) and the GBT and mean
> text (l.169) are in. l.165 now lists the k-dim GNN as a **fourth** baseline, so the Related Works
> l.57 promise is kept. Still to fix:
> - **The k-dim baseline is listed but never described.** Unlike the other three, the text gives no
>   configuration. From `training.py` `KDim_Reg_Modelling` and `model_classes/KDIM_GNN.py`, one
>   sentence after l.167 covers it:
>   ```latex
>   The k-dimensional GNN baseline stacks GraphConv layers \cite{morris2019} with PReLU activations, made heterogeneous with \texttt{to\_hetero} (Section~\ref{sec:model_choice}); like the homogeneous GNN it reuses the heterogeneous model's tuned hidden size, depth, learning rate, weight decay and training budget instead of being swept separately, and predicts from the viewpoint node.
>   ```
> - **`friedman2001` is undefined** (not in the bib). See N1.
> - **Results now disagrees.** Results l.78 still says "compared against three other implementations:
>   the mean, a Gradient Boosted Trees model and a homogeneous implementation". Its own figure caption
>   (l.74) and the figure (`combined_baseline_comparison.py`, MODEL_ORDER includes "k-dim GNN (HOEG)")
>   show four. Fix l.78 on the Results side.
> - **The optimizer statement will go stale.** l.167 says the homogeneous GNN "is trained with Adam".
>   That is true of the existing homo checkpoints. Since `f4dc3e3`, though, both baselines use the
>   HGT's own `optimizer` field (`_baseline_optimizer_cls`, `training.py:351`). After the re-sweep and
>   baseline retrain, that is AdamW everywhere. Reword to "with the heterogeneous model's optimizer,
>   learning rate and weight decay".
> - **Grammar at l.167:** "…with the same event features while its target is the same per-prefix
>   label…" should be "…with the same event features; its target is the same per-prefix label…".

**Homogeneous GNN (l.150).** "Each event node has … a target value taken from the viewpoint object
node":
- **The target is graph-level.** One value per prefix, the viewpoint's label (`training.py:773–792`),
  predicted after mean pooling. The events carry no targets.
- **Optimizer.** It always uses Adam, also for Logistics, with the HGT's lr and wd; there is no AdamW
  (`training.py:851–854`).
- **Prefixes skipped.** Prefixes in which the viewpoint has not appeared yet are skipped (`training.py:779–782`).

**GBT is not described at all.** `baselines.py:39–65, 128–147`:
- scikit-learn `GradientBoostingRegressor` with 300 trees, depth 4, lr 0.05, subsample 0.8;
- features per prefix: number of events, elapsed and waiting time of the last event, and the
  viewpoint's raw attributes, standardized.

**Mean predictor.** It predicts the training-set mean of the label.

**The k-dim GNN is not reported.**
- l.89 introduces Smit et al.'s k-dim GNN as one of the two candidate architectures.
- Related Works l.57 says "This thesis adopts their work as its direct comparison baseline in the
  Models chapter".
- It is implemented and trained (`model_classes/KDIM_GNN.py`; `*_kdim.pth` for all five KPIs), yet
  neither Models' baseline list (l.148) nor Results (l.78) reports it, and the choice of HGT over it is
  never justified.
- **Fix:** either report it as a fourth baseline, or remove the "direct comparison baseline" promise
  from Related Works and justify the choice here.

**Fix (text).** Replace the second sentence of l.150 onwards with:
```latex
… After message passing, the node embeddings are mean-pooled into a single graph-level representation, which a two-layer fully-connected head maps to the prediction. The homogeneous graph keeps only the event nodes of the heterogeneous prefix and their event-to-event arcs, with the same event features; its target is the same per-prefix label as the heterogeneous model's viewpoint node, so both models are trained on exactly the same supervision. It is trained with Adam, the heterogeneous model's learning rate and weight decay, and the same epoch and patience budget.

The Gradient Boosted Trees baseline \cite{friedman2001} operates on a tabular encoding of each prefix: the number of events, the elapsed and waiting time of its last event, and the raw attributes of the viewpoint object, standardized. It uses 300 trees of depth 4, a learning rate of 0.05 and a subsampling rate of 0.8. The mean predictor returns the mean label of the training set.
```

### M12. `to_hetero` (l.90). ✅

> **Resolved 2026-11-12 (second pass).** l.107 now has the per-edge-type description, and `fey2019` is
> cited for the first time. That closes its "Missing citations" row.

**What the text says.** "This transformation is achieved by duplicating the homogeneous model's message
passing instance for each node type".

**What `to_hetero` does.** It duplicates each message-passing layer **per edge type** (relation) and
sums the results per destination node type. Only node-wise layers (Linear, PReLU) are duplicated per
node type (PyG `to_hetero`; `training.py:976–986`; OCPPM `hetero_experiment_utils.py:35–41`). This is
exactly the property that sets it apart from HGT. HGT shares one attention per layer across relations
and adds relation-specific key, value and prior terms (`def:hgt`).

**Fix.**
```latex
The k-dimensional GNN turns a homogeneous design (GraphConv layers \cite{morris2019}) into a heterogeneous one with PyTorch Geometric's \texttt{to\_hetero} transformation \cite{fey2019}, which creates a separate copy of each message-passing layer for every edge type and sums the copies' outputs at each destination node type. The chosen architecture, the HGT (Definition~\ref{def:hgt}), is heterogeneous by design: it projects every node type with its own matrices and computes one attention over all incoming edges, parametrized per relation.
```
`fey2019` is in the bib but not cited anywhere yet. This would be its first use.

---

## Minor items

| # | Line | Current | Suggested |
|---|---|---|---|
| 1 | 6 | "an overview of the pre-processing done is provided to ensure the chosen predictive model was working with the best possible hyperparameters" | A sweep is not pre-processing: "Afterwards, the train/test split, the model architecture, its hyperparameter search and training procedure, and the baselines it is compared against are described." |
| 2 | 20 | "composed of few, well-connected items" | "composed of few, well-connected object types" |
| 3 | 51 | "regardless of training budget" vs l.144 "at the selected patience level of 4 the predictive model undertrains" | Both are true but read as competing explanations. Say once that depth fixed reachability and the larger budget fixed undertraining of the rare last-event prefixes (the code comment at `training.py:76–84` gives last-event R² = −1700 under 30/4). |
| 4 | 61 | "two of its object types are shared resources" | Only Truck is scoped by a time window (`episode_scoped_ids`); Cargo sharing is handled by the "no other plan" rule. Say which rule handles which type. |
| 5 | 66 | "Section 2.1.1" (hard-coded) | Add `\label{sec:rw_oc_vs_cc}` to related_works.tex l.19 and write `Section~\ref{sec:rw_oc_vs_cc}`. |
| 6 | 66 | "object\textunderscore packages" | `object\_Packages` (actual table name; `\_` is shorter). |
| 7 | 76 | Z-score description | Add: "per node type and feature, using training-set statistics only; the label is standardized with the mean and standard deviation of all training prefixes (Section~\ref{sec:dataset_explanations})". The one-hot columns are standardized too. |
| 8 | 82 | "created following the procedures outlined in Section \ref{sec:dataset_OCEL}" | `Section~\ref{sec:dataset_data_processing}` (the procedure is in this chapter). |
| 9 | 92 | "two metrics were employed" | Three are listed: "three metrics". "where $n$ is the number of observations" → "number of test prefixes; errors are computed in hours after de-normalization". |
| 10 | 95–108 | `\\` + `center` + inline math | Use `\[ … \]` (or `equation*`) and drop the `\\`. Use one name for RMSE ("Root Mean Squared Error" at l.100 vs "Root Mean Square Error" at l.92). |
| 11 | 105 | R² "A higher value indicates better model performance" | Add: "$R^2$ is negative when the model is worse than predicting the mean". Results reports such values. |
| 12 | 115 | Table caption | "Order Management (both KPIs)"; add a CargoPickup mention; add "batch size 16 for all models". |
| 13 | 123–124 | Cargo 30/4 not explained in text | l.143–144 explains OM (Smit parity) and Logistics. Add: "CargoPickup\_IoT keeps the default 30/4 budget." |
| 14 | 139 | "priors taken from Smit et al.'s and de Leoni & Volpato's" | The code only uses HOEG's priors (lr 10⁻³ first, hidden 256 or 64 first; `training.py:710–725`). Check whether de Leoni & Volpato really informed the grid; if not, drop it. "It's" → "It is". |
| 15 | 143 | "the training and testing the model's predictions was able to begin" | "training and testing could begin". "L1Loss" → "an L1 loss on the standardized label of the viewpoint node" plus the M3 equation (below). Mention ReduceLROnPlateau (factor 0.5, patience 10; it never fires under patience 4) and gradient clipping at norm 1. |
| 16 | 158 | "identify the most impactful features in the input graph" | "the most impactful elements (nodes, arcs and node features)". |
| 17 | 160 | "GNNExplainer's learned mask is a [0,1]-bounded attention weight" | "a sigmoid-bounded soft mask over node features". It is not an attention weight. "its heterogeneous implementation can't provide edge importance on a natively heterogeneous model like the chosen HGT" → "PyG's GNNExplainer cannot learn an edge mask for HGTConv, which processes all relations in a single module (Definition~\ref{def:GNNExplainer})". |
| 18 | 164 | "zero-vector substitution" | Add: "zero = the training mean after standardization". The NaN and soft-mask claims are supported (`docs/archive/LOO_NAN_MASKING_VIABILITY.md`, `LOO_SOFT_MASKING_VIABILITY.md`) ✓. |
| 19 | 166 | Heading "Gradient ⋅ Input" (Unicode U+22C5) | `Gradient~$\cdot$~Input` with `\texorpdfstring` for the bookmark. Same at l.168. |
| 20 | 168 | "it carries no dimensional value" | "it is expressed in units of the standardized label, and its scale is hard to interpret" (Preliminaries §3.4.2: Φ_z). The gradient → Shapley step matches `dashboard/app.py:264–311` ✓. |
| 21 | 170 | "every node of a given type in the test set … side by side with … aggregate Shapley" | The code uses last-event test graphs only (`explainer.py:3502–3505`), averages per graph then over graphs, and cross-checks the two methods with a top-K/bottom-K perturbation test. The dashboard has no aggregate gradient view (`dashboard/app.py:494`). Describe what is actually produced, and where. |
| 22 | 179 | "Zhai et al \cite" | "Zhai et al.~\cite" (missing full stop and tie). Covered by M7. |
| 23 | 181 | "They're", "the element driving the difference" (twice) | No contractions; merge the last two sentences. The same contractions appear at l.139 ("It's") and l.160 ("can't"). |
| 24 | 184 | "how effective the proposed explanation is at assessing the model's functionality" | "how faithfully the explanation reflects the model's behaviour". Say which elements are evaluated: the top-10 nodes plus the viewpoint and the top-15 arcs (Definition~\ref{def:fidelity}). |

**Terminology.** "stakeholder", "end user" and "user" are used interchangeably throughout §4.3. Pick one.

> **Second pass 2026-11-12.**
> - **Resolved:** #22 ✅ ("Zhai et al.~\cite" is fixed at l.198).
> - **Still open:** the other 23. At their new line numbers:
>   - #1 l.6; #2 l.20; #3 l.51 / l.161; #4 l.61; #5 and #6 l.66; #7 l.92; #8 l.98;
>   - #9 l.109 ("two metrics", but three are listed);
>   - #10 l.111–126 (`center` + `\\`; "Root Mean Square" at l.109 vs "Root Mean Squared" at l.117);
>   - #11 l.122; #12 l.132; #13 l.160–161; #14 l.156; #15 l.160; #16 l.177; #17 l.179; #18 l.183;
>   - #19 l.185 (the U+22C5 heading also gives a 1.2 pt overfull box in the build); #20 l.187; #21 l.189;
>   - #23 l.156 "It's", l.179 "can't", l.200 "They're … they're"; #24 l.203.
> - **#14 is now weaker than first stated.** `f4dc3e3` removed the enqueued HOEG prior trial, so the
>   sweep is a plain grid. The only remaining "prior" is that Logistics excludes hidden 128/256, citing
>   HOEG §6.1 (`training.py` `sweep()` docstring). Suggested l.156 wording: "The grid's ranges follow
>   Smit et al.'s \cite{smit2024} finding that smaller hidden dimensions suit noisier data, which is why
>   128 and 256 were excluded for Logistics." Drop de Leoni & Volpato here unless they really informed
>   the grid.
> - **#15 is unchanged and still correct.** The final training (not the sweep) uses
>   `ReduceLROnPlateau` (`training.py:507`) and gradient clipping at 1.0 (`training.py:390`).

## Missing citations

| Where | What | Suggested key |
|---|---|---|
| l.143 | Adam | `kingma2015`: Kingma, D. P., & Ba, J. (2015). Adam: A method for stochastic optimization. ICLR. |
| l.137 / l.143 | AdamW | `loshchilov2019`: Loshchilov, I., & Hutter, F. (2019). Decoupled weight decay regularization. ICLR. |
| l.148 | Gradient boosting | `friedman2001`: Friedman, J. H. (2001). Greedy function approximation: A gradient boosting machine. Annals of Statistics 29(5), 1189–1232. |
| l.90 | PyG / `to_hetero` / HGTConv | `fey2019` (already in the bib, uncited) |

Optional: Optuna (Akiba et al., KDD 2019) for the grid search, and scikit-learn (Pedregosa et al., JMLR
2011) for the GBT. The bib details above are from general knowledge, so verify them before adding.

> **Second pass 2026-11-12.**
> - **Now cited:** `fey2019` ✅ (l.107).
> - ✅ **Resolved 2026-11-12:** the three entries below are now in `references.bib`. Was: **cited in the text but missing from `references.bib`** (◐): `kingma2015` (l.160),
>   `loshchilov2019` (l.154) and `friedman2001` (l.169). The build gives natbib "Citation … undefined"
>   warnings for all three, and they render as "[?]". See N1.

## New findings (second pass)

Found on 2026-11-12. Line numbers refer to the 203-line file. All are ✗.

| # | Line | Problem | Fix |
|---|---|---|---|
| N1 ✅ | 154, 160, 169 | **Resolved 2026-11-12:** entries added to `references.bib`; rebuild has 0 undefined citations. Was: **Three undefined citations** (`loshchilov2019`, `kingma2015`, `friedman2001`). The text cites them, but the bib entries were never added. The PDF shows "[?]" on pp. 39–40. | Add the three entries from "Missing citations" to `references.bib`, after verifying them. This is the highest-priority item here: it is visible on the page. |
| N2 ✅ | 154 | **Resolved 2026-11-12:** typo and splice fixed; 10⁻⁵ is now "the intended value" (true of the corrected sweep), so it no longer contradicts OM's 0.0. Why OM deploys 0.0 stays under M1. Was: "howeverm"; a comma splice; and "the value used in the final training ($10^{-5}$)" contradicts the table's OM wd 0.0. | See the M2 note. |
| N3 ✅ | 49, 59, 165 | **Resolved 2026-11-12:** `Section~\ref` at l.49/59 (l.165 in the M11 pass); l.59 "This KPI is trained". Was: Bare `\ref`: "described in \ref{sec:dataset_order_management}" renders as "described in 4.1.1", and "outlined in \ref{sec:model_choice}" likewise. At l.59, "These KPIs" refers to a single KPI. | `Section~\ref{…}`. At l.59: "This KPI is trained…". |
| N4 ✅ | 57, 196 | **Resolved 2026-11-12:** both splices replaced with semicolons. Was: Comma splices introduced by the M3 and M7 edits. | See the M3 and M7 notes. |
| N5 ✅ | 165–169 | **Resolved 2026-11-12:** k-dim described in Models; Results l.78 now lists four baselines. Was: The k-dim GNN is now a listed baseline but is never described. Results l.78 still says "three". | See the M11 note. |
| N6 | 130–160, 167 | **Re-sweep dependency.** After `f4dc3e3` and the in-progress re-sweep, the table, the AdamW narrative (l.154, l.160) and the baseline optimizer sentence (l.167) all describe the *old* protocol. CargoPickup's `model_params.json` already holds the new winner (24 / 10⁻² / AdamW), while its checkpoint and the table are still the old Adam / 10⁻³ model. | Don't patch these piecemeal. Once all five KPIs are re-swept and retrained, regenerate the table and rewrite l.154/160/167 together (M1 and M2 notes). |

## Equations carried over from the Preliminaries review

**M5 → this review's M9** (event encoding, after l.74). See above.

**M3, the training objective, at l.143** (`training.py:363–380`):
```latex
\mathcal{L}=\frac{1}{\sum_{x\in\mathcal{B}}|\mathcal{M}_x|}\sum_{x\in\mathcal{B}}\ \sum_{o\in\mathcal{M}_x}\bigl|\Phi_z(x)[o]-\tilde y_o\bigr|,
```
- 𝓑 is a mini-batch of prefixes;
- 𝓜ₓ is the set of masked (tracked) viewpoint nodes of prefix x;
- ỹ is the standardized label.

**M8, top-k Jaccard and Spearman ρ:** these go in Results next to `tab:global_stability`, not in this
chapter. The snippet is in `preliminaries_equations_review.md`.

## Cross-chapter consistency

| Claim elsewhere | Models | Status |
|---|---|---|
| Preliminaries l.40: target activities PayOrder, PackageDelivered, Depart, LoadToVehicle, EvaluateTruckExit | l.18, 49, 59 name the same five | ✓ (wording: M5) |
| Preliminaries l.160: "U and d are set per dataset in Chapter models" | not given | ✗ M8 |
| Preliminaries l.420–421: "Chapter models describes the selection procedure" (B, Δ_min, κ) | B and κ missing; argmin vs top-3 | ✗ M7 |
| Preliminaries `def:hgt`, `def:global_pool`, `def:proc_exec_impl` | never referenced | ✗ M8, M10, M12 |
| Related Works l.57: Smit et al. as "direct comparison baseline in the Models chapter" | k-dim GNN considered (l.89) but not a baseline (l.148) | ✗ M11 |
| Related Works: Zhai as counterfactual template; LORELEY row (RW review M6/M7) | l.177 makes LORELEY the template for candidate search | ✗ M7 |
| Results l.21: sweep picked 24 (PackageDelivered) and 256 (PayOrder) hidden | Table: 64 for both | ✗ M1 |
| Results l.18: sweep figure shows "four KPIs" | Five KPIs; CargoPickup has a sweep too (val 0.244) | note, Results-side |
| Results l.78: three baselines | l.148: three baselines | ✓ → **✗ (2nd pass)**: Models l.165 now lists four; Results l.74 caption and the figure say four, but l.78 still says three |
| Results l.79: prefix-depth check refers to `sec:models_baselines` | l.152 → l.164 | ✓ |

> **Second pass 2026-11-12.**
> - **Now ✓:** Preliminaries l.160 (U and d), via M8; Preliminaries l.420–421 (the selection
>   procedure), via M7; `def:hgt`, `def:global_pool` and `def:proc_exec_impl` are all referenced now
>   (l.107, l.181, l.70); Related Works l.57 (k-dim baseline), on the Models side via M11; the
>   LORELEY-as-template issue, via M7. Check the RW review M6/M7 LORELEY row separately.
> - **Still ✗:** Results l.21 (M1), now also dependent on the re-sweep. Results l.18–19 still say
>   "four KPIs" for the sweep figure.
> - **Newly ✗:** Results l.78 (three vs four baselines).

## Checked and correct (not flagged)

- Process descriptions (l.13–16, 43–47, 57): every activity named exists in the logs, apart from Fail to
  Load (M3).
- Dataset table events, objects, types and attributes ✓; CargoPickup 320 / 1680 / 5.4 / "over a
  quarter" ✓.
- Layer depths 2 / 3 / 4 / 2 and the l.51 reachability argument ✓ (config, `model_params.json`, Results
  l.23).
- Final table values match `model_params.json` exactly (the problem is their provenance; see M1).
- Epochs and patience: 100/10 for Logistics, 30/4 otherwise ✓ (`training.py:85–90`).
- HGT wrapper (per-type Linear → PReLU → L × [HGTConv, PReLU] → Linear on the viewpoint) ✓
  (`model_classes/HGT.py`).
- Homogeneous GCN: ReLU, mean pool, two-layer head, reused hidden size and layers ✓
  (`model_classes/REG_GNN.py`, `training.py:842–846`).
- The l.137 first weight-decay bug (0.001 in the sweep) ✓ (`_pre_fix_backup/model_params.json`).
- K chosen by the stakeholder ✓ (dashboard `top_k`); gradient → Shapley at trace level ✓; the NaN and
  soft-mask validation ✓.
- All citation keys used in the chapter resolve in `references.bib`.

## Priority for revision

**Second pass, 2026-11-12 (replaces the list below for what is still open):**
1. **N1:** add the three missing bib entries. These are visible "[?]" marks, and the fix is trivial.
2. **N2 / M2 leftovers:** the "howeverm" typo and the wd 10⁻⁵ vs 0.0 contradiction.
3. **M3 + M4:** Logistics 1,000 traces, the dataset caption, and the split table. These are still
   wrong numbers, and they do not depend on the re-sweep.
4. **M11 leftovers / N5:** describe the k-dim baseline, and fix Results l.78.
5. **M9:** the feature encoding and the l.55 sensor claim.
6. **N3, N4** and the minor items.
7. **M1 + N6:** wait for the re-sweep and retrain, then regenerate the table and rewrite l.154/160/167
   in one pass.

**First pass:**

1. **M1 + M2:** hyperparameter provenance and the AdamW rationale. They contradict Results, and an
   examiner will ask about them.
2. **M3 + M4:** Logistics traces (1,000) and the split table. These are wrong numbers.
3. **M7:** counterfactual selection. It contradicts Related Works and leaves Preliminaries' forward
   reference unanswered.
4. **M5, M6:** the KPI target and the EE edges. These are method descriptions that don't match the
   code.
5. **M8, M10, M11, M12:** references to the adopted Preliminaries definitions; baseline completeness.
6. **M9:** the feature encoding (with the equation).
7. Minor items, citations, typography.

## Compile check

All 13 LaTeX snippets above were appended to a scratchpad copy of `models.tex`, and the full thesis was
built with `latexmk -xelatex`:
- exit 0, with no LaTeX errors;
- the only undefined references are the ones this review asks you to create: `friedman2001` and
  `loshchilov2019` (new bib entries), and `tab:split_sizes` and `tab:exec_params` (new tables from M4
  and M8);
- `sec:models_training` is the new label from M1.

**Second-pass build (2026-11-12),** on a scratchpad copy of the current `latex_template/`, with
`latexmk -xelatex`:
- exit 0;
- there are no undefined `\ref`s; `tab:exec_params` now exists;
- **three undefined citations:** `loshchilov2019` (p. 39), and `kingma2015` and `friedman2001`
  (p. 40). See N1;
- one overfull box in `models.tex`: 1.2 pt at l.185, the `Gradient ⋅ Input` heading (minor #19);
- `sec:models_training` has still not been added (it is only needed if the M1 paragraph is used).
