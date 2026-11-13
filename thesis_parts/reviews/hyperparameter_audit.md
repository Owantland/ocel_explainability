# Hyperparameter audit: sweep vs deployed models

**Prompted by:** `models_review.md` M1, where the deployed configurations don't match the sweep winners.
**Date:** 2026-11-12.

**Method.** Everything was read-only:
- the Optuna DBs were opened through sqlite `mode=ro`;
- checkpoints were loaded only as state dicts;
- the validation passes only read data.

**Integrity.** `files/models/` and `files/config.yml` were hashed before and after (388 files), and
nothing changed. Nothing in the thesis was changed.

The scripts live in the session scratchpad (`sweep_audit.py`, `deployed_audit.py`, `val_check.py`). Their
raw output is in `sweep_audit.txt` and `deployed_audit.txt` there.

## Bottom line

1. **The sweep DBs are not what produced the deployed OM configurations.**
   - The two OM studies were re-run on 17–18 Jul 2026 only to draw `fig:hyper_sweep`
     (`thesis_scripts/hyperparameter_sweep_summary.py`).
   - That script's `resweep_with_guard()` (l.125–160) restores `model_params.json` whenever the
     re-sweep disagrees, "so the saved config stays consistent with the trained checkpoint".
   - **Both OM re-sweeps disagreed (256 and 24), and both were discarded.**
2. **OM's 64 / 2 layers / 2 heads / lr 10⁻³ are the regression defaults** (`training.py:101`
   `_DEFAULTS`), not a sweep result.
   - They were adopted on 2026-07-04 when the wd = 0.001 sweep bug was fixed
     (`docs/archive/EXPLAINABILITY_DEPTH.md:79, 95–107`).
   - The previous, buggy sweep picked 48/1 layer/1 head/0.01 and 8/2/1/0.01 (`_pre_fix_backup`).
3. **OM's weight decay 0.0** comes from the 2026-07-07 wd-0 experiments.
   - The deployed PackageDelivered checkpoint is **bit-identical** to
     `TimeFrom_Orders_to_PackageDelivered_wd0_experiment.pth`.
   - **Why wd = 0 was promoted is not recorded** in any doc, script docstring or memory note.
4. **Logistics' hidden size and depth are the sweep winners. The lr and the optimizer are later
   promotions**, and both are documented:
   - **Depart:** AdamW lr 0.005 seed 0 (bit-identical to `fullsearch_stage1/2_lr0.005_seed0`);
   - **LoadToVehicle:** AdamW lr 0.003 seed 3 (bit-identical to `fullsearch_stage2_lr0.003_seed3`);
   - both promotions are recorded in commit `000ddb0`, `docs/archive/OPEN_ISSUES_FEASIBILITY.md:231–234`
     and the memory notes.
5. **CargoPickup is the only KPI where table = sweep winner.**
6. **The sweep winners are close to ties everywhere.** The 1st→2nd margin is 0.1–2.6 % of val MAE, so
   "the sweep chose X" carries little weight in any case.
7. **New issues found by the audit:**
   - **CargoPickup's Silo projection is dead.** It decays every epoch (1.70 → 0.0 by epoch 12), so the
     model ignores the only IoT readings it is given.
   - **Two deployed checkpoints are their epoch-1 weights:** PayOrder and LoadToVehicle.
   - **The baselines were trained with older learning rates** than the HGT they are compared against.

## 1. What the sweeps found

**Fixed settings for every sweep** (`training.py:600–770`): Adam, wd 10⁻⁵, at most 30 epochs,
patience 4, 2 heads, `GridSampler` with `MedianPruner(n_warmup_steps=5)`, selection on pooled val MAE
(z-units). Values below are val MAE in z-units, and "trial #" is the Optuna trial number.

| Study | Dates | Grid | Trials (C/P/F/R) | Cells never finished | Winner (trial) | 2nd | Margin | Best on last-event |
|---|---|---|---|---|---|---|---|---|
| OM PayOrder | 17 Jul 19:46–23:52 | 8 h × 2 lr = 16 | 15/3/0/0 | none | **256, 10⁻³** (#7) 0.4244 | 8, 10⁻² (#17) 0.4274 | 0.70 % | not logged (older code) |
| OM PackageDelivered | 17 Jul 23:54 – 18 Jul 03:44 | 16 | 14/2/0/0 | **8, 10⁻²** (never run) | **24, 10⁻²** (#14) 0.7218 | 24, 10⁻³ (#5) 0.7227 | 0.12 % | not logged |
| Logistics Depart | 10 Jul 00:10–11:53 | 6 h × 2 lr × 3 L = 36 | 25/11/0/0 | 1 cell (the enqueued prior duplicated one) | **16, 10⁻², L3** (#32) 0.6472 | 8, 10⁻³, L3 (#35) 0.6589 | 1.82 % | not logged |
| Logistics LoadToVehicle | 25 Jul 16:31 – 26 Jul 13:43 | 36 | 23/12/2/0 | **64/10⁻³/L3** and **16/10⁻²/L4** (FAIL, never retried) | **48, 10⁻³, L4** (#24) 0.6413 | 16, 10⁻², L3 (#32) 0.6419 | **0.10 %** | 16, 10⁻³, L5 (#15) 0.0204 |
| CargoPickup | 13 Oct 19:04–20:15 | 16 | 8/8/1/0 | **16, 10⁻³** (FAIL) | **24, 10⁻³** (#5) 0.2438 | 64, 10⁻³ (#8) 0.2502 | 2.64 % | 64, 10⁻³ (#8) 0.1428 |
| Logistics TransportDocument → Depart (legacy) | 18 Jul | 36 | 4/0/0/1 (stale RUNNING) | 32 of 36 | (32, 10⁻³, L5) 0.6363 | — | — | — |

In the Trials column, C/P/F/R = COMPLETE/PRUNED/FAIL/RUNNING.

**Grid coverage:**
- OM PackageDelivered: 15 of 16 cells. Trial #0 is the enqueued prior (256/10⁻³), and #7 repeats it,
  so 8/10⁻² was never tried.
- Logistics Depart: 35 of 36 cells.
- LoadToVehicle: 34 of 36 cells.
- CargoPickup: 15 of 16 cells.

None of the missing cells is likely to change a conclusion, but the thesis says "grid search", which
implies full coverage.

**Selection metric.** The choice depends on the metric:
- LoadToVehicle: the last-event winner is a different configuration (16/10⁻³/L5).
- CargoPickup: the last-event winner is 64/10⁻³ rather than 24.

**Checked against the thesis figures:**
- **`fig:hyper_sweep`** (`thesis_scripts/hyperparameter_sweep_summary.py`) reads exactly these DBs,
  COMPLETE trials only. The CSV has 77 rows = 15 + 14 + 25 + 23 ✓.
- **It covers four KPIs.** CargoPickup is not in `MODELS`, so Results l.18's "four KPIs" is
  accurate, but the figure is missing the fifth KPI.
- **Results l.21:** "PackageDelivered … 24 hidden", "PayOrder … the maximum 256" ✓ match the DBs.
- **Results l.39 (LoadToVehicle):** "3 layers median 0.683 vs 0.721 of 4 layers" ✓ (COMPLETE-trial
  medians: L3 0.683 (n=8), L4 0.721 (n=8), L5 0.791 (n=7)).
- **Depart:** the medians are L3 0.670, L4 0.711, L5 0.816, consistent with "3 layers offers the
  lowest".

## 2. What the deployed models actually use

**Ground truth comes from three sources:**
- **architecture:** read from the state dicts (`lin_dict.*.weight` rows = hidden; the count of
  `convs.i` = layers; `p_rel` shape [1, 2] = 2 heads);
- **training settings:** read from the logs;
- **optimizer, wd and seed:** these are not stored in a checkpoint, so they come from an exact
  weight match against an experiment (`torch.equal` on every tensor) or from the documented
  promotion.

**Consistency checks:**
- **Reload:** each checkpoint was reloaded through `training.Modelling` with its `model_params.json`
  entry. Its validation MAE, recomputed, reproduces the training log's best epoch.
- **Dashboard:** the bundle `dist/ocel_dashboard_data_v1.tar.gz` ships byte-identical `.pth` files and
  `model_params.json`.

| KPI | `model_params.json` | From weights | Optimizer / lr / wd / seed (source) | Log: epochs run / best epoch / budget | Recomputed val MAE (pooled) vs log | Dates |
|---|---|---|---|---|---|---|
| OM PayOrder | 64 / 2 / 2 / 10⁻³ / wd 0.0 | 64 / 2 / 2 ✓ | Adam, 10⁻³, wd 0.0, seed 42. No experiment file matches; the values are taken from `model_params.json` and `EXPLAINABILITY_DEPTH.md:112` ("currently active … weight_decay=0.0", 7 Jul) | 5 / **1** / 30·4 | 0.4515 vs 0.4513 ✓ | `.pth` 19 Jul 05:38; log and `_norm.json` 11 Jul 04:51 (see note a) |
| OM PackageDelivered | 64 / 2 / 2 / 10⁻³ / wd 0.0 | 64 / 2 / 2 ✓ | Adam, 10⁻³, wd 0.0: **bit-identical to `*_wd0_experiment.pth`** (`experiments_archive/experiment_order_management_packagedelivered_wd0.py`); `_norm.json` records `weight_decay: 0.0` | 12 / 2 / 30·4 | 0.7350 vs 0.7371 (0.3 %; see note b) | all 7 Jul 03:50 |
| Logistics Depart | 16 / 3 / 2 / 0.005 / 10⁻⁵ / AdamW | 16 / 3 / 2 ✓ | AdamW, 0.005, 10⁻⁵, seed 0: **bit-identical to `fullsearch_stage1_lr0.005_seed0` and `fullsearch_stage2_lr0.005_seed0`**; promoted in commit `000ddb0` | 15 / 5 / 100·10 | 0.6409 vs 0.6409 ✓ | 5 Aug |
| Logistics LoadToVehicle | 48 / 4 / 2 / 0.003 / 10⁻⁵ / AdamW | 48 / 4 / 2 ✓ | AdamW, 0.003, 10⁻⁵, seed 3: **bit-identical to `fullsearch_stage2_lr0.003_seed3`** (10/10 seeds clean before promotion, `OPEN_ISSUES_FEASIBILITY.md:231–234`) | 11 / **1** / 100·10 | 0.6435 vs 0.6435 ✓ | 6 Aug |
| CargoPickup | 24 / 2 / 2 / 10⁻³ / 10⁻⁵ | 24 / 2 / 2 ✓ | Adam, 10⁻³, 10⁻⁵, seed 42 (sweep winner, trained right after the sweep) | 23 / 19 / 30·4 | 0.2476 vs 0.2476 ✓ | 13 Oct 20:25 |

**Notes:**
- **(a) PayOrder's `.pth` is eight days newer than its log.** Its weights still reproduce the log's
  epoch-1 validation MAE to 2×10⁻⁴. It is very likely the same run re-saved, but no record says what
  wrote the file on 19 Jul. Commits that day touch only the dashboard.
- **(b) PackageDelivered's small gap** is consistent with the graph cache being rebuilt after the run
  (`_packagedelivered_graphs_backup`). It is not a different model: the weights are bit-identical to
  the wd-0 experiment.

**Baselines.** Each baseline inherits the HGT's `model_params.json` *at the time it was trained*:
- **Hidden size and layers match the current values for all ten checkpoints.** Recovered from the
  weights: homo `lin1` is 64/64/16/48/24; k-dim `conv0` is 64/64/16/48/24; the layer counts are
  2/2/3/4/2.
- **Neither baseline uses AdamW.** Both use Adam unconditionally (`training.py:851, 1000`), with the
  HGT's lr and wd.
- **Their learning rates are older than the HGT's.** For Logistics, both baselines predate the AdamW
  promotions (5–6 Aug):
  - homo Depart: 10 Jul;
  - homo LoadToVehicle: 26 Jul;
  - k-dim, both KPIs: 1 Aug.

  `_pre_adamw_backup/model_params.json` shows Depart at lr 0.01 and LoadToVehicle at lr 0.001 before
  the promotions. The Logistics baselines were therefore trained with **lr 0.01 (Depart) and 0.001
  (LoadToVehicle)**, not 0.005/0.003. This is inferred from file dates plus the backup, because lr is
  not stored in a checkpoint. The thesis says the baselines "reuse the heterogeneous model's tuned
  values", which is true for the architecture but not for the optimizer or lr.

## 3. Sweep vs deployed vs thesis

| KPI | Sweep winner | Deployed (= Models table ✓) | Results l.21 | Verdict |
|---|---|---|---|---|
| OM PayOrder | 256 / 10⁻³ | 64 / 10⁻³ / wd 0 | 256 | **Post-sweep change.** The architecture is documented (the 4 Jul regression defaults after the wd bug fix; the figure-only re-sweep was discarded by design). wd = 0 is **undocumented**. |
| OM PackageDelivered | 24 / 10⁻² | 64 / 10⁻³ / wd 0 | 24 | **Post-sweep change.** As above; the deployed model is the wd-0 experiment. wd = 0 is **undocumented**. |
| Logistics Depart | 16 / 10⁻² / L3 | 16 / 0.005 / L3 / AdamW | (layers only) | **Post-sweep change, documented:** dead-projection fix via AdamW plus an lr re-tune (`000ddb0`). |
| Logistics LoadToVehicle | 48 / 10⁻³ / L4 | 48 / 0.003 / L4 / AdamW | (layers only) | **Post-sweep change, documented:** same fix, 10-seed promotion. |
| CargoPickup | 24 / 10⁻³ | 24 / 10⁻³ | not in the figure | **Matches the sweep.** |

## 4. New problems found during the audit

1. **The CargoPickup Silo input projection is dead.** `lin_dict.Silo.weight` has norm < 10⁻⁶ in the
   deployed checkpoint.
   - The training log's `norm_Silo` decays every epoch: 1.70, 0.88, 0.41, 0.17, 0.057, … 1.3×10⁻⁵
     (epoch 10), then 0.0 from epoch 12.
   - This is the same Adam + L2 pattern that AdamW fixed for Logistics (Mechanism B).
   - Silo's Temperature/Humidity are the only IoT readings the model sees (models review M9), so the
     model effectively uses **no** sensor data. That undercuts the reason CargoPickup was added, and it
     affects the explanation results for this KPI: Silo attributions are zero by construction.
   - **Suggested fix:** retrain with AdamW, as for Logistics, and check `norm_Silo`. This is a
     decision for you; nothing was retrained.
2. **Two deployed checkpoints are their epoch-1 weights.**
   - **PayOrder:** best epoch 1 of 5, val rising afterwards.
   - **LoadToVehicle:** best epoch 1 of 11, last-event val 0.047 at epoch 1, then rising to as much as
     1.85.
   - This is legitimate early stopping, but "the model was trained for 30/100 epochs" reads very
     differently from "the best checkpoint is the first epoch". It is worth one sentence in Models or
     Results; it is consistent with the train/val-gap discussion already in Results.
3. **The baseline learning rates are out of date** (Section 2). Either retrain the two Logistics
   baselines with the current lr (Adam), or say in the thesis that they were trained before the AdamW
   re-tune.
4. **The `fig:hyper_sweep` OM panels show figure-only re-sweeps.** They were run on 17 Jul with the
   post-fix code, *after* the deployed OM checkpoints were trained (4–11 Jul). They are a fair picture
   of the search space, but they are not the search that chose the deployed values. The thesis should
   say so (fix below).

## 5. Ready-to-paste fixes

**models.tex, replacing the M1 paragraph in `models_review.md`.** This version replaces the
`[reason]` placeholder:
```latex
The grid covered $\{8,16,24,32,48,64,128,256\}$ hidden channels ($\{8,\dots,64\}$ for Logistics) and learning rates $\{10^{-3},10^{-2}\}$, with two attention heads, Adam with weight decay $10^{-5}$, at most 30 epochs and a patience of 4; for Logistics the number of layers $\{3,4,5\}$ was searched jointly. Across all KPIs the best configurations were within 0.1--2.6\,\% of each other in validation MAE, so the search mainly ruled out poor regions (notably the higher learning rate combined with large hidden sizes) rather than identifying a single clear optimum. Table~\ref{tab:final_hyperparameters} reports the configurations that were finally deployed. For CargoPickup\_IoT this is the sweep's best configuration. For the two Logistics KPIs the sweep's hidden size and depth were kept, while the optimizer and learning rate were re-tuned afterwards to remove a training instability (Section~\ref{sec:models_training}). For Order Management, the models were retrained with the default configuration (64 hidden channels, learning rate $10^{-3}$) after the weight-decay error described below was corrected, and the weight decay was subsequently set to zero \textit{[reason --- not recorded; please supply]}; a later repetition of the sweep with the corrected code, shown in Fig.~\ref{fig:hyper_sweep}, favoured 256 (PayOrder) and 24 (PackageDelivered) hidden channels by margins below 1\,\%, and the deployed models were kept.
```
If you prefer not to describe the history, the shorter honest option is to drop "the sweep's winners"
framing entirely: "Table … reports the deployed configurations; the sweep (Fig. …) was used to
exclude unstable regions."

**results.tex l.21**, after "… the maximum 256 hidden dimensions.", add:
```latex
These are the configurations preferred by the sweep; as discussed in Section~\ref{sec:models_training}, the differences between the best settings are below 1\,\% and the deployed Order Management models use 64 hidden dimensions (Table~\ref{tab:final_hyperparameters}).
```

**models.tex l.150 (baselines)**, if the Logistics baselines are not retrained:
```latex
… its number of layers and hidden dimension are reused from the heterogeneous model's tuned values (Table~\ref{tab:final_hyperparameters}). Both baselines are trained with Adam; for Logistics they were trained before the heterogeneous model's switch to AdamW and therefore use the learning rates selected by the original sweep ($10^{-2}$ for Depart, $10^{-3}$ for LoadToVehicle).
```
The M1 paragraph compiles in the build check (see `models_review.md`, "Compile check"). The two new
snippets use only existing labels plus `sec:models_training`, which is the label M1 proposes.

## Open decisions for you

1. **The reason for OM wd = 0.** It is undocumented. Supply it, or present wd = 0 neutrally ("no weight
   decay was used for Order Management").
2. **Retrain CargoPickup with AdamW** (dead Silo projection)? This would change the CargoPickup
   numbers in Results.
3. **Retrain the Logistics baselines with the current lr**, or disclose it (snippet above)?
4. **Add CargoPickup to `fig:hyper_sweep`?** The sweep data already exists.
