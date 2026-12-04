# Re-sweep crash, 2026-11-12 19:23 (local time)

**Status: annotated, not yet fixed or resumed.**

## What happened

- `iot_evaluatetruckexit` finished (rc=0). Its winner is 24 / 0.01 / AdamW, and it has already been
  written to `model_params.json`. The checkpoint has not been retrained yet.
- `om_payorder` was killed during trial 1 (hidden=32, lr=1e-3). Trial 0 is saved in the study DB. Trial
  1 is stuck at RUNNING; on resume it is marked FAIL and re-run.
- `om_packagedelivered`, `logistics_depart` and `logistics_loadtovehicle` never started.

## Cause

The sweep's Python process reached a **56.3 GB memory footprint** on a 16 GB Mac. Swap thrashing made
PyCharm hang for 673 s, and PyCharm then terminated. Claude Code was running in PyCharm's terminal, so
it died too, and took the background sweep with it.

Evidence: `/Library/Logs/DiagnosticReports/pycharm_2026-11-12-192328_Ottos-MacBook-Pro-2107.hang`.

The leak source is unconfirmed. The suspect is MPS allocator growth across epochs and trials:
`sweep()` never calls `torch.mps.empty_cache()` or `gc.collect()`. Epochs slowed from about 5 min to
about 20 min before the crash.

## Before resuming

1. Remove the `iot_evaluatetruckexit` line from `run_sweeps.sh`.
2. Free memory between trials in `objective()`.
3. Run detached (`nohup` or `tmux`), outside PyCharm.
4. Watch RSS during the first PayOrder epoch.
