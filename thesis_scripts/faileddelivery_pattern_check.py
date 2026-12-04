"""Is the global-Shapley bar "Events=FailedDelivery lowers time-to-PayOrder" a real pattern?

Order Management / TimeFrom_Orders_to_PayOrder. Read-only: nothing outside OUT_DIR is written.
Checks (numbers as in the plan):
  1.1 order level   -- total place->pay time, orders with vs without a FailedDelivery before pay
  1.2 prefix level  -- true remaining time of prefixes that contain label L vs matched prefixes
                       that don't (strata: 24 h elapsed bin x SendPackage-already-happened), plus
                       an OLS with progress controls; bootstrap CIs by order
  1.3 ordering      -- untrimmed SQLite log: does PayOrder come before or after the failure?
  1.4 SQLite check  -- (FailedDelivery, order) pairs rebuilt from SQLite vs ev_log.csv; orders
                       per failed package
  2.1 per-occurrence LOO from the existing window-0 run
  2.2 model on the test prefixes -- the 1.2 estimator on true, predicted and residual
  2.3 feature-group ablation of each L node (one-hot / clock / cyclic / c3 / o1 / whole row)
  2.4 in-distribution swap -- L's one-hot replaced by PackageDelivered's (FailedDelivery) or
                       SendPackage's (the others), timestamps kept
  3   disjoint-window stability of the bar
L = FailedDelivery, with PackageDelivered, ReorderItem, ItemOutOfStock as comparators.

Usage:  PYTHONPATH=. python3 thesis_scripts/faileddelivery_pattern_check.py [--data-only]
"""
import argparse
import os
import sqlite3

import numpy as np
import pandas as pd

DB = "files/databases/order_management.sqlite"
EV_LOG = "files/graph_structures/order_management/2000/ev_log.csv"
AGG = "files/explainer_outputs/order_management"
OUT_DIR = f"{AGG}/faileddelivery_check"
TASK_ID = "TimeFrom_Orders_to_PayOrder"
LABELS = ["FailedDelivery", "PackageDelivered", "ReorderItem", "ItemOutOfStock"]
SWAP_TO = {"FailedDelivery": "PackageDelivered"}  # others -> SendPackage
N_BOOT = 200
WINDOW_DIRS = {
    "flat": [f"{AGG}/aggregate_all_prefixes_flat_{TASK_ID}_revisit8"]
            + [f"{AGG}/aggregate_all_prefixes_flat_{TASK_ID}_revisit8_w{w}" for w in (1, 2, 3)],
    "norm_total": [f"{AGG}/aggregate_all_prefixes_flat_distinct_{TASK_ID}_revisit8_norm_total"]
                  + [f"{AGG}/aggregate_all_prefixes_flat_distinct_{TASK_ID}_revisit8_norm_total_w{w}"
                     for w in (1, 2, 3)],
}
OCC_CSV = f"{AGG}/aggregate_all_prefixes_flat_{TASK_ID}_revisit8_repro/loo_occurrences_nodes.csv"

report = []


def say(s=""):
    print(s)
    report.append(s)


# ---------------------------------------------------------------- data (no model)
def prefix_table(ev):
    """One row per prefix as the graphs see it: events strictly before the order's last PayOrder.
    Columns: order, elapsed_h, rem_h, n_events, has_<type> (cumulative)."""
    ev = ev.sort_values(["vwpnt_id", "timestamp"], kind="stable")
    pay = ev[ev.type == "PayOrder"].groupby("vwpnt_id").timestamp.max()
    ev = ev.merge(pay.rename("pay"), left_on="vwpnt_id", right_index=True)
    ev = ev[ev.timestamp < ev.pay].copy()
    start = ev.groupby("vwpnt_id").timestamp.transform("min")
    out = pd.DataFrame({
        "order": ev.vwpnt_id.values,
        "elapsed_h": ((ev.timestamp - start).dt.total_seconds() / 3600).values,
        "rem_h": ((ev.pay - ev.timestamp).dt.total_seconds() / 3600).values,
        "n_events": ev.groupby("vwpnt_id").cumcount().values + 1,
    })
    for t in LABELS + ["SendPackage"]:
        out[f"has_{t}"] = (ev.type == t).astype(int).groupby(ev.vwpnt_id.values).cumsum().values > 0
    return out


def _strat_diff(df, label, col):
    """Matched difference mean(col | has L) - mean(col | no L) within strata of 24 h elapsed
    bin x has_SendPackage, weighted by the treated count; strata with <3 rows in either arm
    are dropped. Returns (diff, n_treated_used)."""
    key = (df.elapsed_h.values // 24).astype(int) * 2
    if label != "SendPackage":
        key = key + df.has_SendPackage.values.astype(int)
    a = pd.DataFrame({"k": key, "t": df[f"has_{label}"].values, "y": df[col].values})
    m = a.groupby(["k", "t"]).y.agg(["mean", "size"]).unstack("t")
    if True not in m["size"].columns or False not in m["size"].columns:
        return float("nan"), 0
    ok = (m["size"][True] >= 3) & (m["size"][False] >= 3)
    w = m["size"][True][ok]
    if w.sum() == 0:
        return float("nan"), 0
    return float(((m["mean"][True] - m["mean"][False])[ok] * w).sum() / w.sum()), int(w.sum())


def _ols(df, label, col):
    """OLS coefficient of has_L on col, controlling for elapsed, elapsed^2, n_events and the
    stage flags SendPackage/PackageDelivered (minus L itself)."""
    ctrl = ["elapsed_h", "n_events"] + [f"has_{c}" for c in ("SendPackage", "PackageDelivered")
                                         if c != label]
    X = np.column_stack([np.ones(len(df)), df[f"has_{label}"].astype(float),
                         df.elapsed_h, df.elapsed_h ** 2 / 100, *[df[c].astype(float) for c in ctrl[1:]]])
    beta, *_ = np.linalg.lstsq(X, df[col].values, rcond=None)
    return beta[1]


def effect(df, label, col, rng):
    """Raw medians, matched diff and OLS coefficient, each matched/OLS with a 95% bootstrap CI
    over orders."""
    t = df[f"has_{label}"]
    res = dict(label=label, col=col, n_prefix_L=int(t.sum()), n_orders_L=df.order[t].nunique(),
               median_L=df[col][t].median(), median_noL=df[col][~t].median())
    res["matched"], res["matched_n"] = _strat_diff(df, label, col)
    res["ols"] = _ols(df, label, col)
    rows_of = list(df.reset_index(drop=True).groupby("order").indices.values())
    flat = df.reset_index(drop=True)
    boots = []
    for _ in range(N_BOOT):
        pick = rng.integers(0, len(rows_of), len(rows_of))
        b = flat.iloc[np.concatenate([rows_of[i] for i in pick])].reset_index(drop=True)
        boots.append((_strat_diff(b, label, col)[0], _ols(b, label, col)))
    boots = np.array(boots)
    res["matched_lo"], res["matched_hi"] = np.nanpercentile(boots[:, 0], [2.5, 97.5])
    res["ols_lo"], res["ols_hi"] = np.nanpercentile(boots[:, 1], [2.5, 97.5])
    return res


def fmt_effect(r):
    return (f"{r['label']:<17} {r['col']:<8} prefixes with L={r['n_prefix_L']:>5} "
            f"({r['n_orders_L']} orders) | median {r['median_L']:7.1f} vs {r['median_noL']:7.1f} h | "
            f"matched {r['matched']:+7.1f} h [{r['matched_lo']:+.1f}, {r['matched_hi']:+.1f}] | "
            f"OLS {r['ols']:+7.1f} h [{r['ols_lo']:+.1f}, {r['ols_hi']:+.1f}]")


def sqlite_log():
    """Untrimmed per-order log rebuilt from SQLite: (order, ocel_id, type, time). An event belongs
    to an order if it links the order directly or links one of its items ('comprises')."""
    con = sqlite3.connect(DB)
    tabs = [r[0] for r in con.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'event\\_%' ESCAPE '\\' "
        "AND name NOT IN ('event_object','event_map_type')")]
    times = pd.concat([pd.read_sql(f"SELECT ocel_id, ocel_time FROM {t}", con)
                       .assign(type=t[len("event_"):]) for t in tabs])
    eo = pd.read_sql("SELECT eo.ocel_event_id ev, eo.ocel_object_id ob, o.ocel_type ot "
                     "FROM event_object eo JOIN object o ON o.ocel_id = eo.ocel_object_id", con)
    comp = pd.read_sql("SELECT ocel_source_id ord, ocel_target_id ob FROM object_object "
                       "WHERE ocel_qualifier = 'comprises'", con)
    con.close()
    direct = eo[eo.ot == "orders"][["ev", "ob"]].rename(columns={"ob": "ord"})
    via = eo[eo.ot == "items"].merge(comp, on="ob")[["ev", "ord"]]
    link = pd.concat([direct, via]).drop_duplicates()
    log = link.merge(times, left_on="ev", right_on="ocel_id")
    log["time"] = pd.to_datetime(log.ocel_time)
    return log[["ord", "ev", "type", "time"]]


def data_checks(test_orders, rng):
    ev = pd.read_csv(EV_LOG, parse_dates=["timestamp"])
    pre = prefix_table(ev)

    say("## 1.1 Order level: place -> pay time")
    start = ev.groupby("vwpnt_id").timestamp.min()
    pay = ev[ev.type == "PayOrder"].groupby("vwpnt_id").timestamp.max()
    dur = (pay - start).dt.total_seconds() / 3600
    fd_orders = set(pre.order[pre.has_FailedDelivery])
    from scipy.stats import mannwhitneyu
    for name, ids in [("all orders", dur.index), ("test split", [o for o in dur.index if o in test_orders])]:
        if len(ids) == 0:
            continue
        d = dur.loc[ids]
        m = d.index.isin(fd_orders)
        p = mannwhitneyu(d[m], d[~m]).pvalue
        say(f"- {name}: {m.sum()} with a FailedDelivery before pay, median {d[m].median():.1f} h; "
            f"{(~m).sum()} without, median {d[~m].median():.1f} h (Mann-Whitney p = {p:.3g})")

    say("\n## 1.2 Prefix level: true remaining time to PayOrder, prefixes containing L vs not")
    say("matched = within 24 h elapsed bin x SendPackage-done; OLS controls elapsed, elapsed^2, "
        "n_events, SendPackage/PackageDelivered done. 95% bootstrap CI over orders.\n")
    rows = []
    for scope, df in [("all", pre), ("test", pre[pre.order.isin(test_orders)])]:
        if df.empty:
            continue
        say(f"### {scope} orders ({df.order.nunique()} orders, {len(df)} prefixes)")
        say("```")
        for L in LABELS:
            r = effect(df, L, "rem_h", rng)
            r["scope"] = scope
            rows.append(r)
            say(fmt_effect(r))
        say("```")
    pd.DataFrame(rows).to_csv(f"{OUT_DIR}/1_2_prefix_effects.csv", index=False)

    say("\n## 1.3 Ordering in the untrimmed SQLite log (orders with a FailedDelivery)")
    log = sqlite_log()
    pay_t = log[log.type == "PayOrder"].groupby("ord").time.max()
    fd = log[log.type == "FailedDelivery"].merge(pay_t.rename("pay"), left_on="ord", right_index=True)
    first_fd = fd.groupby("ord").time.min()
    before = (first_fd < pay_t.loc[first_fd.index]).sum()
    say(f"- {len(first_fd)} orders have any FailedDelivery; for {before} the first failure comes "
        f"before PayOrder (kept in their prefixes), for {len(first_fd) - before} after (cut).")
    # When does payment come relative to the delivery attempts?
    deliv = log[log.type == "PackageDelivered"].groupby("ord").time.max()
    both = pay_t.index.intersection(deliv.index)
    say(f"- Orders with a delivered package: {len(both)}; payment after the last delivery in "
        f"{(pay_t[both] > deliv[both]).mean():.0%} of them.")
    rem_after_fd = (pay_t.loc[first_fd.index] - first_fd).dt.total_seconds() / 3600
    say(f"- Time from first failure to payment (when failure precedes payment): median "
        f"{rem_after_fd[rem_after_fd > 0].median():.1f} h.")

    say("\n## 1.4 SQLite vs ev_log.csv")
    pairs_db = fd[fd.time < fd.pay][["ord", "ev"]].drop_duplicates()
    pairs_log = ev[(ev.type == "FailedDelivery")][["vwpnt_id", "ocel_id"]]
    say(f"- (FailedDelivery, order) pairs: SQLite before-pay {len(pairs_db)}, SQLite all "
        f"{len(fd[['ord', 'ev']].drop_duplicates())}, ev_log.csv {len(pairs_log)} "
        f"(distinct FailedDelivery events in ev_log: {pairs_log.ocel_id.nunique()}).")
    per_ev = fd[["ord", "ev"]].drop_duplicates().groupby("ev").ord.nunique()
    say(f"- Orders per failed delivery event: median {per_ev.median():.0f}, mean {per_ev.mean():.2f}, "
        f"max {per_ev.max()}; share of FailedDelivery events touching >1 order: "
        f"{(per_ev > 1).mean():.0%}.")
    multi = set(fd[fd.ev.isin(per_ev[per_ev > 1].index)].ord)
    vw2ob = ev.groupby("vwpnt_id").ob_id.first()  # ev_log's int order index -> SQLite 'o-...' id
    d_fd = dur.loc[[o for o in dur.index if o in fd_orders]]
    shared = d_fd.index.map(lambda o: vw2ob[o] in multi).values.astype(bool)
    say(f"- Orders with a failure before pay whose failed package is shared with another order: "
        f"{shared.sum()}/{len(d_fd)}; median place->pay shared {d_fd[shared].median():.1f} h vs "
        f"not shared {d_fd[~shared].median():.1f} h.")
    return pre


# ---------------------------------------------------------------- model
def model_checks(e, rng):
    import torch
    vp = e.kpi_viewpoint
    fn = e.feature_names["Events"]
    n_types = fn.index("elapsed_h")
    groups = {
        "one-hot type": list(range(n_types)),
        "clock (elapsed, waiting)": [fn.index("elapsed_h"), fn.index("waiting_h")],
        "cyclic hour/dow": [fn.index(c) for c in ("hour_sin", "hour_cos", "dow_sin", "dow_cos")],
        "c3 activity counts": [i for i, c in enumerate(fn) if c.startswith("c3_")],
        "o1 object counts": [i for i, c in enumerate(fn) if c.startswith("o1_")],
        "whole row (= LOO)": list(range(len(fn))),
    }
    mean, std = (t.cpu() for t in e.node_feat_stats["Events"])

    def onehot_z(name):
        raw = torch.zeros(len(fn))
        raw[fn.index(name)] = 1.0
        return ((raw - mean) / std)[:n_types]

    graphs = [g for g in e.test_data if g[vp].y.shape[0] > 0]
    last = [g for g in e.test_data if g[vp]["last_event"][0].item()]
    window0 = {int(g[vp]["id"][0].item()) for g in last[:50]}

    say("\n## 2.2 Model on the test prefixes (true vs predicted remaining time)")
    rows, per_graph = [], []
    for g in graphs:
        el, tot = e._prefix_times(g)
        idx_by_type = e._decode_event_types_with_indices(g)
        pred = e._predict_value_for_graph(g, 0) / 3600
        per_graph.append((g, idx_by_type, pred))
        r = dict(order=int(g[vp]["id"][0].item()), elapsed_h=el, rem_h=tot - el, pred_h=pred,
                 n_events=g["Events"].num_nodes)
        for t in LABELS + ["SendPackage"]:
            r[f"has_{t}"] = len(idx_by_type.get(t, [])) > 0
        rows.append(r)
    df = pd.DataFrame(rows)
    df["resid_h"] = df.pred_h - df.rem_h
    df.to_csv(f"{OUT_DIR}/2_2_test_prefixes.csv", index=False)
    say(f"{df.order.nunique()} test orders, {len(df)} prefixes. "
        f"Overall MAE {df.resid_h.abs().mean():.1f} h, mean residual {df.resid_h.mean():+.1f} h.\n")
    say("```")
    eff = []
    for L in LABELS:
        for col in ("rem_h", "pred_h", "resid_h"):
            r = effect(df, L, col, rng)
            eff.append(r)
            say(fmt_effect(r))
        say("")
    say("```")
    pd.DataFrame(eff).to_csv(f"{OUT_DIR}/2_2_model_effects.csv", index=False)

    say("\n## 2.3 / 2.4 Ablation of each L node on every test prefix that contains one")
    say("shift = prediction(full) - prediction(perturbed), hours; negative = the part lowers the "
        "prediction (same sign as the Shapley bars). Feature groups are zeroed in z-space, as the "
        "explainer does. swap = one-hot changed to another event type, everything else kept.\n")
    abl = []
    for g, idx_by_type, pred in per_graph:
        oid = int(g[vp]["id"][0].item())
        for L in LABELS:
            target = SWAP_TO.get(L, "SendPackage")
            for i in idx_by_type.get(L, []):
                rec = dict(label=L, order=oid, in_window0=oid in window0, node=i,
                           elapsed_h=e._prefix_times(g)[0], full_h=pred)
                for gname, cols in groups.items():
                    p = g.clone()
                    p["Events"].x[i, cols] = 0.0
                    rec[gname] = pred - e._predict_value_for_graph(g, 0, perturbed_graph=p) / 3600
                p = g.clone()
                p["Events"].x[i, :n_types] = onehot_z(target)
                rec[f"swap->{target}"] = pred - e._predict_value_for_graph(g, 0, perturbed_graph=p) / 3600
                abl.append(rec)
    abl = pd.DataFrame(abl)
    abl.to_csv(f"{OUT_DIR}/2_3_ablation_occurrences.csv", index=False)
    cols = list(groups) + [c for c in abl.columns if c.startswith("swap->")]
    summ = abl.groupby("label")[cols].mean().reindex(LABELS)
    summ.insert(0, "n_orders", abl.groupby("label").order.nunique())
    summ.insert(0, "n_nodes", abl.groupby("label").size())
    summ.to_csv(f"{OUT_DIR}/2_3_ablation_summary.csv")
    say("Mean shift (h), all test prefixes:")
    say("```\n" + summ.round(1).to_string() + "\n```")
    w0 = abl[abl.in_window0].groupby("label")[cols].mean().reindex(LABELS)
    say("Same, window-0 executions only (the 50 the figure uses):")
    say("```\n" + w0.round(1).to_string() + "\n```")
    # How much of each L's whole-row shift do its single groups add up to (interaction check)
    single = [c for c in groups if c != "whole row (= LOO)"]
    say("Sum of single-group shifts vs whole-row shift (all prefixes): " + ", ".join(
        f"{L} {summ.loc[L, single].sum():+.1f} vs {summ.loc[L, 'whole row (= LOO)']:+.1f}"
        for L in LABELS if L in summ.index and not np.isnan(summ.loc[L, 'n_nodes'])))
    fd_w = abl[(abl.label == "FailedDelivery")]
    by_o = fd_w.groupby("order")["whole row (= LOO)"].agg(["size", "mean"])
    say(f"\nFailedDelivery whole-row shift by order (all test): {len(by_o)} orders, "
        f"{(by_o['mean'] < 0).sum()} with a negative mean; Spearman(shift, elapsed) = "
        f"{fd_w['whole row (= LOO)'].corr(fd_w.elapsed_h, method='spearman'):+.2f}.")
    return graphs, last, abl


def occurrence_checks(e, last, abl):
    say("\n## 2.1 Per-occurrence LOO, existing window-0 run")
    occ = pd.read_csv(OCC_CSV)
    o = occ[occ.label == "Events=FailedDelivery"]
    by = o.groupby("order_id").raw_shift_h.agg(["size", "sum", "mean"]).sort_values("sum")
    tot = by["sum"].sum()
    say(f"- {len(o)} occurrences in {len(by)} executions, mean {o.raw_shift_h.mean():+.1f} h, "
        f"{(o.raw_shift_h < 0).mean():.0%} negative.")
    say(f"- Largest single execution's share of the summed shift: {by['sum'].iloc[0] / tot:.0%} "
        f"(order {by.index[0]}); top 2: {by['sum'].iloc[:2].sum() / tot:.0%}. "
        f"Executions with a negative mean: {(by['mean'] < 0).sum()}/{len(by)}.")
    say(f"- Spearman(shift, elapsed_h) = {o.raw_shift_h.corr(o.elapsed_h, method='spearman'):+.2f}, "
        f"Spearman(shift, total_h) = {o.raw_shift_h.corr(o.total_h, method='spearman'):+.2f}.")
    by.to_csv(f"{OUT_DIR}/2_1_fd_loo_by_execution.csv")

    # Sanity check: our whole-row ablation should reproduce these LOO shifts (same graphs).
    vp = e.kpi_viewpoint
    exec_ids = {int(g[vp]["id"][0].item()) for g in last[:50]}
    sample = [g for g in e.test_data if int(g[vp]["id"][0].item()) in exec_ids and g[vp].y.shape[0] > 0]
    ours = []
    for t, grp in o.groupby("trace_idx"):
        g = sample[t]
        nodes = e._decode_event_types_with_indices(g).get("FailedDelivery", [])
        base = e._predict_value_for_graph(g, 0)
        s = []
        for i in nodes:
            p = g.clone()
            p["Events"].x[i] = 0.0
            s.append((base - e._predict_value_for_graph(g, 0, perturbed_graph=p)) / 3600)
        ours.append((t, grp.raw_shift_h.sort_values().values, np.sort(s)))
    ok = all(len(a) == len(b) and np.allclose(a, b, atol=0.05) for _, a, b in ours)
    worst = max((np.abs(a - b).max() for _, a, b in ours if len(a) == len(b)), default=float("nan"))
    say(f"- Sanity check, whole-row re-ablation vs stored LOO on the same {len(ours)} prefixes: "
        f"{'MATCH' if ok else 'MISMATCH'} (max abs diff {worst:.3f} h).")


def stability():
    say("\n## 3. Disjoint-window stability of the bar (window 0 = the figure)")
    for method, dirs in WINDOW_DIRS.items():
        cells = []
        for w, d in enumerate(dirs):
            bars = pd.read_csv(f"{d}/aggregate_explanation_bars.csv")
            bars["rank"] = bars.mean_signed_shift.abs().rank(ascending=False, method="first").astype(int)
            loo = pd.read_csv(f"{d}/loo_pooled_nodes.csv").set_index("label")
            parts = []
            for L in LABELS:
                r = bars[bars.label == f"Events={L}"]
                sup = loo.loc[f"Events={L}"] if f"Events={L}" in loo.index else None
                parts.append(f"{L} " + (f"#{int(r['rank'].iloc[0])} {r.mean_signed_shift.iloc[0]:+.3g}"
                                        if len(r) else "not in top 20")
                             + (f" ({int(sup.n_executions)} ex)" if sup is not None else ""))
            cells.append(f"  - w{w}: " + "; ".join(parts))
        say(f"- {method}:")
        for c in cells:
            say(c)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-only", action="store_true")
    args = ap.parse_args()
    os.makedirs(OUT_DIR, exist_ok=True)
    rng = np.random.default_rng(0)
    say("# FailedDelivery -> PayOrder: data, model and explanation checks\n")
    e = None
    test_orders = set()
    if not args.data_only:
        import torch
        import explainer as exp
        e = exp.Explainer("order_management", 2000)
        if e.task_id != TASK_ID:
            raise SystemExit(f"config.yml points at {e.task_id}, expected {TASK_ID}")
        e.model.load_state_dict(torch.load(e.model_path, weights_only=False))
        e.model.eval()
        test_orders = {int(g[e.kpi_viewpoint]["id"][0].item()) for g in e.test_data}
    data_checks(test_orders, rng)
    if e is not None:
        _, last, abl = model_checks(e, rng)
        occurrence_checks(e, last, abl)
    stability()
    with open(f"{OUT_DIR}/REPORT.md", "w") as f:
        f.write("\n".join(report) + "\n")
    print(f"\nWrote {OUT_DIR}/REPORT.md")


if __name__ == "__main__":
    main()
