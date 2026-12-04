"""Appendix A examples: every explainability method on a further execution of every KPI.

The Results chapter shows the perturbation method on four KPIs, and the gradient,
counterfactual and metrics methods on PayOrder only. This script produces, for each of the
five KPIs (dashboard/kpis.py slugs), four figures for one *other* execution:
  perturbation   node and edge Shapley bars (LOO-identified), +-1 std over the permutations
  gradient       viewpoint-feature Shapley vs. InputXGradient vs. IntegratedGradients
  counterfactual union graph + dissimilarity breakdown + candidates table (4-5-event prefix)
  metrics        full / Fidelity+ / Fidelity- graphs + metrics table

Selection (--select), recorded in thesis_parts/figures_tables/appendix/selection.json:
  * main execution: among the last-event test prefixes, the execution at the MEDIAN true
    remaining time (Results uses the 80th percentile), skipping that KPI's Results order;
  * counterfactual: same settings as Results (Delta_min = 0, top-ranked candidate), both
    prefixes with 4-5 events and a union graph with nodes only in the query and only in the
    CF. The main execution's own 4- and 5-event prefixes are tried first, then test ids in
    ascending order (excluding 1766 and 1771, already used in Results/cf_union_examples).

Nothing here writes the Results showcase JSONs/PNGs: every output goes to
thesis_parts/figures_tables/appendix/ (copied to latex_template/figures/appendix/ by --render).

Usage (one KPI per process, to keep memory bounded):
    PYTHONPATH=. python3 thesis_scripts/appendix_examples.py --select --kpi om_payorder
    PYTHONPATH=. python3 thesis_scripts/appendix_examples.py --collect --kpi om_payorder
    PYTHONPATH=. python3 thesis_scripts/appendix_examples.py --render
"""
import argparse
import json
import os
import random
import shutil
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
from matplotlib.ticker import MaxNLocator  # noqa: E402
import pandas as pd  # noqa: E402

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dashboard import kpis  # noqa: E402
import cf_union_graph_examples as cfx  # noqa: E402
import counterfactual_showcase as cfs  # noqa: E402
import explanation_quality_showcase as eqs  # noqa: E402
import gradient_shapley_comparison_showcase as gsc  # noqa: E402

OUT_DIR = "thesis_parts/figures_tables/appendix"
BUILD_DIR = "thesis_parts/latex_template/figures/appendix"
SELECTION_PATH = os.path.join(OUT_DIR, "selection.json")

SEED = 0
TOP_K = 8          # Shapley-quantified candidates per element kind; = bars per panel (Fig 5.10/5.11)
N_SAMPLES = 100
WHISKER_KW = dict(ecolor="black", elinewidth=0.8, capsize=2.5, alpha=0.7)
CF_EVENT_RANGE = (4, 5)
CF_EXCLUDE = {1766, 1771}

# Orders already used as worked examples in the Results chapter.
RESULTS_ORDERS = {'om_payorder': 1801, 'om_packagedelivered': 1935,
                  'logistics_depart': 959, 'logistics_loadtovehicle': 911,
                  'iot_evaluatetruckexit': None}
# Short labels for figure titles ("[Dataset] / [Object] -> [KPI Event]", as in Results).
LABELS = {'om_payorder': "Order Management / Orders → PayOrder",
          'om_packagedelivered': "Order Management / Orders → PackageDelivered",
          'logistics_depart': "Logistics / CustomerOrder → Depart",
          'logistics_loadtovehicle': "Logistics / CustomerOrder → LoadToVehicle",
          'iot_evaluatetruckexit': "CargoPickup_IoT / Pickupplan → EvaluateTruckExit"}
# Depart's live graph_structures folder holds LoadToVehicle's ocel.csv (see
# refresh_single_trace_std_figures.py); decode Depart identifiers from its own backup.
# Feature names the Explainer lacks: CargoPickup_IoT's Truck nodes carry the one-hot weigh-check
# status of files/config.yml's role_encoding (Truck: 'Is_normal'), categories in the alphabetical
# order ocel_generator._build_role_encodings() uses.
FALLBACK_FEATURE_NAMES = {'Truck': ["weigh check: abnormal", "weigh check: normal"]}
OCEL_OVERRIDE = {'logistics_depart':
                 "files/graph_structures/logistics/1000_customerorder_depart_backup/ocel.csv"}


def _explainer(slug):
    e = kpis.make_explainer(slug)
    if slug in OCEL_OVERRIDE:
        e._ocel_df = pd.read_csv(OCEL_OVERRIDE[slug])
    return e


def _hours(e, z):
    return (z * e.target_std.item() + e.target_mean.item()) / 3600.0


def _load_json(path):
    if os.path.exists(path):
        with open(path) as f:
            return json.load(f)
    return {}


def _save_json(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w') as f:
        json.dump(data, f, indent=2, default=lambda o: o.item() if hasattr(o, 'item') else str(o))


# ----------------------------------------------------------------------------- select
def select(slug):
    e = _explainer(slug)
    vp = e.kpi_viewpoint
    last = [(int(g[vp].id[0].item()), _hours(e, g[vp].y[0].item()))
            for g in e.test_data if bool(g[vp].last_event[0].item())]
    last.sort(key=lambda r: (r[1], r[0]))
    candidates = [r for r in last if r[0] != RESULTS_ORDERS[slug]]
    oid, true_h = candidates[len(candidates) // 2]
    print(f"{slug}: {len(last)} last-event test executions; median pick = #{oid} "
          f"(true {true_h:.1f} h)")

    cfx._memoize_predictions(e)
    depths = {}
    for g in e.test_data:
        depths.setdefault(int(g[vp]['id'][0].item()), set()).add(cfx._n_events(g))

    def try_query(q, n):
        res = e.find_counterfactuals(q, n_results=3, n_events=n, min_gap_hours=0.0)
        if not res:
            return None
        r = res[0]
        if CF_EVENT_RANGE[0] <= r['n_events'] <= CF_EVENT_RANGE[1] and cfx._shows_both_sides(e, q, n, r):
            return r
        return None

    cf_pick, rule = None, None
    for n in CF_EVENT_RANGE:
        if n in depths.get(oid, ()):
            r = try_query(oid, n)
            if r is not None:
                cf_pick, rule = (oid, n, r), "same execution as the other three methods"
                break
    if cf_pick is None:
        tried = 0
        for q in sorted(depths):
            if q in CF_EXCLUDE or q == oid:
                continue
            for n in CF_EVENT_RANGE:
                if n not in depths[q]:
                    continue
                tried += 1
                r = try_query(q, n)
                if r is not None:
                    cf_pick, rule = (q, n, r), "first test execution (ascending id) that qualifies"
                    break
            if cf_pick is not None or tried >= 300:
                break
    if cf_pick is None:
        raise SystemExit(f"{slug}: no qualifying counterfactual query found")
    q, n, r = cf_pick
    print(f"{slug}: CF query #{q} ({n} events) -> #{r['order_id']} ({r['n_events']} events), rule: {rule}")

    sel = _load_json(SELECTION_PATH)
    sel[slug] = {'order_id': oid, 'true_hours': true_h, 'n_last_event_executions': len(last),
                 'cf_query_id': q, 'cf_query_events': n, 'cf_id': int(r['order_id']),
                 'cf_events': int(r['n_events']), 'cf_rule': rule}
    _save_json(SELECTION_PATH, sel)


# ---------------------------------------------------------------------------- collect
def collect(slug):
    sel = _load_json(SELECTION_PATH)[slug]
    oid = sel['order_id']
    e = _explainer(slug)
    vp = e.kpi_viewpoint
    kdir = os.path.join(OUT_DIR, slug)
    os.makedirs(kdir, exist_ok=True)
    data = {'kpi': slug, 'label': LABELS[slug], 'order_id': oid, 'true_hours': sel['true_hours'],
            'seed': SEED, 'n_samples': N_SAMPLES, 'top_k': TOP_K}

    # 1. perturbation (LOO identifies, Shapley quantifies) -- also yields the metrics.
    random.seed(SEED)
    result = e.explain_trace_shapley(oid, top_k=TOP_K, n_samples=N_SAMPLES,
                                     save_dir=os.path.join(kdir, "trace"))
    graph = e._locate_test_graph(oid, None)
    id_map = e._decode_all_identifiers(graph, oid, None)
    # CargoPickup_IoT's Pickupplan decodes to its only feature column ('n_items') instead of
    # an object id (_decode_ocel_ids bug, single-column viewpoint); label it by execution id.
    if id_map.get((vp, 0)) in e.feature_names.get(vp, []):
        id_map[(vp, 0)] = f"#{oid}"
    data['predicted_hours'] = result['predicted_hours']
    data['n_events'] = result['n_events']

    node_sd = {(nt, int(i)): sd / 3600.0 for nt, i, sd in result['node_shapley_std']}
    nodes = sorted(result['node_importances'], key=lambda t: abs(t[4]), reverse=True)[:TOP_K]
    data['nodes'] = [{'label': f"{nt}: {id_map.get((nt, int(i)), f'{nt}#{i}')}",
                      'signed_hours': signed / 3600.0, 'std_hours': node_sd.get((nt, int(i)), 0.0)}
                     for nt, i, _shift, _large, signed in nodes]
    edge_sd = {(tuple(et), int(ei)): sd / 3600.0 for et, ei, sd in result['edge_shapley_std']}
    edges, seen = [], {}
    for et, ei, _shift, _large, signed in result['edge_importances'][:TOP_K]:
        src, dst = graph[et].edge_index[:, ei].tolist()
        lab = (f"{et[0]} {id_map.get((et[0], src), f'#{src}')} → "
               f"{et[2]} {id_map.get((et[2], dst), f'#{dst}')}")
        seen[lab] = seen.get(lab, 0) + 1
        if seen[lab] > 1:  # parallel arcs between the same two objects
            lab = f"{lab} (arc {seen[lab]})"
        edges.append({'label': lab, 'signed_hours': signed / 3600.0,
                      'std_hours': edge_sd.get((tuple(et), int(ei)), 0.0)})
    data['edges'] = edges

    # 2. gradient: viewpoint features, Shapley vs. the two gradient methods.
    ig = e.explain_trace_ig(oid, methods=('InputXGradient', 'IntegratedGradients'),
                            save_dir=os.path.join(kdir, "ig"))
    names = e.feature_names.get(vp, [])
    data['viewpoint'] = vp
    data['feature_names'] = list(names)
    data['seed_feats'] = [[int(f), float(sh), bool(lg), float(sg)]
                          for f, sh, lg, sg in result['seed_feature_importances']]
    data['gradient'] = {m: [float(v) for v in np.asarray(ig[m]['signed'][vp]).ravel()]
                        for m in ('InputXGradient', 'IntegratedGradients')}

    # 2b. the top-ranked node: the gradient method identifies its most important features
    # (|InputXGradient| on that node instance), Shapley quantifies them -- the feature flow of
    # Models Sec. "gradient/feature-based explanation". Needed because the Logistics and
    # CargoPickup_IoT viewpoints carry a single feature.
    top_nt, top_ni = result['node_importances'][0][0], int(result['node_importances'][0][1])
    masks = {m: e._compute_attribution_for_graph(graph, method=m)
             for m in ('InputXGradient', 'IntegratedGradients')}
    ixg_row = np.asarray(masks['InputXGradient'][top_nt][top_ni]).ravel()
    xrow = graph[top_nt].x[top_ni].detach().cpu().numpy()
    cand = [int(f) for f in np.argsort(-np.abs(ixg_row)) if xrow[f] != 0.0][:5]
    base_val = e._predict_value_for_graph(graph, 0)
    random.seed(SEED)
    top_sh = e.shapley_feature_importance_for_node(graph, top_nt, top_ni, base_val, 0,
                                                   feature_indices=cand, n_samples=N_SAMPLES)
    data['top_node'] = {
        'type': top_nt, 'idx': top_ni,
        'label': f"{top_nt}: {id_map.get((top_nt, top_ni), f'#{top_ni}')}",
        'feature_names': list(e.feature_names.get(top_nt, [])),
        'shapley': [[int(f), abs(float(v)), False, float(v)] for f, v in top_sh.items()],
        'gradient': {m: [float(v) for v in np.asarray(masks[m][top_nt][top_ni]).ravel()]
                     for m in masks},
    }

    # 3. metrics: rebuild the three graphs behind Fidelity+/- and self-check them.
    metrics = result['metrics']
    base = e._predict_value_for_graph(graph, 0)
    ex_nodes, ex_edges = eqs._build_explanation_sets(result['node_importances'],
                                                     result['edge_importances'], vp, 0)
    comp = eqs._build_complement(graph, ex_nodes, ex_edges, e.device)
    sub = eqs._build_subgraph(graph, ex_nodes, ex_edges, e.device)
    p_comp = e._predict_value_for_graph(graph, 0, perturbed_graph=comp)
    p_sub = e._predict_value_for_graph(graph, 0, perturbed_graph=sub)
    fp, fm = abs(base - p_comp) / 3600.0, abs(base - p_sub) / 3600.0
    # 1e-3 h (3.6 s): predictions are float32 seconds, so a rebuilt graph can differ from
    # the one evaluate_explanation_quality() built by a few hundredths of a second.
    assert abs(fp - metrics['fidelity_plus']) < 1e-3 and abs(fm - metrics['fidelity_minus']) < 1e-3, \
        (fp, fm, metrics)
    print(f"Metrics self-check passed ({fp:.2f} h / {fm:.2f} h)")
    n_nodes = sum(graph[nt].x.size(0) for nt in graph.node_types)
    n_arcs = sum(graph[et].edge_index.size(1) for et in graph.edge_types)
    data['metrics'] = {k: float(v) for k, v in metrics.items()}
    data['metrics'].update({
        'pred_complement_hours': p_comp / 3600.0, 'pred_subgraph_hours': p_sub / 3600.0,
        'explanation_nodes': sum(len(v) for v in ex_nodes.values()),
        'explanation_arcs': sum(len(v) for v in ex_edges.values()),
        'graph_nodes': n_nodes, 'graph_arcs': n_arcs})
    _draw_metrics_graphs(e, slug, oid, graph, comp, sub, ex_nodes, base, p_comp, p_sub, fp, fm)
    eqs._render_metrics_table(metrics, os.path.join(OUT_DIR, f"a_{slug}_metrics_table.png"),
                              title=f"Explanation metrics — {LABELS[slug]}, execution {oid}")

    # 4. counterfactual on the selected 4-5-event prefix.
    q, n = sel['cf_query_id'], sel['cf_query_events']
    cf_dir = os.path.join(kdir, "cf")
    res = e.explain_counterfactual(q, n_results=3, n_events=n, save_dir=cf_dir)
    best = res[0]
    assert int(best['order_id']) == sel['cf_id'], (best['order_id'], sel['cf_id'])
    qg = e._locate_test_graph(q, n)
    id_q = e._decode_all_identifiers(qg, q, n)
    id_cf = e._decode_all_identifiers(best['graph'], best['order_id'], best['n_events'])
    pairs, _ = e._align_cf_events(qg, best['graph'])
    corr = e._cf_correspondence(qg, best['graph'], id_q, id_cf, event_pairs=pairs,
                                merge_seeds=True, match_by_role=True)
    data['cf'] = {
        'query_id': q, 'query_events': n,
        'query_pred_hours': e._predict_value_for_graph(qg, 0) / 3600.0,
        'candidates': [{'order_id': int(r['order_id']), 'n_events': int(r['n_events']),
                        'pred_hours': float(r['predicted_hours']),
                        'dissimilarity': float(r['dissimilarity']),
                        'components': {k: float(v) for k, v in r['components'].items()}}
                       for r in res],
        'union_shared': len(corr['shared']),
        'query_only': sorted(corr['labels_q'].get(k, str(k)) for k in corr['query_only']),
        'cf_only': sorted(corr['labels_cf'].get(k, str(k)) for k in corr['cf_only']),
        'feat_changed': len(corr['feat_changed']),
        'rule': sel['cf_rule'],
    }
    shutil.copy(os.path.join(cf_dir, "cf_union_graph.png"),
                os.path.join(OUT_DIR, f"a_{slug}_cf_union.png"))
    _crop_title(os.path.join(cf_dir, "cf_dissimilarity_breakdown.png"),
                os.path.join(OUT_DIR, f"a_{slug}_cf_breakdown.png"))
    cfs._render_candidates_table(
        res, os.path.join(OUT_DIR, f"a_{slug}_cf_candidates.png"),
        title=f"Closest counterfactual candidates — factual execution {q} ({n} events)")

    _save_json(os.path.join(kdir, "data.json"), data)
    print(f"Saved {kdir}/data.json")


def _crop_title(src, dst):
    """Drop the title band above the axes frame (as for the Results Fig 5.27 copy)."""
    from PIL import Image
    im = Image.open(src).convert('RGB')
    a = np.asarray(im).astype(int)
    dark = (a.sum(axis=2) < 200).sum(axis=1)
    rows = [i for i, d in enumerate(dark) if d > a.shape[1] * 0.5]
    im.crop((0, rows[0] if rows else 0, im.size[0], im.size[1])).save(dst)


def _draw_metrics_graphs(e, slug, oid, graph, comp, sub, ex_nodes, base, p_comp, p_sub, fp, fm):
    keys = {(nt, i) for nt, s in ex_nodes.items() for i in s}
    seed_key = (e.kpi_viewpoint, 0)
    types = sorted(graph.node_types)
    colors = {nt: eqs.PALETTE[i % len(eqs.PALETTE)] for i, nt in enumerate(types)}
    fig, axes = plt.subplots(1, 3, figsize=(19, 7))
    eqs._draw_panel(e, graph, axes[0], colors, seed_key, keys,
                    f"Full prefix\npred={base / 3600.0:.1f}h")
    eqs._draw_panel(e, comp, axes[1], colors, seed_key, keys,
                    f"Fidelity+: explanation removed\npred={p_comp / 3600.0:.1f}h (shift={fp:.1f}h)")
    eqs._draw_panel(e, sub, axes[2], colors, seed_key, keys,
                    f"Fidelity−: explanation only\npred={p_sub / 3600.0:.1f}h (shift={fm:.1f}h)")
    handles = [plt.Line2D([0], [0], marker='o', color='w', markerfacecolor=c, markersize=9, label=nt)
               for nt, c in colors.items()]
    handles.append(plt.Line2D([0], [0], marker='o', color='w', markerfacecolor='white',
                              markeredgecolor='black', markeredgewidth=1.8, markersize=9,
                              label="Explanation node (bold border)"))
    fig.legend(handles=handles, loc='lower center', ncol=min(len(handles), 8), fontsize=9,
               bbox_to_anchor=(0.5, -0.04))
    fig.suptitle(f"{LABELS[slug]} — execution {oid}: graphs behind the explanation metrics",
                 fontsize=13)
    plt.tight_layout(rect=[0, 0.04, 1, 0.93])
    path = os.path.join(OUT_DIR, f"a_{slug}_metrics_graphs.png")
    plt.savefig(path, dpi=150, bbox_inches='tight')
    plt.close()
    print(f"Saved {path}")


# ----------------------------------------------------------------------------- render
def _bars(ax, rows, title):
    rows = sorted(rows, key=lambda r: r['signed_hours'])
    vals = [r['signed_hours'] for r in rows]
    sds = [r['std_hours'] for r in rows]
    ax.barh(range(len(rows)), vals, color=['#e15759' if v > 0 else '#4e79a7' for v in vals],
            xerr=sds, error_kw=WHISKER_KW)
    ax.set_yticks(range(len(rows)))
    labels, seen = [], {}
    for r in rows:  # two events of the same activity get the same label; number them
        seen[r['label']] = seen.get(r['label'], 0) + 1
        labels.append(r['label'] if seen[r['label']] == 1 else f"{r['label']} ({seen[r['label']]})")
    ax.set_yticklabels(labels, fontsize=11)
    ax.tick_params(axis='x', labelsize=10)
    ax.axvline(0, color='black', linewidth=0.8)
    ax.set_xlabel("Signed Shapley shift (hours)", fontsize=11)
    ax.set_title(title, fontsize=12)
    ax.grid(True, axis='x', alpha=0.3)


def render_kpi(slug):
    with open(os.path.join(OUT_DIR, slug, "data.json")) as f:
        d = json.load(f)
    head = (f"{d['label']} — execution {d['order_id']}  "
            f"(true {d['true_hours']:.1f}h, predicted {d['predicted_hours']:.1f}h)")

    fig, axes = plt.subplots(2, 1, figsize=(11, 9.5), layout="constrained")
    _bars(axes[0], d['nodes'], "Nodes")
    _bars(axes[1], d['edges'], "Edges (arcs)")
    fig.suptitle(f"{head}\nLOO-identified, Shapley-quantified (red = later, blue = earlier;\n"
                 f"whiskers = ±1 std across {d['n_samples']} sampled permutations)", fontsize=12)
    plt.savefig(os.path.join(OUT_DIR, f"a_{slug}_perturbation.png"), dpi=150, bbox_inches='tight')
    plt.close()

    tn = d['top_node']
    if not tn['feature_names']:
        tn['feature_names'] = FALLBACK_FEATURE_NAMES.get(tn['type'], [])
    rows_spec = [(d['viewpoint'] + " (viewpoint) node features", d['seed_feats'], d['feature_names'],
                  d['gradient']),
                 (f"{tn['label']} (top-ranked node) features, identified by InputXGradient",
                  sorted(tn['shapley'], key=lambda t: -t[1]), tn['feature_names'], tn['gradient'])]
    heights = [max(1.6, len(r[1]) * 0.45 + 0.9) for r in rows_spec]
    fig = plt.figure(figsize=(13, sum(heights) + 1.8), layout="constrained")
    subfigs = fig.subfigures(2, 1, height_ratios=heights)
    for sf, (title, feats, names, grad) in zip(subfigs, rows_spec):
        axes = sf.subplots(1, 3)
        order = gsc._shapley_panel(axes[0], None, feats, names)
        axes[0].set_title("Shapley Values (hours)", fontsize=10)
        for ax, m in zip(axes[1:], ('InputXGradient', 'IntegratedGradients')):
            gsc._gradient_panel(ax, m, grad[m], names, order)
            ax.xaxis.set_major_locator(MaxNLocator(4))
            ax.ticklabel_format(axis='x', style='sci', scilimits=(-2, 2))
        for ax in axes[1:]:  # method is in the panel title; a shorter label clears the 1e-x offset
            ax.set_xlabel("attribution (raw, unitless)")
        for ax in axes:
            ax.tick_params(labelsize=10)
            ax.xaxis.label.set_size(9)
        sf.suptitle(title, fontsize=11, fontweight='bold')
    fig.suptitle(f"{head}\nShapley Values vs. the two gradient methods "
                 f"(units differ; compare ranking and sign)", fontsize=12)
    plt.savefig(os.path.join(OUT_DIR, f"a_{slug}_gradient.png"), dpi=150, bbox_inches='tight')
    plt.close()


def render():
    done = [s for s in kpis.KPIS if os.path.exists(os.path.join(OUT_DIR, s, "data.json"))]
    for slug in done:
        render_kpi(slug)
    os.makedirs(BUILD_DIR, exist_ok=True)
    for fn in sorted(os.listdir(OUT_DIR)):
        if fn.startswith("a_") and fn.endswith(".png"):
            shutil.copy(os.path.join(OUT_DIR, fn), os.path.join(BUILD_DIR, fn))
    print(f"Rendered {done}; copied a_*.png to {BUILD_DIR}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--kpi', choices=list(kpis.KPIS))
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument('--select', action='store_true')
    g.add_argument('--collect', action='store_true')
    g.add_argument('--render', action='store_true')
    args = ap.parse_args()
    if (args.select or args.collect) and not args.kpi:
        raise SystemExit("--select/--collect need --kpi")
    if args.select:
        select(args.kpi)
    elif args.collect:
        collect(args.kpi)
    else:
        render()


if __name__ == '__main__':
    main()
