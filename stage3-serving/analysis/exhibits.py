"""GeoRisk-Spark Stage 3 analysis: the size, declaration, timing and benchmark analyses, and the
final charts and interactive county map built from them.

Reads the Stage 1 panel, the Stage 2 outputs and the county shapes, and writes:
  - SVG charts (and a high-resolution PNG county map) with one shared style,
  - georisk_interactive_map.html, the interactive county map prototype (plotly),
  - facts.json, every number the charts are built from, for checking.

Run from the repository root:
    python analysis/exhibits.py --data /path/to/georisk_data --out outputs/exhibits
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib import font_manager
from matplotlib.collections import PolyCollection
from matplotlib.patches import Patch
from matplotlib.ticker import FuncFormatter

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)  # make_charts.py and georisk_common.py live at the repository root
import make_charts as mc  # noqa: E402  (projection and county helpers)
from georisk_common import GULF_STATES, load_counties, load_panel, load_scored  # noqa: E402

# ---------------------------------------------------------------- style system
NAVY, TEAL, SLATE, LIGHT, RED = "#10283C", "#287B7D", "#64748B", "#EDF3F5", "#B84C45"
INK, MUTED, GRID, PALE = "#1B2733", "#64748B", "#DCE3E8", "#B8C2CC"
TEAL_LIGHT, RED_LIGHT = "#A9CFCF", "#E3B7B3"
COL_W = 6.8  # inches: the report's text column

# Inter if it is installed (Linux or macOS font folders), otherwise matplotlib's default sans-serif
for f in (glob.glob("/usr/share/fonts/opentype/inter/Inter-*.otf") + glob.glob(os.path.expanduser("~/Library/Fonts/Inter*"))
          + glob.glob("/Library/Fonts/Inter*")):
    font_manager.fontManager.addfont(f)
FONT = "Inter" if any("Inter" in f.name for f in font_manager.fontManager.ttflist) else "DejaVu Sans"
plt.rcParams.update({
    "font.family": FONT, "font.size": 8.5, "axes.titlesize": 8.5, "axes.labelsize": 8.5,
    "xtick.labelsize": 8, "ytick.labelsize": 8, "axes.edgecolor": PALE, "axes.labelcolor": MUTED,
    "xtick.color": MUTED, "ytick.color": MUTED, "axes.spines.top": False, "axes.spines.right": False,
    "axes.linewidth": 0.6, "xtick.major.width": 0.6, "ytick.major.width": 0.6,
    "figure.facecolor": "white", "axes.facecolor": "white", "svg.fonttype": "path",
    "savefig.dpi": 300, "legend.frameon": False, "legend.fontsize": 8, "text.parse_math": False,
})
SIZE_BINS = [0, 1e6, 1e7, 1e8, 1e9, 1e13]
SIZE_LABELS = ["Under $1M", "$1M–$10M", "$10M–$100M", "$100M–$1bn", "Over $1bn"]
OUT = os.path.join(ROOT, "outputs", "exhibits")


def save(fig, name, png=False):
    path = os.path.join(OUT, name + (".png" if png else ".svg"))
    fig.savefig(path, bbox_inches="tight", pad_inches=0.04)
    plt.close(fig)
    print("  wrote", os.path.relpath(path, ROOT))


def hgrid(ax):
    ax.yaxis.grid(True, color=GRID, linewidth=0.6)
    ax.set_axisbelow(True)


def mature_declared(panel):
    p = panel[panel.declared.astype(bool)].copy()
    p = p[p.incident_type.fillna("") != "Biological"]
    p = p[~p.state_fips.isin(["72", "78"]) & ~p.county_fips.str.endswith("000")]
    return p[p.months_observed >= 36]


# ---------------------------------------------------------------- exhibits
def coverage(panel, scored, facts):
    """Which cases each analysis uses: nested populations, and the dollars the ratio can see."""
    d = panel[panel.declared.astype(bool)]
    pa_total = d.aid_total_usd.sum()
    pa_with_damage = d.loc[d.damage_total_usd.fillna(0) > 0, "aid_total_usd"].sum()
    share = pa_with_damage / pa_total
    facts.update(pa_share_with_damage=share, decl_cases_no_damage=(d.damage_total_usd.fillna(0) <= 0).mean())
    fig = plt.figure(figsize=(COL_W, 2.9))
    a1 = fig.add_axes([0.36, 0.08, 0.30, 0.74])
    a2 = fig.add_axes([0.74, 0.42, 0.25, 0.22])
    rows = [("All county-storm cases", len(panel), "Every damaging storm, declared or not", SLATE),
            ("Declared county cases", int(panel.declared.sum()), "One FEMA major disaster in one county", TEAL),
            ("Funding-model cases", len(scored), "Declared, damage ≥ $10k, observed ≥ 12 months", NAVY)]
    ys = np.arange(len(rows))[::-1]
    for y, (lab, n, note, c) in zip(ys, rows):
        a1.barh(y, n, color=c, height=0.6)
        a1.text(n + 1800, y, f"{n:,}", va="center", fontsize=8, color=INK, fontweight="semibold")
    a1.set_xlim(0, 100000)
    a1.set_ylim(-0.5, 2.5)
    a1.axis("off")
    for y, (lab, n, note, c) in zip(ys, rows):
        yy = 0.08 + 0.74 * (y + 0.5) / 3.0
        fig.text(0.345, yy + 0.045, lab, ha="right", va="center", fontsize=8.2, color=INK, fontweight="semibold")
        fig.text(0.345, yy - 0.055, note, ha="right", va="center", fontsize=7.7, color=MUTED)
    fig.text(0.0, 0.93, "Cases in each analysis", fontsize=8.5, color=INK, fontweight="semibold")
    a2.barh([0], [share * 100], color=TEAL, height=1)
    a2.barh([0], [(1 - share) * 100], left=[share * 100], color=PALE, height=1)
    a2.text(share * 50, 0, f"{share:.0%}", ha="center", va="center", color="white", fontsize=9, fontweight="semibold")
    a2.text(share * 100 + (1 - share) * 50, 0, f"{1 - share:.0%}", ha="center", va="center", color=INK, fontsize=9,
            fontweight="semibold")
    a2.set_xlim(0, 100)
    a2.axis("off")
    fig.text(0.74, 0.93, "Public-assistance dollars", fontsize=8.5, color=INK, fontweight="semibold")
    fig.text(0.74, 0.81, "in declared cases: share the ratio can use", fontsize=7.6, color=MUTED)
    fig.text(0.74, 0.30, "Teal: cases with recorded damage", fontsize=7.6, color=TEAL)
    fig.text(0.74, 0.19, "Grey: no recorded NOAA damage", fontsize=7.6, color=MUTED)
    save(fig, "ex_coverage")


def county_map(scored, counties, facts):
    t = mc.county_table(scored)
    polys = mc.county_polygons(counties)
    v = t.set_index("county_fips").fdr_pooled
    classes = [(-np.inf, 0.1, RED, "Under 0.1× (incl. no grants)"), (0.1, 0.3, "#D98C84", "0.1–0.3×"),
               (0.3, 1, "#F1D4CF", "0.3–1×"), (1, 3, TEAL_LIGHT, "1–3×"), (3, 10, "#5E9E9F", "3–10×"),
               (10, np.inf, "#1E5E60", "10× or more")]
    counts = [0] * len(classes)
    verts, faces = [], []
    for fips, rings in polys.items():
        x = v.get(fips, np.nan)
        if pd.isna(x):
            col = "#F2F4F6"
        else:
            k = next(i for i, (lo, hi, _, _) in enumerate(classes) if lo <= x < hi)
            counts[k] += 1
            col = classes[k][2]
        for r in rings:
            verts.append(r)
            faces.append(col)
    fig = plt.figure(figsize=(COL_W, 4.55))
    ax = fig.add_axes([0, 0.1, 1, 0.9])
    ax.add_collection(PolyCollection(verts, facecolors=faces, edgecolors="white", linewidths=0.12))
    ax.autoscale_view()
    ax.set_aspect("equal")
    ax.axis("off")
    handles = [Patch(facecolor=c, edgecolor="none", label=f"{lab}  ({n:,})") for (_, _, c, lab), n in zip(classes, counts)]
    handles.append(Patch(facecolor="#F2F4F6", edgecolor=PALE, linewidth=0.5, label="No scored declared case"))
    fig.legend(handles=handles, loc="lower center", ncol=4, fontsize=7.5, handlelength=1.2, handleheight=1.0,
               columnspacing=1.4, bbox_to_anchor=(0.5, 0.0), title="Federal grants per dollar of recorded NOAA damage, "
               "all declared cases per county combined (number of counties)", title_fontsize=7.7)
    facts["map_counties"] = sum(counts)
    save(fig, "ex_map", png=True)


def size_curve(scored, facts):
    s = scored[scored.damage_total_usd > 0].copy()
    s["fdr"] = s.grants_usd / s.damage_total_usd
    s["size"] = pd.cut(s.damage_total_usd, SIZE_BINS, labels=SIZE_LABELS)
    s["gulf"] = s.state_fips.isin(GULF_STATES)
    pos = s[s.grants_usd > 0]
    slope = np.polyfit(np.log10(pos.damage_total_usd), np.log10(pos.grants_usd), 1)[0]
    allm = s.groupby("size", observed=True).fdr.median()
    q = s.groupby("size", observed=True).fdr.quantile([0.25, 0.75]).unstack()
    g = s.groupby(["size", "gulf"], observed=True).fdr.median().unstack()
    n = s.groupby("size", observed=True).size()
    share = s.groupby("size", observed=True).damage_total_usd.sum() / s.damage_total_usd.sum()
    facts.update(slope=slope, size_median=allm.to_dict(), size_iqr=q.to_dict("index"), size_n=n.to_dict(),
                 size_gulf=g[True].to_dict(), size_rest=g[False].to_dict(), size_share=share.to_dict())
    top = s.sort_values("damage_total_usd", ascending=False).head(max(1, round(len(s) * 0.01)))
    facts.update(top1_n=len(top), top1_share=top.damage_total_usd.sum() / s.damage_total_usd.sum(),
                 top1_gulf=top.gulf.mean())
    fig, ax = plt.subplots(figsize=(COL_W, 2.35))
    xs = np.arange(len(allm))
    ax.fill_between(xs, q[0.25].values, q[0.75].values, color=LIGHT, zorder=0, label="Middle half of all cases")
    ax.plot(xs, g[False].values, color=SLATE, lw=1.4, marker="o", ms=4, label="Rest of the country (median)")
    ax.plot(xs, g[True].values, color=TEAL, lw=2, marker="o", ms=4.5, label="Gulf Coast states (median)")
    for x, a, b in zip(xs, g[True].values, g[False].values):
        hi, lo = (a, b) if a >= b else (b, a)
        ax.text(x, hi * 1.35, f"{a * 100:.0f}¢" if a < 1 else f"${a:.2f}", ha="center", fontsize=7.7, color=TEAL,
                fontweight="semibold")
        ax.text(x, lo / 1.8, f"{b * 100:.0f}¢" if b < 1 else f"${b:.2f}", ha="center", fontsize=7.7, color=SLATE)
    ax.axhline(1, color=MUTED, lw=0.7, ls=(0, (3, 2)))
    ax.text(len(xs) - 0.6, 1.12, "Grants equal recorded damage", fontsize=7.2, color=MUTED, ha="right")
    ax.set_yscale("log")
    ax.set_ylim(0.012, 30)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v * 100:.0f}¢" if v < 1 else f"${v:.0f}"))
    ax.set_xticks(xs)
    ax.set_xticklabels([f"{l}\n{n[l]:,} cases\n{share[l] * 100:.1f}% of damage" for l in allm.index], fontsize=7.7)
    ax.tick_params(axis="x", length=0)
    ax.set_ylabel("Grants per $1 of recorded damage (log scale)")
    ax.set_xlim(-0.4, len(xs) - 0.6)
    hgrid(ax)
    ax.legend(loc="upper right", ncol=3, fontsize=7.5, bbox_to_anchor=(1, 1.13))
    save(fig, "ex_size")


def actual_vs_expected(scored, top20, facts):
    t = mc.county_table(scored)
    t = t[(t.expected_grants_usd > 0)]
    floor = 1e4
    x = t.expected_grants_usd.clip(lower=floor)
    y = t.grants_usd.clip(lower=floor)
    flag = t.county_fips.isin(top20.county_fips)
    fig, ax = plt.subplots(figsize=(COL_W * 0.56, 2.55))
    ax.scatter(x[~flag], y[~flag], s=5, color=PALE, alpha=0.8, lw=0, label="Other counties (1,834)")
    ax.scatter(x[flag], y[flag], s=16, color=RED, lw=0, label="Flagged for review (20)")
    lims = [floor, 3e10]
    ax.plot(lims, lims, color=NAVY, lw=0.8)
    ax.text(3e9, 1.2e10, "Actual = expected", fontsize=7.2, color=NAVY, ha="right")
    for name, fips, tx, ty in [("St. James Parish, LA", "22093", 2.5e9, 1.5e6), ("Johnson County, WY", "56019", 1.5e8, 2.2e4)]:
        r = t[t.county_fips == fips].iloc[0]
        ax.annotate(name, (max(r.expected_grants_usd, floor), max(r.grants_usd, floor)), xytext=(tx, ty), fontsize=7.3,
                    color=RED, ha="center", arrowprops=dict(arrowstyle="-", color=RED, lw=0.6))
    ax.set_xscale("log")
    ax.set_yscale("log")
    fmt = FuncFormatter(lambda v, _: (f"${v / 1e9:,.0f}bn" if v >= 1e9 else f"${v / 1e6:,.0f}M" if v >= 1e6 else f"${v / 1e3:,.0f}k"))
    ax.xaxis.set_major_formatter(fmt)
    ax.yaxis.set_major_formatter(fmt)
    ax.set_xlim(lims)
    ax.set_ylim(lims)
    ax.set_xticks([1e4, 1e6, 1e8, 1e10])
    ax.set_yticks([1e4, 1e6, 1e8, 1e10])
    ax.minorticks_off()
    ax.set_xlabel("Model-expected grants, county total (log scale)")
    ax.set_ylabel("Actual grants, county total (log scale)")
    ax.legend(loc="upper left", fontsize=7.3, markerscale=1.2)
    ax.grid(True, color=GRID, lw=0.5)
    ax.set_axisbelow(True)
    facts.update(agg_actual_over_expected=scored.grants_usd.sum() / scored.expected_grants_usd.sum())
    save(fig, "ex_actual_expected")


def undeclared(panel, facts):
    p = panel[(panel.damage_total_usd > 0) & ~panel.state_fips.isin(["72", "78"])].copy()
    p = p[p.incident_type.fillna("") != "Biological"]
    keys = {"severe_storm": "Severe storm (hail, wind)", "winter": "Winter storm", "wildfire": "Wildfire",
            "tornado": "Tornado", "flood": "Flood", "hurricane": "Hurricane"}
    rows = []
    for k, lab in keys.items():
        d = p[p.storm_hazard == k]
        und = d.loc[~d.declared.astype(bool), "damage_total_usd"].sum()
        rows.append((lab, und / d.damage_total_usd.sum(), und / 1e9, d.damage_total_usd.sum() / 1e9))
    rows.sort(key=lambda r: r[1])
    tot = p.damage_total_usd.sum()
    und_tot = p.loc[~p.declared.astype(bool), "damage_total_usd"].sum()
    facts.update(und_total=und_tot / 1e9, und_denominator=tot / 1e9, und_share=und_tot / tot,
                 und_rows={r[0]: r[1:] for r in rows}, und_all_incl_territories=panel.loc[~panel.declared.astype(bool), "damage_total_usd"].sum() / 1e9,
                 dmg_all_incl_territories=panel.damage_total_usd.sum() / 1e9)
    # declaration rate by size, all storms
    p["size"] = pd.cut(p.damage_total_usd, [0, 1e5, 1e6, 1e7, 1e8, 1e13], right=False)
    facts["decl_rate_by_size"] = {str(k): v for k, v in p.groupby("size", observed=True).declared.mean().items()}
    fig, ax = plt.subplots(figsize=(COL_W * 0.83, 2.15))
    ys = np.arange(len(rows))
    emph = {"Severe storm (hail, wind)", "Wildfire"}
    for y, (lab, sh, und, totd) in zip(ys, rows):
        c = RED if lab in emph else PALE
        ax.barh(y, sh * 100, color=LIGHT, height=0.62)
        ax.barh(y, sh * 100, color=c, height=0.62)
        ax.text(sh * 100 + 1.2, y, f"{sh:.0%}", va="center", fontsize=7.9, color=INK, fontweight="semibold")
        ax.text(103, y, f"${und:,.1f}bn", va="center", fontsize=7.9, color=RED if lab in emph else INK,
                fontweight="semibold" if lab in emph else "normal")
        ax.text(121, y, f"${totd:,.1f}bn", va="center", fontsize=7.9, color=MUTED, ha="left")
    ax.text(103, len(rows) - 0.35, "Undeclared", fontsize=7.5, color=MUTED)
    ax.text(121, len(rows) - 0.35, "All damage", fontsize=7.5, color=MUTED)
    ax.set_yticks(ys)
    ax.set_yticklabels([r[0] for r in rows], fontsize=7.9, color=INK)
    ax.tick_params(axis="y", length=0)
    ax.set_xlim(0, 100)
    ax.set_xticks([0, 25, 50, 75, 100])
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0f}%"))
    ax.set_xlabel("Share of the hazard's recorded damage with no federal major disaster declaration")
    ax.spines["left"].set_visible(False)
    ax.xaxis.grid(True, color=GRID, lw=0.6)
    ax.set_axisbelow(True)
    save(fig, "ex_undeclared")


def timeline(panel, facts):
    p = mature_declared(panel)
    p = p[p.aid_total_usd > 0]
    keys = [("hurricane", "Hurricane"), ("flood", "Flood"), ("severe_storm", "Severe storm"), ("winter", "Winter storm")]
    months = [0, 6, 12, 24, 36]
    res = {}
    for k, lab in keys:
        g = p[p.fema_hazard == k]
        tot = g.aid_total_usd.sum()
        res[lab] = ([0] + [g[f"aid_{m}m_usd"].sum() / tot for m in months[1:]], len(g))
    small = p[(p.damage_total_usd > 0) & (p.damage_total_usd < 1e7)]
    sm = {lab: small[small.fema_hazard == k][["aid_24m_usd", "aid_total_usd"]].sum() for k, lab in keys}
    facts["lag"] = {k: (v[0], v[1]) for k, v in res.items()}
    facts["lag_small_24"] = {k: v.aid_24m_usd / v.aid_total_usd for k, v in sm.items() if v.aid_total_usd > 0}
    # with territories, for the qualification
    q = panel[panel.declared.astype(bool) & (panel.months_observed >= 36) & (panel.aid_total_usd > 0)]
    q = q[q.incident_type.fillna("") != "Biological"]
    h = q[q.fema_hazard == "hurricane"]
    facts["lag_hurr_with_territories_24"] = h.aid_24m_usd.sum() / h.aid_total_usd.sum()
    facts["lag_cases"] = len(p)
    fig, ax = plt.subplots(figsize=(COL_W, 2.3))
    ends = []
    for lab, (y, n) in res.items():
        focal = lab == "Hurricane"
        ax.plot(months, np.array(y) * 100, color=RED if focal else PALE, lw=2.2 if focal else 1.2,
                marker="o", ms=4 if focal else 3, zorder=3 if focal else 2)
        ends.append((y[-1] * 100, lab, n, focal))
    placed = []
    for yv, lab, n, focal in sorted(ends, reverse=True):
        yy = min([yv] + [p - 6.8 for p in placed[-1:]])
        placed.append(yy)
        ax.text(37.2, yy, f"{lab} ({n:,} cases)", va="center", fontsize=7.7, color=RED if focal else MUTED,
                fontweight="semibold" if focal else "normal")
    hy = res["Hurricane"][0][3] * 100
    others = [res[l][0][3] * 100 for l in res if l != "Hurricane"]
    ax.axvline(24, color=NAVY, lw=0.6, ls=(0, (2, 2)), zorder=1)
    ax.annotate(f"Two years after declaration:\nhurricanes {hy:.0f}%, others {min(others):.0f}–{max(others):.0f}%",
                xy=(24, hy), xytext=(25.5, 30), fontsize=7.6, color=NAVY, fontweight="semibold",
                arrowprops=dict(arrowstyle="-", color=NAVY, lw=0.6))
    ax.set_xticks(months)
    ax.set_xticklabels(["Declaration", "6 months", "12 months", "24 months", "36 months"])
    ax.set_xlim(-1, 49)
    ax.set_ylim(0, 100)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0f}%"))
    ax.set_ylabel("Share of public assistance obligated")
    hgrid(ax)
    save(fig, "ex_timeline")


def coefficients(facts):
    coefs = [("Hurricane", 0.3859), ("Flood", 0.3628), ("Winter storm", 0.2223), ("Wildfire", -0.172),
             ("Severe storm", -0.3957)]
    fig, ax = plt.subplots(figsize=(COL_W * 0.62, 1.8))
    ys = np.arange(len(coefs))[::-1]
    for y, (lab, c) in zip(ys, coefs):
        ax.barh(y, c, color=TEAL if c > 0 else RED, height=0.58)
        ax.text(c + (0.015 if c > 0 else -0.015), y, f"{c:+.2f}", va="center", ha="left" if c > 0 else "right",
                fontsize=7.6, color=INK)
    ax.axvline(0, color=INK, lw=0.6)
    ax.set_yticks(ys)
    ax.set_yticklabels([c[0] for c in coefs], color=INK)
    ax.tick_params(axis="y", length=0)
    ax.set_xlim(-0.55, 0.55)
    ax.set_xlabel("Coefficient on the hazard indicator (log-odds of declaration, same damage)")
    ax.text(-0.53, -0.95, "← less likely to be declared", fontsize=7.2, color=RED)
    ax.text(0.53, -0.95, "more likely to be declared →", fontsize=7.2, color=TEAL, ha="right")
    ax.set_ylim(-1.2, len(coefs) - 0.5)
    ax.spines["left"].set_visible(False)
    ax.xaxis.grid(True, color=GRID, lw=0.5)
    ax.set_axisbelow(True)
    save(fig, "ex_coefficients")


def household(data, facts):
    path = glob.glob(os.path.join(data, "stage2_outputs", "household_approval_by_income", "*.csv"))
    t = pd.read_csv(path[0]) if path else pd.read_csv(os.path.join(ROOT, "outputs", "charts", "household_approval.csv"))
    t.columns = [c.strip() for c in t.columns]
    labels = {"0": "$0 or not\nreported", "<$15,000": "Under\n$15k", "$15,000-$30,000": "$15k–\n$30k",
              "$30,001-$60,000": "$30k–\n$60k", "$60,001-$120,000": "$60k–\n$120k", "$120,001-$175,000": "$120k–\n$175k",
              ">$175,000": "Over\n$175k"}
    key = t.columns[0]
    t[key] = t[key].astype(str)
    t = t.set_index(key).reindex(list(labels))
    rate = t[[c for c in t.columns if "approval" in c][0]].astype(float)
    hh = t[[c for c in t.columns if "household" in c][0]].astype(float)
    award = t[[c for c in t.columns if "award" in c][0]].astype(float)
    facts["household"] = {k: (rate[k], hh[k], award[k]) for k in labels}
    fig, ax = plt.subplots(figsize=(COL_W * 0.62, 2.35))
    xs = np.arange(len(labels))
    cols = [RED if k == "0" else (TEAL if k == "<$15,000" else PALE) for k in labels]
    ax.bar(xs, rate, color=cols, width=0.66)
    for x, r in zip(xs, rate):
        ax.text(x, r + 1.2, f"{r:.0f}%", ha="center", fontsize=7.7, color=INK, fontweight="semibold")
    ax.set_xticks(xs)
    ax.set_xticklabels([f"{labels[k]}\n{hh[k] / 1e6:.1f}M" for k in labels], fontsize=7.2)
    ax.tick_params(axis="x", length=0)
    ax.set_ylim(0, 62)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0f}%"))
    ax.set_ylabel("Registrations approved")
    hgrid(ax)
    save(fig, "ex_household")


def spark_scaling(facts):
    # speedups as measured from unrounded run times (Stage 1 bench_usa_results.csv); minutes below are rounded
    SPEEDUP = {1: "3.5", 2: "4.2", 3: "4.9"}
    runs = [("2 cores\n(cluster default)", 26.0), ("16 cores", 7.4), ("32 cores", 6.2), ("46 cores", 5.4)]
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(COL_W, 2.25), gridspec_kw={"width_ratios": [1, 1.15], "wspace": 0.5})
    xs = np.arange(len(runs))
    a1.bar(xs, [r[1] for r in runs], color=[PALE, TEAL, TEAL, NAVY], width=0.6)
    for x, (_, m) in zip(xs, runs):
        a1.text(x, m + 0.6, f"{m:.1f} min", ha="center", fontsize=7.7, color=INK, fontweight="semibold")
        if x:
            a1.text(x, m / 2, f"{SPEEDUP[x]}×\nfaster", ha="center", va="center", fontsize=7.2, color="white")
    a1.set_xticks(xs)
    a1.set_xticklabels([r[0] for r in runs], fontsize=7.3)
    a1.tick_params(axis="x", length=0)
    a1.set_ylabel("Minutes")
    a1.set_ylim(0, 30)
    a1.set_title("117 GB of CSV to Parquet, by cores", loc="left", fontsize=7.9, color=INK, fontweight="semibold")
    hgrid(a1)
    pairs = [("Small files merged\n(10,008 to 11 files)", 726, 105), ("Broadcast joins\n(off vs on)", 121, 105),
             ("Executors\n(2 vs 8)", 82, 60)]
    ys = np.arange(len(pairs))[::-1] * 1.0
    h = 0.34
    for y, (lab, b, a) in zip(ys, pairs):
        a2.barh(y + h / 2, b, height=h, color=PALE)
        a2.barh(y - h / 2, a, height=h, color=TEAL)
        a2.text(b + 12, y + h / 2, f"{b} s", va="center", fontsize=7.3, color=MUTED)
        a2.text(a + 12, y - h / 2, f"{a} s  ({(1 - a / b):.0%} less)", va="center", fontsize=7.3, color=TEAL,
                fontweight="semibold")
    a2.set_yticks(ys)
    a2.set_yticklabels([p[0] for p in pairs], fontsize=7.3, color=INK)
    a2.tick_params(axis="y", length=0)
    a2.set_xlim(0, 900)
    a2.set_xlabel("Seconds to build the analysis table")
    a2.legend(handles=[Patch(color=PALE, label="Before"), Patch(color=TEAL, label="After")], loc="lower right", fontsize=7.2)
    a2.spines["left"].set_visible(False)
    a2.xaxis.grid(True, color=GRID, lw=0.5)
    a2.set_axisbelow(True)
    a2.set_title("Analysis-table build, before and after", loc="left", fontsize=7.9, color=INK, fontweight="semibold")
    save(fig, "ex_spark")


def st_james(scored, facts):
    s = scored[scored.county_fips == "22093"].sort_values("year")
    facts["st_james_cases"] = s[["case_id", "year", "fema_hazard", "damage_total_usd", "grants_usd",
                                 "expected_grants_usd", "funding_gap_usd"]].to_dict("records")
    fig, ax = plt.subplots(figsize=(COL_W * 0.86, 1.95))
    ys = np.arange(len(s))[::-1]
    h = 0.36
    for y, (_, r) in zip(ys, s.iterrows()):
        ax.barh(y + h / 2, r.expected_grants_usd / 1e6, height=h, color=PALE)
        ax.barh(y - h / 2, r.grants_usd / 1e6, height=h, color=TEAL)
        ax.text(max(r.expected_grants_usd, r.grants_usd) / 1e6 + 5, y, f"${r.grants_usd / 1e6:,.1f}M vs ${r.expected_grants_usd / 1e6:,.1f}M",
                va="center", fontsize=7.7, color=INK)
    ax.set_yticks(ys)
    ax.set_yticklabels([f"{r.case_id.split('-')[0].replace('D', 'DR-')}  ·  {r.year} {r.fema_hazard.replace('_', ' ')}" for _, r in s.iterrows()],
                       fontsize=7.7, color=INK)
    ax.tick_params(axis="y", length=0)
    ax.set_xlim(0, 470)
    ax.set_xlabel("Federal grants, $ millions")
    ax.legend(handles=[Patch(color=TEAL, label="Actual grants"), Patch(color=PALE, label="Expected (benchmark)")],
              loc="upper right", fontsize=7.7, ncol=2, bbox_to_anchor=(1, 1.18))
    ax.spines["left"].set_visible(False)
    ax.xaxis.grid(True, color=GRID, lw=0.5)
    ax.set_axisbelow(True)
    save(fig, "ex_stjames")


def interactive_map_html(scored, counties):
    """Rebuild the interactive prototype with plotly bundled inline, so it renders offline."""
    import plotly.graph_objects as go
    t = mc.county_table(scored)
    scale = [[0, RED], [0.35, "#F1D4CF"], [0.5, "#F7F8F9"], [0.65, TEAL_LIGHT], [1, "#1E5E60"]]
    z = np.log10(t.fdr_pooled.replace(0, np.nan)).clip(-2, 2)
    hover = ("<b>%{customdata[0]}</b><br>Disaster cases: %{customdata[1]}<br>NOAA damage: $%{customdata[2]:,.1f}M"
             "<br>Federal grants: $%{customdata[3]:,.1f}M<br>Model-expected grants: $%{customdata[4]:,.1f}M"
             "<br>Grants per $1 of damage: %{customdata[5]:.2f}<extra></extra>")
    cd = np.c_[t.county, t.cases, t.damage_usd / 1e6, t.grants_usd / 1e6, t.expected_grants_usd / 1e6, t.fdr_pooled]
    allf = [f["id"] for f in counties["features"] if not str(f["id"]).startswith(("72", "78", "60", "66", "69"))]
    fig = go.Figure(go.Choropleth(geojson=counties, locations=allf, z=[0] * len(allf), showscale=False,
                                  colorscale=[[0, "#F2F4F6"], [1, "#F2F4F6"]], hoverinfo="skip",
                                  marker_line_width=0.2, marker_line_color="white"))
    fig.add_trace(go.Choropleth(geojson=counties, locations=t.county_fips, z=z, zmin=-2, zmax=2, colorscale=scale,
                                  customdata=cd, hovertemplate=hover, marker_line_width=0.2, marker_line_color="white",
                                  colorbar=dict(title="Grants per $1<br>of damage", tickvals=[-2, -1, 0, 1, 2],
                                                ticktext=["0.01", "0.1", "1", "10", "100"], len=0.6, thickness=16,
                                                tickfont=dict(size=15))))
    fig.update_geos(scope="usa", visible=False, showlakes=False)
    fig.update_layout(title=dict(text="GeoRisk-Spark prototype: grants per dollar of recorded damage, by county",
                                 font=dict(family="Inter", size=18, color=NAVY), x=0.02),
                      font=dict(family="Inter", size=15), hoverlabel=dict(font=dict(family="Inter", size=16)),
                      margin=dict(l=10, r=10, t=56, b=10), width=960, height=580)
    path = os.path.join(OUT, "georisk_interactive_map.html")
    fig.write_html(path, include_plotlyjs=True, full_html=True)
    print("  wrote", os.path.relpath(path, ROOT))
    return path


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True, help="folder holding panel/ , stage2_outputs/ and the county shapes")
    ap.add_argument("--out", default=None, help="output folder (default: outputs/exhibits)")
    a = ap.parse_args()
    global OUT
    if a.out:
        OUT = os.path.abspath(a.out)
    os.makedirs(OUT, exist_ok=True)
    panel = load_panel(a.data)
    scored = load_scored(a.data)
    counties = load_counties(a.data)
    top20 = pd.read_csv(glob.glob(os.path.join(a.data, "stage2_outputs", "top20_underfunded_counties", "*.csv"))[0],
                        dtype={"county_fips": str, "state_fips": str})
    top20["county_fips"] = top20.county_fips.str.zfill(5)
    facts = {}
    coverage(panel, scored, facts)
    county_map(scored, counties, facts)
    size_curve(scored, facts)
    actual_vs_expected(scored, top20, facts)
    undeclared(panel, facts)
    timeline(panel, facts)
    coefficients(facts)
    household(a.data, facts)
    spark_scaling(facts)
    st_james(scored, facts)
    interactive_map_html(scored, counties)
    with open(os.path.join(OUT, "facts.json"), "w") as f:
        json.dump(facts, f, indent=1, default=lambda o: float(o) if hasattr(o, "__float__") else str(o))
    print("  wrote", os.path.relpath(os.path.join(OUT, "facts.json"), ROOT))


if __name__ == "__main__":
    main()
