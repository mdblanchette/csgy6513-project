"""GeoRisk-Spark Stage 3: charts for the slides and the report.

Writes to <out> (default ./charts):
  01_map_fdr.png              county map: federal grants per dollar of NOAA damage
  02_map_actual_vs_expected.png  county map: actual grants vs the Stage 2 model's expected grants
  03_funding_lag.png          share of public assistance committed 6/12/24/36 months after declaration
  04_timing.png               median days to declaration, first aid and half of aid, by hazard
  05_fdr_by_hazard.png        spread of grants-per-damage-dollar across cases, by hazard
  06_declaration_odds.png     Model 2 coefficients: which hazards get declared at equal damage
  07_top20.png                the 20 counties with the largest cumulative funding gap
  08_household_approval.png   FEMA household-aid approval rate by income bracket (Stage 2 Model 3)
  09_aid_by_size.png          grants per damage dollar by disaster size, Gulf vs rest at equal size
  10_undeclared_damage.png    share of each hazard's storm damage that never got a federal declaration
  maps_interactive.html       both maps with hover details (open in a browser; for the demo)
  *.csv                       the numbers behind each chart (report appendix / table view)

Run:  python make_charts.py --data ~/georisk
"""
from __future__ import annotations

import argparse
import logging
import os
import textwrap
import warnings

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.collections import PolyCollection
from matplotlib.colors import LinearSegmentedColormap, Normalize
from matplotlib.patches import Patch
from matplotlib.transforms import blended_transform_factory
from matplotlib.ticker import FuncFormatter

from georisk_common import (GULF_STATES, HAZARD_LABEL, STATE_ABBR, county_label, load_counties,
                            load_household, load_panel, load_scored, load_top20)

logging.getLogger("matplotlib.font_manager").setLevel(logging.ERROR)
warnings.filterwarnings("ignore", category=RuntimeWarning)

# ---- palette (reference data-viz palette, light mode) ----
INK, INK2, GRID, AXIS, SURFACE = "#191919", "#666666", "#e7e7e7", "#c2c2c2", "#ffffff"
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17"]
BLUE_LIGHT = "#b6d5f8"
# matplotlib 3.10 renamed boxplot's vert=False to orientation="horizontal"
HORIZONTAL = ({"orientation": "horizontal"} if tuple(int(x) for x in matplotlib.__version__.split(".")[:2]) >= (3, 10)
              else {"vert": False})
DIVERGING = LinearSegmentedColormap.from_list(  # red = less money, gray = even, blue = more money
    "under_over", ["#8c1d1e", "#ec4647", "#f5a3a3", "#efefef", "#9dc8f7", "#338ced", "#0f4a96"])
NO_DATA = "#ffffff"

plt.rcParams.update({
    "font.family": ["Helvetica Neue", "Helvetica", "Arial", "DejaVu Sans"],
    "font.size": 10, "axes.edgecolor": AXIS, "axes.labelcolor": INK2, "xtick.color": INK2,
    "ytick.color": INK2, "axes.spines.top": False, "axes.spines.right": False, "axes.grid": False,
    "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.dpi": 200,
})


SHOW_TITLES = True


def titles(fig, title, subtitle, source):
    if not SHOW_TITLES:
        return
    fig.text(0.02, 0.97, title, fontsize=14, fontweight="bold", color=INK, va="top")
    fig.text(0.02, 0.915, subtitle, fontsize=10, color=INK2, va="top")
    fig.text(0.02, 0.015, textwrap.fill(source, 150), fontsize=7.5, color=INK2, va="bottom", linespacing=1.4)


def save(fig, out, name):
    path = os.path.join(out, name)
    fig.savefig(path, facecolor=SURFACE, **({} if SHOW_TITLES else {"bbox_inches": "tight", "pad_inches": 0.25}))
    plt.close(fig)
    print("  wrote", path)


def times_fmt(v, _=None):
    return f"{10 ** v:,.4g}×"


def norm_hazard(s: pd.Series) -> pd.Series:
    return s.astype(str).str.strip().str.lower().str.replace(" ", "_")


# ---------------------------------------------------------------- maps
def albers(lon, lat, lon0, lat0, lat1, lat2):
    """Albers equal-area conic projection on a unit sphere (good enough for a choropleth)."""
    lon, lat = np.radians(lon), np.radians(lat)
    lon0, lat0, lat1, lat2 = map(np.radians, (lon0, lat0, lat1, lat2))
    n = (np.sin(lat1) + np.sin(lat2)) / 2
    c = np.cos(lat1) ** 2 + 2 * n * np.sin(lat1)
    rho0 = np.sqrt(c - 2 * n * np.sin(lat0)) / n
    rho = np.sqrt(c - 2 * n * np.sin(lat)) / n
    theta = n * (lon - lon0)
    return rho * np.sin(theta), rho0 - rho * np.cos(theta)


def project(fips, ring):
    ring = np.asarray(ring, dtype=float)
    lon, lat = ring[:, 0], ring[:, 1]
    st = fips[:2]
    if st == "02":  # Alaska inset, bottom left
        lon = np.where(lon > 0, lon - 360, lon)
        x, y = albers(lon, lat, -154, 50, 55, 65)
        return np.c_[x * 0.35 - 0.33, y * 0.35 - 0.30]
    if st == "15":  # Hawaii inset
        x, y = albers(lon, lat, -157, 3, 8, 18)
        return np.c_[x * 1.0 - 0.13, y * 1.0 - 0.56]
    if st in ("72", "78", "60", "66", "69"):
        return None
    x, y = albers(lon, lat, -96, 37.5, 29.5, 45.5)
    return np.c_[x, y]


def county_polygons(counties):
    polys = {}
    for f in counties["features"]:
        g, fips = f["geometry"], f["id"]
        parts = g["coordinates"] if g["type"] == "MultiPolygon" else [g["coordinates"]]
        rings = [project(fips, p[0]) for p in parts]  # outer rings only
        rings = [r for r in rings if r is not None]
        if rings:
            polys[fips] = rings
    return polys


def draw_map(polys, values: pd.Series, title, subtitle, source, legend_label, vlim, out, name):
    fig = plt.figure(figsize=(11, 7.2))
    ax = fig.add_axes([0.02, 0.10, 0.96, 0.78])
    norm = Normalize(-vlim, vlim)
    verts, faces, edges = [], [], []
    for fips, rings in polys.items():
        v = values.get(fips, np.nan)
        color = NO_DATA if pd.isna(v) else DIVERGING(norm(np.clip(v, -vlim, vlim)))
        for r in rings:
            verts.append(r)
            faces.append(color)
            edges.append("#d9d9d9" if pd.isna(v) else SURFACE)
    ax.add_collection(PolyCollection(verts, facecolors=faces, edgecolors=edges, linewidths=0.15))
    ax.autoscale_view()
    ax.set_aspect("equal")
    ax.axis("off")

    cax = fig.add_axes([0.62, 0.075, 0.30, 0.022])
    sm = plt.cm.ScalarMappable(norm=norm, cmap=DIVERGING)
    cb = fig.colorbar(sm, cax=cax, orientation="horizontal")
    ticks = np.arange(-vlim, vlim + 0.01, 1)
    cb.set_ticks(ticks)
    cb.ax.xaxis.set_major_formatter(FuncFormatter(times_fmt))
    cb.ax.tick_params(labelsize=8, colors=INK2, length=0)
    cb.outline.set_visible(False)
    cb.set_label(legend_label, fontsize=8.5, color=INK2)
    fig.text(0.40, 0.083, "White: no scored disaster case", fontsize=8, color=INK2)
    titles(fig, title, subtitle, source)
    save(fig, out, name)


def county_table(scored: pd.DataFrame) -> pd.DataFrame:
    t = scored.groupby("county_fips").agg(
        state_fips=("state_fips", "first"), county_name=("county_name", "first"), cases=("case_id", "count"),
        damage_usd=("damage_total_usd", "sum"), grants_usd=("grants_usd", "sum"),
        expected_grants_usd=("expected_grants_usd", "sum"), funding_gap_usd=("funding_gap_usd", "sum"),
    ).reset_index()
    t["fdr_pooled"] = t.grants_usd / t.damage_usd.where(t.damage_usd > 0)
    t["actual_vs_expected"] = t.grants_usd / t.expected_grants_usd.where(t.expected_grants_usd > 0)
    t["county"] = t.apply(county_label, axis=1)
    return t


def maps(scored, counties, out, src):
    t = county_table(scored)
    t.to_csv(os.path.join(out, "county_summary.csv"), index=False)
    polys = county_polygons(counties)
    missing = sorted(set(t.county_fips) - set(polys))
    if missing:
        print(f"  note: {len(missing)} counties have no shape and are not drawn: {missing[:10]}")
    draw_map(polys, np.log10(t.set_index("county_fips").fdr_pooled),
             "Federal grants per dollar of recorded storm damage, by county",
             "Declared disasters 2015–2024, all cases per county combined. Red: grants below NOAA's damage "
             "figure; blue: above it.",
             src, "Grants ÷ NOAA damage (log scale)", 2, out, "01_map_fdr.png")
    draw_map(polys, np.log10(t.set_index("county_fips").actual_vs_expected),
             "Where counties received less than the model expected",
             "Actual federal grants ÷ grants predicted by the Stage 2 model from damage and household "
             "factors. Red: less than predicted.",
             src, "Actual ÷ expected grants (log scale)", 1, out, "02_map_actual_vs_expected.png")
    return t


def interactive_maps(t, counties, out):
    try:
        import plotly.graph_objects as go
        from plotly.subplots import make_subplots  # noqa: F401
    except ImportError:
        print("  skipped maps_interactive.html (pip install plotly)")
        return
    scale = [[i / 6, c] for i, c in enumerate(["#8c1d1e", "#ec4647", "#f5a3a3", "#efefef",
                                               "#9dc8f7", "#338ced", "#0f4a96"])]
    hover = ("<b>%{customdata[0]}</b><br>Cases: %{customdata[1]}<br>NOAA damage: $%{customdata[2]:,.1f}M"
             "<br>Grants: $%{customdata[3]:,.1f}M<br>Expected grants: $%{customdata[4]:,.1f}M"
             "<br>Grants ÷ damage: %{customdata[5]:.2f}×<br>Actual ÷ expected: %{customdata[6]:.2f}×<extra></extra>")
    cd = np.c_[t.county, t.cases, t.damage_usd / 1e6, t.grants_usd / 1e6, t.expected_grants_usd / 1e6,
               t.fdr_pooled, t.actual_vs_expected]
    figs = []
    for col, lim, label in [("fdr_pooled", 2, "Grants ÷ NOAA damage"),
                            ("actual_vs_expected", 1, "Actual ÷ expected grants")]:
        z = np.log10(t[col]).clip(-lim, lim)
        ticks = list(range(-lim, lim + 1))
        fig = go.Figure(go.Choropleth(
            geojson=counties, locations=t.county_fips, z=z, zmin=-lim, zmax=lim, colorscale=scale,
            customdata=cd, hovertemplate=hover, marker_line_width=0.2, marker_line_color="white",
            colorbar=dict(title=label, tickvals=ticks, ticktext=[times_fmt(v) for v in ticks])))
        fig.update_layout(geo=dict(scope="usa"), title=label + " by county, declared disasters 2015–2024",
                          margin=dict(l=0, r=0, t=50, b=0), font_family="system-ui, -apple-system, sans-serif")
        figs.append(fig)
    path = os.path.join(out, "maps_interactive.html")
    with open(path, "w") as f:
        f.write("<html><head><meta charset='utf-8'><title>GeoRisk-Spark maps</title></head><body>")
        for i, fig in enumerate(figs):
            f.write(fig.to_html(full_html=False, include_plotlyjs="cdn" if i == 0 else False))
        f.write("</body></html>")
    print("  wrote", path)


# ---------------------------------------------------------------- panel charts
def mature_declared(panel: pd.DataFrame) -> pd.DataFrame:
    p = panel[panel.declared.astype(bool)].copy()
    if "incident_type" in p:
        p = p[p.incident_type != "Biological"]
    p = p[~p.state_fips.isin(["72", "78"]) & ~p.county_fips.str.endswith("000")]
    p = p[p.months_observed >= 36]
    p["hazard"] = norm_hazard(p.fema_hazard)
    return p


def funding_lag(panel, out, src):
    p = mature_declared(panel)
    p = p[p.aid_total_usd > 0]
    keys = ["hurricane", "flood", "severe_storm", "winter"]
    rows = []
    for name, g in [("All hazards", p)] + [(HAZARD_LABEL[k], p[p.hazard == k]) for k in keys]:
        total = g.aid_total_usd.sum()
        if total <= 0:
            continue
        rows.append({"hazard": name, "cases": len(g), "total_aid_usd": total, "m0": 0.0,
                     **{f"m{m}": g[f"aid_{m}m_usd"].sum() / total for m in (6, 12, 24, 36)}})
    t = pd.DataFrame(rows)
    t.to_csv(os.path.join(out, "funding_lag.csv"), index=False)

    months = [0, 6, 12, 24, 36]
    fig = plt.figure(figsize=(9, 6))
    ax = fig.add_axes([0.09, 0.15, 0.70, 0.67])
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    colors = {HAZARD_LABEL[k]: SERIES[i] for i, k in enumerate(keys)} | {"All hazards": INK}
    label_y = []
    for _, r in t.iterrows():
        y = [r[f"m{m}"] * 100 for m in months]
        style = dict(color=colors[r.hazard], linewidth=2.6 if r.hazard == "All hazards" else 2,
                     linestyle="--" if r.hazard == "All hazards" else "-", marker="o", markersize=5)
        ax.plot(months, y, label=f"{r.hazard} (n={r.cases:,})", **style)
        label_y.append((y[-1], r.hazard))
    placed = []
    for y, name in sorted(label_y):  # nudge end labels apart
        yy = max([y] + [p + 3.2 for p in placed[-1:]])
        placed.append(yy)
        ax.text(37.2, yy, name, va="center", fontsize=9, color=INK)
    ax.set_xticks(months)
    ax.set_xticklabels(["Declared", "6 mo", "12 mo", "24 mo", "36 mo"])
    ax.set_ylim(0, 100)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0f}%"))
    ax.set_ylabel("Share of the disaster's public assistance committed")
    ax.legend(frameon=False, fontsize=8.5, loc="lower right")
    titles(fig, "How fast federal rebuilding money is committed after a declaration",
           "FEMA public assistance, declared county cases observed for at least 36 months.",
           src + " Shares are of all assistance committed up to the data snapshot.")
    save(fig, out, "03_funding_lag.png")


def timing(panel, out, src):
    p = mature_declared(panel)
    keys = ["hurricane", "flood", "severe_storm", "winter", "tornado", "wildfire"]
    cols = [("days_to_declaration", "Incident start → declaration"),
            ("days_to_first_aid", "Declaration → first aid committed"),
            ("days_to_half_aid", "Declaration → half of aid committed")]
    t = (p[p.hazard.isin(keys)].groupby("hazard")[[c for c, _ in cols]]
         .median().reindex(keys).dropna(how="all"))
    t.insert(0, "cases", p[p.hazard.isin(keys)].groupby("hazard").size())
    t.to_csv(os.path.join(out, "timing_medians.csv"))
    t = t.sort_values("days_to_half_aid")

    fig = plt.figure(figsize=(9, 5.8))
    ax = fig.add_axes([0.24, 0.16, 0.66, 0.64])
    ax.xaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ys = np.arange(len(t))
    for y, (_, r) in zip(ys, t.iterrows()):
        vals = [r[c] for c, _ in cols]
        ax.plot([np.nanmin(vals), np.nanmax(vals)], [y, y], color=AXIS, linewidth=1.5, zorder=1)
    for i, (c, lab) in enumerate(cols):
        ax.scatter(t[c], ys, s=60, color=SERIES[i], edgecolor=SURFACE, linewidth=1.5, zorder=3, label=lab)
    for y, v in zip(ys, t.days_to_half_aid):
        ax.text(v + 12, y, f"{v:.0f} days", va="center", fontsize=8.5, color=INK)
    ax.set_yticks(ys)
    ax.set_yticklabels([f"{HAZARD_LABEL[h]}  (n={n:,})" for h, n in zip(t.index, t.cases)], color=INK)
    ax.set_xlabel("Median days")
    ax.spines["left"].set_visible(False)
    ax.tick_params(axis="y", length=0)
    ax.set_xlim(left=0)
    ax.legend(frameon=False, fontsize=8.5, loc="upper center", bbox_to_anchor=(0.38, 1.13), ncol=3)
    titles(fig, "How long each step of disaster aid takes, by hazard",
           "Median days, declared county cases observed for at least 36 months.", src)
    save(fig, out, "04_timing.png")


# ---------------------------------------------------------------- scored charts
def fdr_by_hazard(scored, out, src):
    s = scored[(scored.damage_total_usd > 0) & (scored.grants_usd > 0)].copy()
    s["log_fdr"] = np.log10(s.grants_usd / s.damage_total_usd)
    s["hazard"] = norm_hazard(s.fema_hazard)
    order = s.groupby("hazard").log_fdr.median().sort_values().index.tolist()
    summary = s.groupby("hazard").agg(cases=("case_id", "count"), median_fdr=("log_fdr", "median"))
    summary["median_fdr"] = 10 ** summary.median_fdr
    summary.reindex(order).to_csv(os.path.join(out, "fdr_by_hazard.csv"))

    fig = plt.figure(figsize=(9, 5.6))
    ax = fig.add_axes([0.24, 0.15, 0.60, 0.65])
    data = [s.loc[s.hazard == h, "log_fdr"].values for h in order]
    bp = ax.boxplot(data, **HORIZONTAL, widths=0.55, patch_artist=True, showfliers=False,
                    medianprops=dict(color=INK, linewidth=2), whiskerprops=dict(color=AXIS),
                    capprops=dict(color=AXIS), boxprops=dict(facecolor=BLUE_LIGHT, edgecolor=SERIES[0]))
    ax.axvline(0, color=INK2, linewidth=1, linestyle="--")
    ax.text(0.03, len(order) + 0.45, "Grants = damage", fontsize=8.5, color=INK2)
    edge = blended_transform_factory(ax.transAxes, ax.transData)
    ax.text(1.02, len(order) + 0.45, "Median", transform=edge, fontsize=8.5, color=INK2)
    for i, h in enumerate(order, start=1):
        ax.text(1.02, i, f"{10 ** np.median(data[i - 1]):.2g}×", transform=edge, va="center", fontsize=9.5,
                color=INK)
    ax.set_yticks(range(1, len(order) + 1))
    ax.set_yticklabels([f"{HAZARD_LABEL.get(h, h)}  (n={summary.loc[h, 'cases']:,})" for h in order], color=INK)
    ax.xaxis.set_major_formatter(FuncFormatter(times_fmt))
    ax.xaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.set_xlabel("Federal grants ÷ NOAA damage, per county-disaster case (log scale)")
    ax.spines["left"].set_visible(False)
    ax.tick_params(axis="y", length=0)
    titles(fig, "Federal grants per dollar of recorded damage, by hazard type",
           "Boxes: middle half of cases; whiskers: up to 1.5× that range. Outliers not drawn.", src)
    save(fig, out, "05_fdr_by_hazard.png")


# Model 2 coefficients as reported in the Stage 2 handoff (logistic regression, ~83k damaging storms).
MODEL2_COEFS = {"hurricane": 0.3859, "flood": 0.3628, "winter": 0.2223, "wildfire": -0.1720,
                "severe_storm": -0.3957}


def declaration_odds(out, src):
    t = pd.Series(MODEL2_COEFS).sort_values()
    t.rename("coefficient").to_csv(os.path.join(out, "declaration_coefficients.csv"))
    fig = plt.figure(figsize=(9, 4.8))
    ax = fig.add_axes([0.20, 0.18, 0.73, 0.60])
    colors = [SERIES[0] if v > 0 else "#ec4647" for v in t]
    ax.barh(range(len(t)), t.values, color=colors, height=0.6)
    for i, v in enumerate(t.values):
        ax.text(v + (0.012 if v > 0 else -0.012), i, f"{v:+.2f}", va="center",
                ha="left" if v > 0 else "right", fontsize=9, color=INK)
    ax.axvline(0, color=AXIS, linewidth=1)
    ax.set_yticks(range(len(t)))
    ax.set_yticklabels([HAZARD_LABEL[h] for h in t.index], color=INK)
    ax.set_xlim(-0.55, 0.55)
    ax.set_xlabel("Model coefficient (log-odds of a federal declaration, same damage)")
    ax.spines["left"].set_visible(False)
    ax.tick_params(axis="y", length=0)
    ax.xaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    fig.text(0.20, 0.83, "← less likely to be declared", fontsize=8.5, color=INK2)
    fig.text(0.93, 0.83, "more likely to be declared →", fontsize=8.5, color=INK2, ha="right")
    titles(fig, "At equal damage, hurricanes and floods are likelier to be declared disasters",
           "Stage 2 Model 2 (logistic regression on ~83,000 damaging storm cases), hazard coefficients.",
           "Source: GeoRisk-Spark Stage 2 model output. Coefficients are relative to the model's reference "
           "category; they show association, not cause.")
    save(fig, out, "06_declaration_odds.png")


def top20(scored, top20_csv, out, src):
    t = county_table(scored)
    t = t[t.damage_usd >= 10e6].nsmallest(20, "funding_gap_usd").reset_index(drop=True)
    t.index += 1
    t.to_csv(os.path.join(out, "top20_recomputed.csv"), index_label="rank")
    if top20_csv is not None and "county_fips" in top20_csv:
        same = set(t.county_fips) == set(top20_csv.county_fips)
        print(f"  top-20 check against Stage 2's CSV: {'same 20 counties' if same else 'DIFFERENT - ask William'}")

    gulf = t.state_fips.isin(GULF_STATES)
    fig = plt.figure(figsize=(9, 7.5))
    ax = fig.add_axes([0.27, 0.12, 0.66, 0.72])
    ys = np.arange(len(t))[::-1]
    ax.barh(ys, -t.funding_gap_usd / 1e6, color=np.where(gulf, SERIES[0], SERIES[1]), height=0.68)
    for y, v in zip(ys, -t.funding_gap_usd / 1e6):
        ax.text(v + 1, y, f"${v:,.0f}M", va="center", fontsize=8.5, color=INK)
    ax.set_yticks(ys)
    ax.set_yticklabels([f"{i}. {c}" for i, c in zip(t.index, t.county)], color=INK)
    ax.set_xlabel("Cumulative funding gap: expected minus actual grants ($ millions)")
    ax.spines["left"].set_visible(False)
    ax.tick_params(axis="y", length=0)
    ax.xaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.legend(handles=[Patch(color=SERIES[0], label=f"Gulf Coast state: TX, LA, MS, AL, FL ({gulf.sum()} of 20)"),
                       Patch(color=SERIES[1], label="Other state")], frameon=False, fontsize=9, loc="lower right")
    titles(fig, "Counties flagged for review: largest gaps between expected and actual grants",
           "Declared disasters 2015–2024 combined, counties with at least $10M of NOAA damage.",
           src + " Expected grants come from a model that explains about 30% of the variation.")
    save(fig, out, "07_top20.png")


BRACKET_ORDER = [("0", "$0 reported"), ("<$15,000", "Under $15k"), ("$15,000-$30,000", "$15k–30k"),
                 ("$30,001-$60,000", "$30k–60k"), ("$60,001-$120,000", "$60k–120k"),
                 ("$120,001-$175,000", "$120k–175k"), (">$175,000", "Over $175k")]


def household_approval(h, out, src):
    if h is None:
        print("  skipped household approval chart (no household_approval_by_income file)")
        return
    h = h.set_index(h.income_bracket.str.strip())
    keys = [k for k, _ in BRACKET_ORDER if k in h.index]
    t = h.loc[keys].copy()
    t["label"] = [dict(BRACKET_ORDER)[k] for k in keys]
    t.to_csv(os.path.join(out, "household_approval.csv"))
    fig = plt.figure(figsize=(9, 5.4))
    ax = fig.add_axes([0.12, 0.17, 0.84, 0.62])
    xs = np.arange(len(t))
    ax.bar(xs, t.approval_rate_pct, color=SERIES[0], width=0.62)
    for x, v, n in zip(xs, t.approval_rate_pct, t.households):
        ax.text(x, v + 1, f"{v:.0f}%", ha="center", fontsize=9.5, color=INK)
        ax.text(x, -7.5, f"{n / 1e6:.1f}M", ha="center", fontsize=8, color=INK2)
    ax.text(-0.75, -7.5, "Households", ha="right", fontsize=8, color=INK2)
    ax.set_xticks(xs)
    ax.set_xticklabels(t.label, color=INK)
    ax.tick_params(axis="x", length=0, pad=4)
    ax.set_ylim(0, max(60, t.approval_rate_pct.max() + 8))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0f}%"))
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.set_ylabel("Registrations approved for household aid")
    titles(fig, "Share of FEMA household-aid registrations approved, by reported income",
           f"{t.households.sum() / 1e6:.1f}M household registrations, 2002–2026. Income is the applicant's "
           "self-reported bracket.",
           "Source: GeoRisk-Spark Stage 2 (Model 3) on OpenFEMA IHP Valid Registrations. "
           "Approval = found eligible for aid; brackets with no income reported shown as '$0 reported'.")
    save(fig, out, "08_household_approval.png")


# ---------------------------------------------------------------- insight charts (why the patterns happen)
SIZE_BINS = [0, 1e6, 1e7, 1e8, 1e9, 1e13]
SIZE_LABELS = ["Under $1M", "$1–10M", "$10–100M", "$100M–1B", "Over $1B"]


def aid_by_size(scored, out, src):
    """Grants per damage dollar fall steeply as disasters get bigger; Gulf vs rest at equal size."""
    s = scored[scored.damage_total_usd > 0].copy()
    s["fdr"] = s.grants_usd / s.damage_total_usd
    s["size"] = pd.cut(s.damage_total_usd, SIZE_BINS, labels=SIZE_LABELS)
    s["gulf"] = s.state_fips.isin(GULF_STATES)
    pos = s[s.grants_usd > 0]
    slope = np.polyfit(np.log10(pos.damage_total_usd), np.log10(pos.grants_usd), 1)[0]
    t = s.groupby("size", observed=True).agg(cases=("fdr", "size"), median_fdr=("fdr", "median"),
                                              damage_usd=("damage_total_usd", "sum"))
    t["damage_share"] = t.damage_usd / t.damage_usd.sum()
    g = s.groupby(["size", "gulf"], observed=True).fdr.median().unstack()
    g.columns = ["rest_median_fdr", "gulf_median_fdr"]
    t.join(g).assign(loglog_slope=slope).to_csv(os.path.join(out, "aid_by_size.csv"))
    print(f"  grants rise {2 ** slope - 1:.0%} when damage doubles (log-log slope {slope:.2f})")

    fig = plt.figure(figsize=(9, 5.4))
    ax = fig.add_axes([0.10, 0.15, 0.86, 0.66])
    xs = np.arange(len(t))
    w = 0.36
    ax.bar(xs - w / 2 - 0.01, g.gulf_median_fdr.values, width=w, color=SERIES[0], label="Gulf Coast states")
    ax.bar(xs + w / 2 + 0.01, g.rest_median_fdr.values, width=w, color=SERIES[1], label="Rest of the country")
    for x, a, b in zip(xs, g.gulf_median_fdr.values, g.rest_median_fdr.values):
        ax.text(x - w / 2 - 0.01, a * 1.12, f"{a:.2g}×", ha="center", fontsize=8.5, color=INK)
        ax.text(x + w / 2 + 0.01, b * 1.12, f"{b:.2g}×", ha="center", fontsize=8.5, color=INK)
    ax.set_yscale("log")
    ax.axhline(1, color=INK2, linewidth=1, linestyle="--")
    ax.text(len(t) - 0.5, 1.12, "Grants = damage", ha="right", fontsize=8.5, color=INK2)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}×"))
    ax.set_xticks(xs)
    ax.set_xticklabels([f"{l}\n(n={n:,})" for l, n in zip(t.index, t.cases)], color=INK)
    ax.tick_params(axis="x", length=0)
    ax.set_ylabel("Grants per dollar of NOAA damage (typical case)")
    ax.set_xlabel("Size of the disaster in the county (NOAA damage)")
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.legend(frameon=False, fontsize=9, loc="upper right")
    titles(fig, "Bigger disasters get far less federal money per dollar of damage",
           "Median grants ÷ NOAA damage by disaster size. At equal size, Gulf and other counties look alike.", src)
    save(fig, out, "09_aid_by_size.png")


def declaration_coverage(panel, out, src):
    """How much storm damage never got a federal declaration, by hazard and by size."""
    p = panel[(panel.damage_total_usd > 0) & ~panel.state_fips.isin(["72", "78"])].copy()
    if "incident_type" in p:
        p = p[p.incident_type.fillna("") != "Biological"]
    p["hazard"] = norm_hazard(p.storm_hazard)
    keys = ["hurricane", "flood", "tornado", "wildfire", "winter", "severe_storm"]
    rows = []
    for h in keys:
        d = p[p.hazard == h]
        und = d.loc[~d.declared.astype(bool), "damage_total_usd"].sum()
        rows.append({"hazard": h, "damage_usd": d.damage_total_usd.sum(), "undeclared_usd": und,
                     "undeclared_share": und / d.damage_total_usd.sum()})
    t = pd.DataFrame(rows).set_index("hazard").sort_values("undeclared_share")
    total = p.damage_total_usd.sum()
    und_total = p.loc[~p.declared.astype(bool), "damage_total_usd"].sum()
    t.to_csv(os.path.join(out, "declaration_coverage.csv"))
    print(f"  undeclared storm damage: ${und_total / 1e9:.1f}bn ({und_total / total:.0%} of all damage)")

    fig = plt.figure(figsize=(9, 5.0))
    ax = fig.add_axes([0.20, 0.15, 0.62, 0.66])
    ys = np.arange(len(t))
    ax.barh(ys, t.undeclared_share * 100, color=SERIES[0], height=0.62)
    edge = blended_transform_factory(ax.transAxes, ax.transData)
    ax.text(1.03, len(t) - 0.35, "Undeclared", transform=edge, fontsize=8.5, color=INK2)
    for y, (sh, usd) in zip(ys, zip(t.undeclared_share, t.undeclared_usd)):
        ax.text(sh * 100 + 1.5, y, f"{sh:.0%}", va="center", fontsize=9.5, color=INK)
        ax.text(1.03, y, f"${usd / 1e9:,.1f}bn", transform=edge, va="center", fontsize=9.5, color=INK)
    ax.set_yticks(ys)
    ax.set_yticklabels([HAZARD_LABEL[h] for h in t.index], color=INK)
    ax.set_xlim(0, 100)
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0f}%"))
    ax.set_xlabel("Share of the hazard's recorded storm damage with no federal declaration")
    ax.spines["left"].set_visible(False)
    ax.tick_params(axis="y", length=0)
    ax.xaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    titles(fig, f"${und_total / 1e9:.0f}bn of storm damage ({und_total / total:.0%}) never got a federal declaration",
           "NOAA storm damage 2015–2024 in county cases, by hazard.", src)
    save(fig, out, "10_undeclared_damage.png")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", required=True, help="folder holding stage2_outputs/ and panel/")
    ap.add_argument("--out", default="charts")
    ap.add_argument("--no-titles", action="store_true", help="omit chart titles (for slides that carry their own)")
    args = ap.parse_args()
    global SHOW_TITLES
    SHOW_TITLES = not args.no_titles
    os.makedirs(args.out, exist_ok=True)
    src = "Source: GeoRisk-Spark pipeline on FEMA, NOAA Storm Events and USAspending data. Excludes PR and USVI."

    scored = load_scored(args.data)
    counties = load_counties(args.data)
    print("Maps")
    t = maps(scored, counties, args.out, src)
    interactive_maps(t, counties, args.out)
    print("Scored-case charts")
    fdr_by_hazard(scored, args.out, src)
    declaration_odds(args.out, src)
    top20(scored, load_top20(args.data), args.out, src)
    household_approval(load_household(args.data), args.out, src)
    aid_by_size(scored, args.out, src)
    print("Panel charts")
    try:
        panel = load_panel(args.data)
    except SystemExit as e:
        print(f"  skipped funding lag and timing charts: {e}")
        return
    panel["fema_hazard"] = panel.get("fema_hazard")
    funding_lag(panel, args.out, src)
    declaration_coverage(panel, args.out, src)
    timing(panel, args.out, src)


if __name__ == "__main__":
    main()
