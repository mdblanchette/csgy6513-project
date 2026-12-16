"""Draws the GeoRisk-Spark architecture diagram as a hand-laid SVG (outputs/exhibits/ex_architecture.svg).

The SVG is drawn in points at its printed size (6.8 in = 489.6 pt wide), so its type sizes are real point sizes.
Every number on the diagram comes from the Stage 1 and Stage 2 handoffs or the Stage 3 loader output.
Run from the repository root: python analysis/architecture.py
"""
from pathlib import Path

NAVY, TEAL, SLATE, LIGHT = "#10283C", "#287B7D", "#64748B", "#EDF3F5"
INK, MUTED, RULE = "#1B2733", "#5B6676", "#C3CDD5"
W = 489.6                 # printed width in points
X0 = 66                   # body starts after the band-label column
BODY = W - X0 - 10        # right gutter for the bypass route
TS, LS, MS = 8.2, 7.2, 7.3   # title, line and monospace sizes (pt)
LH = 9.9                  # line height for box text
out = []


def esc(s):
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def text(x, y, s, size=LS, weight=400, color=INK, anchor="start", italic=False, mono=False):
    fam = ' font-family="DejaVu Sans Mono, monospace"' if mono else ""
    sty = ' font-style="italic"' if italic else ""
    out.append(f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" font-weight="{weight}" fill="{color}" '
               f'text-anchor="{anchor}"{fam}{sty}>{esc(s)}</text>')


def rect(x, y, w, h, fill="white", stroke=RULE, sw=0.7):
    out.append(f'<rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" rx="1.5" fill="{fill}" '
               f'stroke="{stroke}" stroke-width="{sw}"/>')


def box(x, y, w, h, title, lines=(), fill="white", stroke=RULE, mono=False, tcolor=INK, lcolor=MUTED):
    rect(x, y, w, h, fill, stroke)
    titles = title if isinstance(title, (list, tuple)) else [title]
    cy = y + 12
    for t in titles:
        text(x + 5, cy, t, size=MS if mono else TS, weight=600, color=tcolor, mono=mono)
        cy += LH + 0.4
    for ln in lines:
        text(x + 5, cy, ln, color=lcolor)
        cy += LH


def line(points, color=SLATE, dash=False):
    d = ' stroke-dasharray="2.5 1.8"' if dash else ""
    pts = list(points)
    x2, y2 = pts[-1]
    pts[-1] = (x2, y2 - 3)
    out.append(f'<polyline points="{" ".join(f"{a:.1f},{b:.1f}" for a, b in pts)}" fill="none" stroke="{color}" '
               f'stroke-width="0.75"{d}/>')
    out.append(f'<path d="M{x2 - 2.6:.1f},{y2 - 4:.1f} L{x2:.1f},{y2:.1f} L{x2 + 2.6:.1f},{y2 - 4:.1f} Z" fill="{color}"/>')


def down(x, y1, y2, color=SLATE):
    line([(x, y1), (x, y2)], color)


def band(y, h, name, sub):
    out.append(f'<rect x="0" y="{y:.1f}" width="{X0 - 8}" height="{h:.1f}" fill="{LIGHT}"/>')
    text(5, y + 12.5, name, size=7.8, weight=700, color=NAVY)
    for i, s in enumerate(sub):
        text(5, y + 23.5 + 9 * i, s, size=6.9, color=MUTED)


def cols(n, gap=6.0):
    w = (BODY - gap * (n - 1)) / n
    return [(X0 + i * (w + gap), w) for i in range(n)]


GAP = 20
y = 2
# ---- Sources ----
h = 46
band(y, h, "SOURCES", ["Public federal", "data, Nov 2026"])
src = [("USAspending", ["FY2015–2024, 98 CSVs", "117.07 GB · 92.5M rows"]),
       ("FEMA household aid", ["Registrations 2002–26", "11.31 GB · 26.3M rows"]),
       ("FEMA declarations, PA", ["69,052 declarations", "852,114 projects"]),
       ("NOAA Storm Events", ["+ NWS zone files", "639,489 events"])]
for (x, w), (t, ls) in zip(cols(4), src):
    box(x, y, w, h, t, ls)
    down(x + w / 2, y + h, y + h + GAP)
y += h + GAP

# ---- Bronze ----
h = 46
band(y, h, "BRONZE", ["Stage 1", "raw files"])
box(X0, y, BODY, h, "HDFS on NYU Dataproc (YARN): raw files landed unchanged",
    ["117 GB of spending CSV rewritten as 7.06 GB of Parquet, partitioned by year",
     "128.6 GB and about 120M records; COVID-19 declarations filtered out"], fill="#F6F9FA")
down(X0 + BODY * 0.30, y + h, y + h + GAP)
text(X0 + BODY * 0.30 + 5, y + h + 11.5, "Spark DataFrames + Spark SQL · broadcast joins",
     size=6.8, color=MUTED, italic=True)
y += h + GAP

# ---- Silver ----
h = 50
band(y, h, "SILVER", ["Stage 1, six", "clean tables"])
silver = [(["declarations"], "per county"), (["fema_pa_aid"], "852,114 rows"),
          (["storm_damage"], "per county"), (["usaspending_", "disaster_aid"], "2.5M rows"),
          (["fema_ihp_", "by_county"], "per county"), (["fema_ihp_", "registrations"], "26.3M rows")]
scols = cols(6, gap=4)
for (x, w), (t, sub) in zip(scols, silver):
    box(x, y, w, h, t, [sub], mono=True)
for x, w in scols[:5]:
    down(x + w / 2, y + h, y + h + GAP + 6)
out.append(f'<rect x="{X0 + 2:.1f}" y="{y + h + 5:.1f}" width="335" height="11" fill="white"/>')
text(X0 + 3, y + h + 12, "time-window joins: storms ±2 days of incident; loans within 730 days",
     size=6.8, color=MUTED, italic=True)
silver_bottom = y + h
y += h + GAP + 6

# ---- Gold ----
h = 46
band(y, h, "GOLD", ["Stage 1,", "analysis table"])
gw = scols[4][0] + scols[4][1] - X0
box(X0, y, gw, h, "gold/county_disaster_panel (Parquet)",
    ["83,757 county-storm cases: 9,202 declared, 74,555 not",
     "NOAA damage, all federal money, PA obligated by month"],
    fill="#F6F9FA", stroke=TEAL)
gold_bottom = y + h
y += h + GAP

# ---- Models ----
h = 66
band(y, h, "MODELS", ["Stage 2", "Spark MLlib,", "80/20 hold-out"])
mcols = cols(3)
models = [("Model 1 · grant amount", ["4,112 declared cases", "≥ $10k damage, ≥ 12 months",
                                      "Linear reg. + random forest", "Test R² 0.28 / 0.29"]),
          ("Model 2 · declaration", ["All 83,757 cases", "(9,202 declared)",
                                     "Logistic regression", "Test ROC-AUC 0.90"]),
          ("Model 3 · households", ["26.3M registrations,", "read from silver",
                                            "Logistic regression", "Test ROC-AUC 0.75"])]
for (x, w), (t, ls) in zip(mcols, models):
    box(x, y, w, h, t, ls)
for x, w in mcols[:2]:
    down(x + w / 2, gold_bottom, y)
sx, sw = scols[5]
mx, mw = mcols[2]
line([(sx + sw / 2, silver_bottom), (sx + sw / 2, y - 8), (mx + mw * 0.80, y - 8), (mx + mw * 0.80, y)], color=TEAL)
models_top, models_bottom = y, y + h
y += h + GAP

# ---- Results ----
h = 46
band(y, h, "RESULTS", ["Stage 2", "outputs"])
res = [(["county_disaster_", "scored"], "4,112 scored cases"),
       (["top20_underfunded_", "counties"], "20 counties for review"),
       (["household_approval_", "by_income"], "8 income brackets")]
for (x, w), (t, sub) in zip(mcols, res):
    box(x, y, w, h, t, [sub], mono=True)
down(mcols[0][0] + mcols[0][1] * 0.35, models_bottom, y)
line([(mcols[0][0] + mcols[0][1] * 0.75, models_bottom), (mcols[0][0] + mcols[0][1] * 0.75, models_bottom + 8),
      (mcols[1][0] + mcols[1][1] * 0.35, models_bottom + 8), (mcols[1][0] + mcols[1][1] * 0.35, y)])
down(mcols[2][0] + mcols[2][1] / 2, models_bottom, y)
res_bottom = y + h
y += h + GAP

# ---- MongoDB ----
h = 88
band(y, h, "SERVING", ["Stage 3", "MongoDB 7,", "PyMongo loader,", "rebuild < 1 s"])
rect(X0, y, BODY, h, fill=NAVY, stroke=NAVY)
text(X0 + 6, y + 13, "MongoDB serving layer: three indexed collections", size=TS,
     weight=600, color="white")
coll = [("county_profiles", ["1,854 county documents,", "disasters embedded", "Index: 2dsphere outline"]),
        ("county_scored", ["4,112 county-disaster docs", "Indexes: state + county;", "hazard + year; gap"]),
        ("top20_scorecard", ["20 flagged counties", "Index: rank"])]
cw = (BODY - 12 - 10) / 3
for i, (t, ls) in enumerate(coll):
    x = X0 + 6 + i * (cw + 5)
    rect(x, y + 20, cw, h - 26, fill="#1C3A52", stroke="#3E5B72", sw=0.5)
    text(x + 5, y + 33, t, size=MS, weight=600, color="white", mono=True)
    for j, ln in enumerate(ls):
        text(x + 5, y + 45 + LH * j, ln, color="#C9D6E0")
for i in (0, 1):
    down(mcols[i][0] + mcols[i][1] / 2, res_bottom, y)
mongo_bottom = y + h
y += h + GAP

# ---- Outputs ----
h = 50
band(y, h, "OUTPUTS", ["What a client", "receives"])
outs = [("County lookups", ["Indexed queries, 1.0–2.2 ms", "Point-in-county lookup"], "IMPLEMENTED", TEAL),
        ("Interactive county map", ["plotly HTML from the", "scored data"], "PROTOTYPE", "#8A6D1F"),
        ("Report exhibits", ["matplotlib, from Stage 2", "outputs and the panel"], "IMPLEMENTED", TEAL)]
for (x, w), (t, ls, st, c) in zip(mcols, outs):
    box(x, y, w, h, t, ls)
    text(x + 5, y + h - 6, st, size=6.8, weight=700, color=c)
for i in (0, 1):
    down(mcols[i][0] + mcols[i][1] / 2, mongo_bottom, y)
# household results bypass MongoDB and go to the report exhibits
hx = mcols[2][0] + mcols[2][1] - 12
line([(hx, res_bottom), (hx, res_bottom + 7), (W - 4, res_bottom + 7), (W - 4, y - 8), (hx, y - 8), (hx, y)],
     dash=True)
text(mcols[2][0] + 3, res_bottom + 16, "household results feed the report", size=6.8, color=MUTED, italic=True)
H = y + h + 2

svg = (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H:.0f}" width="{W}pt" height="{H:.0f}pt" '
       f'font-family="Inter, sans-serif">\n' + "\n".join(out) + "\n</svg>\n")
out = Path(__file__).resolve().parent.parent / "outputs" / "exhibits" / "ex_architecture.svg"
out.parent.mkdir(parents=True, exist_ok=True)
out.write_text(svg)
print("wrote", out.relative_to(out.parents[2]), f"({W} x {H:.0f} pt)")
