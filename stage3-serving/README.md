# GeoRisk-Spark Stage 3: serving layer, analysis and visualization

Stage 3 (Leo Ho) takes the Stage 1 panel and the Stage 2 model outputs and does three things:

1. **Serves the results from MongoDB.** It builds three collections, indexes each one for the questions a client
   asks, and times four queries.
2. **Runs the business analyses.** These cover disaster size against funding, the declaration gap, the hurricane
   funding lag and actual against expected grants by county.
3. **Draws every chart and the interactive county map** used in the presentation and the final report.

## Folder contents

| Path | What it does |
|---|---|
| `load_mongo.py` | Loads the Stage 2 outputs into MongoDB, builds the indexes, and runs four timed queries with `explain()` |
| `make_charts.py` | Draws the presentation charts (PNG), an interactive map page, and the CSV table behind each chart |
| `georisk_common.py` | Shared loading helpers: county codes kept as 5-character text, Gulf states, file locations |
| `analysis/exhibits.py` | Runs the size, declaration, timing and benchmark analyses. Draws the final report charts (SVG), the county map, the St. James scorecard chart and the interactive county map prototype. Writes `facts.json` with every number used |
| `analysis/architecture.py` | Draws the pipeline architecture diagram (SVG) |
| `analysis/audit.py` | Recomputes the headline numbers from the raw outputs as an independent check |
| `docker-compose.yml` | Starts MongoDB 7 in a container |
| `requirements.txt` | Python libraries |
| `outputs/charts/` | Presentation charts, their CSV tables, `maps_interactive.html` and `mongo_demo_output.txt` (the timed query run) |
| `outputs/exhibits/` | Final report charts, `facts.json`, `georisk_interactive_map.html` and a screenshot of the map prototype |

## 1. Get the inputs from NYU Dataproc

Stage 3 reads two Stage 2 outputs and the Stage 1 panel. In the Dataproc terminal:

```bash
hdfs dfs -get /user/wn2147_nyu_edu/georisk/gold ~/stage2_outputs
hdfs dfs -get /user/mdb9910_nyu_edu/georisk/gold/county_disaster_panel ~/panel
tar czf ~/georisk_data.tgz -C ~ stage2_outputs panel
```

Download `georisk_data.tgz`, then unpack it into a data folder. The repository's `.gitignore` excludes `data/`,
so the data is never committed:

```bash
mkdir -p data && tar xzf ~/Downloads/georisk_data.tgz -C data
```

You should now have:
- `data/stage2_outputs/county_disaster_scored`
- `data/stage2_outputs/top20_underfunded_counties`
- `data/stage2_outputs/household_approval_by_income`
- `data/panel/`

The county map shapes (`geojson-counties-fips.json`) are downloaded into the data folder on the first run.

## 2. Start MongoDB and install the libraries

From this folder, with Docker Desktop or Colima running (run `colima start` first if you use Colima):

```bash
docker compose up -d
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

## 3. Run

From this folder:

```bash
python load_mongo.py --data data                                 # MongoDB collections, indexes, timed queries
python make_charts.py --data data --out outputs/charts           # presentation charts and CSV tables
python analysis/exhibits.py --data data --out outputs/exhibits   # analyses, report charts, interactive map
python analysis/architecture.py                                  # architecture diagram
python analysis/audit.py data                                    # independent check of the headline numbers
```

To browse the database, open MongoDB Compass at `mongodb://localhost:27017` (database `georisk`).

## MongoDB design

| Collection | One document is | Count | Indexes |
|---|---|---|---|
| `county_profiles` | One county: its totals, every scored disaster embedded, and its outline as GeoJSON | 1,854 | 2dsphere on the outline |
| `county_scored` | One county in one disaster: damage, actual and expected grants, funding gap, hazard, year | 4,112 | (state, county); (hazard, year); funding gap |
| `top20_scorecard` | One county on Stage 2's review list | 20 | rank |

The county profile embeds a county's disasters and its outline so that a client application gets everything about
a county in one lookup, instead of three tables and two joins. The loader drops and rebuilds all collections on
every run, so it can be rerun safely after each data release. A full load takes under a second.

Timed queries (from `outputs/charts/mongo_demo_output.txt`; `explain()` shows `IXSCAN` for the indexed queries):

| Question | Index | Time |
|---|---|---|
| Louisiana parishes, most under-funded first | state + county | 1.8 ms |
| Which county contains New Orleans? | 2dsphere | 1.0 ms |
| Five largest single-disaster funding gaps | funding gap | 2.2 ms |
| Grants per dollar of damage, by hazard | none (aggregation) | 67.0 ms |

## Main results

These cover 2015–2024. Full figures are in `outputs/exhibits/facts.json`.

- **Undeclared damage.** $48.7bn of recorded storm damage (21% of $236.6bn in the 50 states and DC) came from storms with no federal major disaster declaration.
- **Disaster size.** The typical county disaster above $1bn received about 6¢ in federal grants per dollar of recorded damage (36 cases), against $2.55 for disasters under $1M.
- **Hurricane funding lag.** 63% of hurricane public assistance was obligated within 24 months, against 77–81% for floods and storms (declared cases observed for at least 36 months, 50 states and DC).
- **Calibrated benchmark.** Across 4,112 scored cases, actual grants total $44.2bn against $42.7bn expected.
- **Review list.** Twenty counties rank highest by the typical disaster's shortfall below the benchmark.

## Notes

- The grants-per-damage ratio uses NOAA's recorded damage, an estimate that often understates economic loss. It
  covers declared cases with recorded damage, which hold 41% of public-assistance dollars.
- Puerto Rico and the U.S. Virgin Islands are left out of the headline undeclared and timing figures (see the
  Stage 1 handoff on territory coverage).
- The county shapes file predates 2022, so two county codes (American Samoa 60020 and Guam 66010) have no outline.
  The loader lists any county it cannot draw.
- The declaration-odds chart uses the Model 2 coefficients from the Stage 2 handoff. If Model 2 is rerun, update
  `MODEL2_COEFS` in `make_charts.py` and the coefficients in `analysis/exhibits.py`.
- `analysis/exhibits.py` uses the Inter font if it is installed and otherwise falls back to matplotlib's default.
- The interactive maps load plotly's base map from cdn.plot.ly, so they need an internet connection when opened.
