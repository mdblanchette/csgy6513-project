# GeoRisk-Spark Stage 3

Stage 3 loads the Stage 2 results into MongoDB, runs the funding analyses, and draws the charts and interactive county map used in the presentation and report.

## Setup

Get the Stage 1 panel and Stage 2 outputs from NYU Dataproc:

```bash
hdfs dfs -get /user/wn2147_nyu_edu/georisk/gold ~/stage2_outputs
hdfs dfs -get /user/mdb9910_nyu_edu/georisk/gold/county_disaster_panel ~/panel
tar czf ~/georisk_data.tgz -C ~ stage2_outputs panel
```

Download `georisk_data.tgz`, then from this folder:

```bash
mkdir -p data && tar xzf ~/Downloads/georisk_data.tgz -C data
docker compose up -d                      # starts MongoDB 7
pip install -r requirements.txt
```

## Run

```bash
python load_mongo.py --data data                                 # MongoDB collections, indexes, timed queries
python make_charts.py --data data --out outputs/charts           # presentation charts and CSV tables
python analysis/exhibits.py --data data --out outputs/exhibits   # analyses, report charts, interactive map
python analysis/architecture.py                                  # architecture diagram
python analysis/audit.py data                                    # recheck of the headline numbers
```

`load_mongo.py` builds three collections in the `georisk` database: `county_profiles` (one document per county, with its disasters and map outline, 2dsphere index), `county_scored` (one per county-disaster case) and `top20_scorecard`. Indexed queries return in about 1–2 ms; the output of a full run is in `outputs/charts/mongo_demo_output.txt`.

Finished charts, the interactive maps and `facts.json` (every number behind the charts) are in `outputs/`.
