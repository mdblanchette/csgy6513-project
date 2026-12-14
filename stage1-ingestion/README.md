# GeoRisk-Spark: Stage 1 (data ingestion)

## On NYU Dataproc (Spark 3.5.3)

```bash
cd ~/csgy6513-project/stage1-ingestion
export GEO=/user/$(whoami)/georisk

HDFS_BASE=$GEO bash scripts/download_raw.sh                       # raw files -> HDFS $GEO/raw
bash scripts/share_with_team.sh wn2147 lh3983                     # teammates get read-only access

spark-submit --deploy-mode client src/clean_fema.py --base $GEO   # -> $GEO/silver/declarations, fema_pa_aid
spark-submit --deploy-mode client src/clean_noaa.py --base $GEO   # -> $GEO/silver/storm_damage
spark-submit --deploy-mode client src/build_panel.py --base $GEO  # -> $GEO/gold/county_disaster_panel (add --explain for the join plan)
```

Large datasets and benchmarks (Dataproc):

```bash
HDFS_BASE=$GEO nohup bash scripts/download_large.sh ihp         > dl_ihp.log 2>&1 &   # FEMA household aid, 26.3M rows
HDFS_BASE=$GEO nohup bash scripts/download_large.sh usaspending > dl_usa.log 2>&1 &   # USAspending FY2015-2024
nohup bash scripts/benchmark_panel.sh > bench.log 2>&1 &                                # 6 timed panel builds
nohup bash scripts/benchmark_usaspending.sh > bench_usa.log 2>&1 &                     # 117 GB step on 16, 32, 64 cores

# 117 GB of USAspending CSV -> $GEO/bronze/usaspending_assistance (all rows, Parquet)
#                           -> $GEO/silver/usaspending_disaster_aid (disaster aid only)
nohup spark-submit --deploy-mode client src/clean_usaspending.py --base $GEO > clean_usa.log 2>&1 &
# after editing the program list in the script, redo only the filter step (minutes, not a 117 GB re-read):
nohup spark-submit --deploy-mode client src/clean_usaspending.py --base $GEO --from-bronze > clean_usa2.log 2>&1 &

# FEMA household aid -> $GEO/silver/fema_ihp_registrations, fema_ihp_by_county; then rebuild the panel with all aid
nohup bash scripts/add_new_aid.sh > new_aid.log 2>&1 &
spark-submit --deploy-mode client src/diag_no_damage.py --base $GEO   # where aid goes when NOAA recorded no damage
```

`--deploy-mode client` keeps the script's printed summary in your terminal (Dataproc's default
cluster mode sends it to YARN logs instead).

## On a laptop (optional)

Needs Java 17 and Python 3.11.

```bash
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
bash scripts/download_raw.sh
spark-submit src/clean_fema.py
spark-submit src/clean_noaa.py
```

`HANDOFF.md` describes the output tables for the rest of the team.
