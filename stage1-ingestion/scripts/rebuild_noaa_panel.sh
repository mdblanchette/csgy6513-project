#!/usr/bin/env bash
# Rebuild storm_damage (after a fix to clean_noaa.py), then the panel, then the no-damage check.
# Run from ~/csgy6513-project/stage1-ingestion:   nohup bash scripts/rebuild_noaa_panel.sh > rebuild.log 2>&1 &
set -euo pipefail
GEO=${GEO:?run first: export GEO=/user/$(whoami)/georisk}
cd "$(dirname "$0")/.."
echo "== 1/3 storm damage (clean_noaa.py): $(date)"
spark-submit --deploy-mode client src/clean_noaa.py --base "$GEO"
echo "== 2/3 panel (build_panel.py): $(date)"
spark-submit --deploy-mode client src/build_panel.py --base "$GEO"
echo "== 3/3 no-damage check (diag_no_damage.py): $(date)"
spark-submit --deploy-mode client src/diag_no_damage.py --base "$GEO"
echo "== all done: $(date)"
