#!/usr/bin/env bash
# Clean FEMA's household-aid file, then rebuild the panel with the new aid columns. Run from ~/csgy6513-project/stage1-ingestion:
#   nohup bash scripts/add_new_aid.sh > new_aid.log 2>&1 &
# Needs silver/usaspending_disaster_aid (src/clean_usaspending.py) to exist already.
set -euo pipefail
GEO=${GEO:?run first: export GEO=/user/$(whoami)/georisk}
cd "$(dirname "$0")/.."
echo "== 1/2 household aid (clean_ihp.py): $(date)"
spark-submit --deploy-mode client src/clean_ihp.py --base "$GEO"
echo "== 2/2 panel with the new aid (build_panel.py): $(date)"
spark-submit --deploy-mode client src/build_panel.py --base "$GEO"
echo "== all done: $(date)"
