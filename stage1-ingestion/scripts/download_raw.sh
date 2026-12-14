#!/usr/bin/env bash
# Download every raw file Stage 1 needs.
#
# On Dataproc (files go straight into HDFS, nothing piles up in your home folder):
#   HDFS_BASE=/user/<netid>_nyu_edu/georisk bash scripts/download_raw.sh
# On a laptop (files land in data/raw/):
#   bash scripts/download_raw.sh
# Pick NOAA years:  ... bash scripts/download_raw.sh 2010 2024     (default 2015-2024)
# Only the zone lookup files:   ZONES_ONLY=1 HDFS_BASE=... bash scripts/download_raw.sh
#
# Raw files are never edited. Re-running this script = the "monthly refresh".
set -euo pipefail

FIRST_YEAR=${1:-2015}
LAST_YEAR=${2:-2024}
HDFS_BASE=${HDFS_BASE:-}
ZONES_ONLY=${ZONES_ONLY:-}
RAW=data/raw
mkdir -p "$RAW/fema" "$RAW/noaa" "$RAW/nws"

# save <path under raw/> <url> [optional] : download, and if HDFS_BASE is set, move the file into HDFS
save() {
  if ! curl -fsSL -o "$RAW/$1" "$2"; then
    rm -f "$RAW/$1"
    if [ "${3:-}" = "optional" ]; then echo "  not available, skipped: $2"; return 0; fi
    echo "  FAILED: $2"; return 1
  fi
  if [ -n "$HDFS_BASE" ]; then
    hdfs dfs -mkdir -p "$HDFS_BASE/raw/$(dirname "$1")"
    hdfs dfs -put -f "$RAW/$1" "$HDFS_BASE/raw/$1"
    rm -f "$RAW/$1"
  fi
  echo "  saved $1"
}

if [ -z "$ZONES_ONLY" ]; then
echo "== FEMA disaster declarations (one row per declared county) =="
save fema/DisasterDeclarationsSummaries.parquet \
  "https://www.fema.gov/api/open/v2/DisasterDeclarationsSummaries.parquet"

echo "== FEMA Public Assistance funded projects (aid dollars by county) =="
save fema/PublicAssistanceFundedProjectsDetails.parquet \
  "https://www.fema.gov/api/open/v2/PublicAssistanceFundedProjectsDetails.parquet"
fi

echo "== NWS forecast-zone -> county lookups (every version we can get) =="
# Zones get renumbered, so older versions matter for 2015-2024 events. Each file is saved with the date it
# became valid. Add more lines here if you find older bpDDmmYY.dbx files (listed at weather.gov/gis/ZoneCounty).
while read -r valid name; do
  save "nws/zone_county_${valid}.dbx" "https://www.weather.gov/source/gis/Shapefiles/County/${name}.dbx" optional
done <<'VERSIONS'
2024-03-05 bp05mr24
2025-03-18 bp18mr25
2026-04-16 bp16ap26
VERSIONS

if [ -z "$ZONES_ONLY" ]; then
echo "== NOAA Storm Events details, $FIRST_YEAR-$LAST_YEAR =="
NOAA=https://www.ncei.noaa.gov/pub/data/swdi/stormevents/csvfiles
listing=$(curl -fsSL "$NOAA/")
for year in $(seq "$FIRST_YEAR" "$LAST_YEAR"); do
  # File names end in a creation date that changes, so look the current name up in the listing
  f=$(echo "$listing" | grep -o "StormEvents_details-ftp_v1.0_d${year}_c[0-9]*\.csv\.gz" | sort -u | tail -1 || true)
  if [ -z "$f" ]; then echo "  no file found for $year, skipping"; continue; fi
  save "noaa/$f" "$NOAA/$f"
done


# Record when this snapshot was taken (goes in HANDOFF.md)
date -u +"%Y-%m-%dT%H:%M:%SZ" > "$RAW/DOWNLOADED_AT.txt"
[ -n "$HDFS_BASE" ] && hdfs dfs -put -f "$RAW/DOWNLOADED_AT.txt" "$HDFS_BASE/raw/DOWNLOADED_AT.txt"
fi

if [ -n "$HDFS_BASE" ]; then
  echo "Done. Files in HDFS:"; hdfs dfs -ls -R "$HDFS_BASE/raw"
else
  echo "Done. Files:"; ls -lhR "$RAW"
fi
