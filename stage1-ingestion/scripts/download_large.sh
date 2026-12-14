#!/usr/bin/env bash
# Download the two large datasets into HDFS. Run on Dataproc, one command per dataset (they can run side by side):
#   HDFS_BASE=$GEO nohup bash scripts/download_large.sh ihp         > dl_ihp.log 2>&1 &
#   HDFS_BASE=$GEO nohup bash scripts/download_large.sh usaspending > dl_usa.log 2>&1 &
# USAspending years default to 2015-2024; pick others with:  ... download_large.sh usaspending 2017 2019
# Safe to re-run after a failure: anything already finished (marked _DONE in HDFS) is skipped.
# Each log records download speed, sizes and the column headers (needed to write the cleaning scripts).
set -euo pipefail

WHAT=${1:?say ihp or usaspending}
HDFS_BASE=${HDFS_BASE:?set it first, e.g. HDFS_BASE=$GEO}
FIRST=${2:-2015}
LAST=${3:-2024}
WORK=/tmp/georisk_dl_$(whoami)            # local scratch on the cluster's /tmp disk
HERE=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$WORK"

finished() { hdfs dfs -test -e "$1/_DONE"; }
speed() {  # speed <bytes> <seconds>
  local s=$2; [ "$s" -gt 0 ] || s=1
  echo "$(numfmt --to=si "$1")B in ${2}s, $(numfmt --to=si $(( $1 / s )))B/s"
}

if [ "$WHAT" = ihp ]; then
  DEST=$HDFS_BASE/raw/fema_ihp
  if finished "$DEST"; then echo "household aid already in HDFS, skipping"; exit 0; fi
  FILE=$WORK/ihp.csv
  ok=""
  for url in "https://www.fema.gov/about/reports-and-data/openfema/v2/IndividualsAndHouseholdsProgramValidRegistrationsV2.csv" \
             "https://www.fema.gov/api/open/v2/IndividualsAndHouseholdsProgramValidRegistrations.csv"; do
    echo "== household aid: trying $url"
    rm -f "$FILE"
    t0=$(date +%s)
    if curl -fL --retry 5 --retry-delay 30 -o "$FILE" "$url"; then ok=1; break; fi
  done
  [ -n "$ok" ] || { echo "FAILED: household aid could not be downloaded"; exit 1; }
  echo "downloaded $(speed "$(stat -c %s "$FILE")" $(( $(date +%s) - t0 )))"
  echo "header: $(head -1 "$FILE")"
  echo "rows (including header): $(wc -l < "$FILE")"
  hdfs dfs -mkdir -p "$DEST"
  hdfs dfs -put -f "$FILE" "$DEST/IndividualsAndHouseholdsProgramValidRegistrations.csv"
  hdfs dfs -touchz "$DEST/_DONE"
  rm -f "$FILE"
  echo "== done:"; hdfs dfs -du -s -h "$DEST"

elif [ "$WHAT" = usaspending ]; then
  BASE=https://files.usaspending.gov/award_data_archive
  for year in $(seq "$FIRST" "$LAST"); do
    DEST=$HDFS_BASE/raw/usaspending/FY$year
    if finished "$DEST"; then echo "FY$year already in HDFS, skipping"; continue; fi
    # File names carry a publication date that changes monthly, so look the current one up.
    name=$( (curl -fsSL "$BASE/?prefix=FY${year}_All_Assistance_Full" || true) \
            | grep -o "FY${year}_All_Assistance_Full_[0-9]*\.zip" | sort | tail -1 || true)
    if [ -z "$name" ]; then echo "FY$year: no file listed, skipping"; continue; fi
    echo "== FY$year: $name"
    t0=$(date +%s)
    if ! curl -fL --retry 5 --retry-delay 30 -o "$WORK/$name" "$BASE/$name"; then
      echo "FY$year: download FAILED, skipping (re-run the script later to retry)"
      rm -f "$WORK/$name"; continue
    fi
    echo "downloaded $(speed "$(stat -c %s "$WORK/$name")" $(( $(date +%s) - t0 )))"
    hdfs dfs -mkdir -p "$DEST"
    python3 "$HERE/zip_to_hdfs.py" "$WORK/$name" "$DEST"     # unzips straight into HDFS, prints sizes + header
    hdfs dfs -touchz "$DEST/_DONE"
    rm -f "$WORK/$name"
  done
  echo "== done:"; hdfs dfs -du -s -h "$HDFS_BASE/raw/usaspending"

else
  echo "unknown dataset '$WHAT': say ihp or usaspending"; exit 1
fi
