#!/usr/bin/env bash
# Give teammates read-only access to your georisk folder in HDFS (run on Dataproc).
# Usage:  bash scripts/share_with_team.sh wn2147 lh3983
# Run it once after the georisk folder exists; folders you write later inherit the access.
set -euo pipefail

ME=$(whoami)                 # e.g. mdb9910_nyu_edu
BASE=/user/$ME/georisk

for netid in "$@"; do
  u="${netid}_nyu_edu"
  hdfs dfs -setfacl -m "user:$u:--x" "/user/$ME"          # lets them pass through your home folder (not list it)
  hdfs dfs -setfacl -R -m "user:$u:r-x" "$BASE"            # read what exists now
  hdfs dfs -setfacl -R -m "default:user:$u:r-x" "$BASE"    # and anything written later
  echo "shared $BASE with $u (read-only)"
done

hdfs dfs -getfacl "$BASE"
