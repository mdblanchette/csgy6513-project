#!/usr/bin/env bash
# Benchmark: rebuild the county-disaster panel under different settings, one after another, and record for each
# the build time, total time, number of output files, output size and its Spark application ID.
#
# Run on Dataproc from the repo folder:   nohup bash scripts/benchmark_panel.sh > bench.log 2>&1 &
# Results: bench_results.csv, plus a table at the end of bench.log. Each run's full log is bench_<run>.log;
# the 'compact' and 'nobroadcast' logs also hold Spark's physical plans (broadcast vs sort-merge join).
# Outputs go to $GEO/bench/, never to the real gold/ table.
set -uo pipefail

GEO=${GEO:?run first: export GEO=/user/$(whoami)/georisk}
cd "$(dirname "$0")/.."
OUT=$GEO/bench
RESULTS=bench_results.csv
NO_BROADCAST_CONF="--conf spark.sql.autoBroadcastJoinThreshold=-1 --conf spark.sql.adaptive.autoBroadcastJoinThreshold=-1"
fixed() { echo "--conf spark.dynamicAllocation.enabled=false --num-executors $1 --executor-cores 2 --executor-memory 4g"; }

echo "run,setting,build_s,total_s,files,size,spark_app" > "$RESULTS"

run() {  # run <name> <description> <spark-submit options> <build_panel options>
  local name=$1 desc=$2 sopts=$3 popts=$4
  local dest=$OUT/panel_$name log=bench_$name.log
  echo "== $name: $desc"
  local t0; t0=$(date +%s)
  # shellcheck disable=SC2086  # options are meant to split into separate arguments
  spark-submit --deploy-mode client $sopts src/build_panel.py --base "$GEO" --out "$dest" $popts > "$log" 2>&1
  local rc=$? t1; t1=$(date +%s)
  local built files size app
  built=$(grep -o "built in [0-9,]* s" "$log" | tr -dc '0-9\n' | tail -1)
  files=$(hdfs dfs -count "$dest" 2>/dev/null | awk '{print $2}')
  size=$(hdfs dfs -du -s -h "$dest" 2>/dev/null | awk '{print $1 $2}')
  app=$(grep -o "application_[0-9]*_[0-9]*" "$log" | head -1)
  [ "$rc" -eq 0 ] || built="FAILED (see $log)"
  echo "$name,\"$desc\",$built,$((t1 - t0)),$files,$size,$app" >> "$RESULTS"
  echo "   build ${built} s | total $((t1 - t0)) s | ${files} files | ${size} | ${app}"
}

run baseline    "as first built: broadcast join, many small files, autoscaling" ""                    "--no-compact"
run compact     "small-files fix"                                                ""                    "--explain"
run nobroadcast "small-files fix, broadcast joins turned off"                    "$NO_BROADCAST_CONF"  "--no-broadcast --explain"
run exec2       "small-files fix, fixed 2 executors (2 cores, 4 GB each)"         "$(fixed 2)"          ""
run exec4       "small-files fix, fixed 4 executors (2 cores, 4 GB each)"         "$(fixed 4)"          ""
run exec8       "small-files fix, fixed 8 executors (2 cores, 4 GB each)"         "$(fixed 8)"          ""

echo
echo "=== benchmark results ==="
cat "$RESULTS"
echo
echo "Find each run by its spark_app ID in the Spark History Server: https://dataproc.hpc.nyu.edu/sparkhistory/"
