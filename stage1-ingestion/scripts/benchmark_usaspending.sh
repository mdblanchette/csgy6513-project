#!/usr/bin/env bash
# Scaling benchmark on the heaviest step: 117 GB of USAspending CSV -> Parquet, on more and more cores.
# Writes to $GEO/bench/usa_<run> and deletes it after each run; the real tables are never touched.
# Run from ~/csgy6513-project/stage1-ingestion:   nohup bash scripts/benchmark_usaspending.sh > bench_usa.log 2>&1 &
# Results: bench_usa_results.csv (one row per run) and bench_usa_<run>.log
set -euo pipefail
GEO=${GEO:?run first: export GEO=/user/$(whoami)/georisk}
cd "$(dirname "$0")/.."
OUT=bench_usa_results.csv
echo "run,executors_requested,cores_each,executors_got,total_cores,phase1_s,spark_app" > "$OUT"
# The original full run used NYU's default (2 executors x 1 core); its phase-1 time is the baseline.
echo "default_2x1,2,1,2,2,1562,application_1788279331828_8997" >> "$OUT"

for spec in "8 2" "16 2" "32 2"; do
  read -r n c <<< "$spec"
  run="exec${n}x${c}"
  echo "== $run ($n executors x $c cores, 4 GB each): $(date)"
  spark-submit --deploy-mode client \
    --conf spark.dynamicAllocation.enabled=false --num-executors "$n" --executor-cores "$c" --executor-memory 4g \
    src/clean_usaspending.py --base "$GEO" --phase1-only --bronze-out "$GEO/bench/usa_$run" \
    > "bench_usa_$run.log" 2>&1 || echo "   run failed, see bench_usa_$run.log"
  secs=$(grep -o "phase 1, CSV -> Parquet: [0-9]*" "bench_usa_$run.log" | grep -o "[0-9]*$" || echo "")
  app=$(grep -o "Spark app: application_[0-9_]*" "bench_usa_$run.log" | grep -o "application_[0-9_]*" || echo "")
  read -r used peak cores <<< "$( [ -n "$app" ] && python3 scripts/executors_used.py "$app" || echo "? ? ?")"
  total=$( [[ "$peak" =~ ^[0-9]+$ && "$cores" =~ ^[0-9]+$ ]] && echo $((peak * cores)) || echo "?")
  echo "$run,$n,$c,$peak,$total,$secs,$app" | tee -a "$OUT"
  hdfs dfs -rm -r -skipTrash "$GEO/bench/usa_$run" > /dev/null 2>&1 || true
done
echo "== all done: $(date)"
