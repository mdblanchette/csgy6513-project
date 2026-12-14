"""How many executors (and cores) a finished Spark app really got, read from its event log.

    python3 scripts/executors_used.py application_1788279331828_8997
prints: executors_used most_at_once cores_each   e.g.  "2 2 1"
The event-log folder is NYU Dataproc's; set SPARK_EVENT_DIR to override.
"""
import json, os, subprocess, sys

app = sys.argv[1]
folder = os.environ.get("SPARK_EVENT_DIR", "gs://nyu-dataproc-temp/spark-job-history")
p = subprocess.Popen(["hdfs", "dfs", "-cat", f"{folder}/{app}"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
live = peak = total = 0
cores = set()
for line in p.stdout:
    if "SparkListenerExecutor" not in line:
        continue
    e = json.loads(line)
    if e["Event"] == "SparkListenerExecutorAdded":
        live += 1; total += 1; peak = max(peak, live); cores.add(e["Executor Info"]["Total Cores"])
    elif e["Event"] == "SparkListenerExecutorRemoved":
        live -= 1
print(total, peak, "/".join(str(c) for c in sorted(cores)) or "?")
