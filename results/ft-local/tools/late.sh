#!/bin/bash
# late.sh RUN...: saves, for each run directory, the workers' late frames
# (too old to raise an alert, past WORKERS_ALERT_MAX_AGE) and their peak
# Kafka backlog over the run plus 30 s, from Prometheus (127.0.0.1:9090), to
# <run>/late.json. fault.sh doesn't record these; run this while the stack's
# Prometheus still has the run (7 days).
set -euo pipefail
q() {
  curl -fsS -m 10 'http://127.0.0.1:9090/api/v1/query' --data-urlencode "query=$1" --data-urlencode "time=$2" |
    python3 -c 'import json,sys; r=json.load(sys.stdin)["data"]["result"]; print(float(r[0]["value"][1]) if r else 0)'
}
for run in "$@"; do
  read -r start end <"$run/window"
  # Checked before any arithmetic: bash would evaluate other text in them.
  [[ $start =~ ^[0-9]+$ && $end =~ ^[0-9]+$ ]] || { echo "late.sh: bad window in $run" >&2; exit 1; }
  w=$((end - start + 30)); at=$((end + 30))
  late=$(q "sum(increase(workers_frames_late_total[${w}s]))" "$at")
  backlog=$(q "max_over_time(sum(workers_backlog_records)[${w}s:5s])" "$at")
  printf '{"frames_late": %s, "backlog_max": %s}\n' "$late" "$backlog" >"$run/late.json"
done
