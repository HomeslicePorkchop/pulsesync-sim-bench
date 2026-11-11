#!/bin/bash
# run.sh N [token-file]: one 130 s run of N simulated devices at 1 Hz against
# the local backend stack, with a burst of 100 critical frames from 30 s in.
# Records every alert (from the alerts topic, and from the API's live feed
# through Kong when a Firebase ID token file is given), docker stats every
# 5 s, and Prometheus quantiles and rates over the run's steady part.
#
# Summaries go to results/phase3-local/<TAG>; frame logs and process logs to
# logs/phase3-local/<TAG> (gitignored). PROCS=2 splits the devices over two
# simulator processes (prefixes eval and evalb), since one tops out at about
# 2,700 frames/s. See ../README.md for setup.
set -euo pipefail
N=$1; TOKEN=${2:-}; PROCS=${PROCS:-1}; TAG=${TAG:-n$N}
case "$PROCS" in
1 | 2) ;;
*) echo "run.sh: PROCS must be 1 or 2 (only the eval and evalb prefixes are seeded)" >&2; exit 1 ;;
esac
E=$(cd "$(dirname "$0")" && pwd)
SIM=$(cd "$E/../../.." && pwd)
B=${BACKEND:-$SIM/../pulsesync-backend}
OUT=$E/../$TAG; RAW=$SIM/logs/phase3-local/$TAG
for d in "$OUT" "$RAW"; do
  if [ -d "$d" ] && [ -n "$(ls -A "$d")" ]; then
    echo "run.sh: $d already has results; move it away or pick another TAG" >&2
    exit 1
  fi
done
curl_() { curl -fsS -m 10 "$@"; }
q() { curl_ 'http://127.0.0.1:9090/api/v1/query' --data-urlencode "query=$1" ${2:+--data-urlencode "time=$2"}; }
# Any other load (another simulator still running) would skew the results.
# The rate covers the last 15 s (three scrapes), and the previous run's frames
# can still be in it, so wait up to 90 s for it to reach 0. An empty result
# (ingest not scraped yet, or a simulator started under 10 s ago) counts as 0.
current_rate() {
  q 'sum(rate(ingest_frames_accepted_total[15s]))' |
    python3 -c 'import json,sys; r=json.load(sys.stdin)["data"]["result"]; print(round(float(r[0]["value"][1])) if r else 0)'
}
waited=0
while :; do
  # A failed query stops the script (set -e), rather than skipping the check.
  other=$(current_rate)
  [ "$other" -gt 0 ] || break
  if [ $waited -ge 90 ]; then
    echo "run.sh: ingest is still accepting about $other frames/s after 90 s; stop other simulators first" >&2
    exit 1
  fi
  sleep 5; waited=$((waited + 5))
done
# Only the fleet key is read from infra/.env; the file isn't run, and the key
# isn't printed. A missing line leaves it empty, which the next line reports.
SIM_FLEET_API_KEY=$({ grep -m1 '^SIM_FLEET_API_KEY=' "$B/infra/.env" || true; } | cut -d= -f2- | tr -d '\r' | sed "s/^[\"']//; s/[\"']\$//")
: "${SIM_FLEET_API_KEY:?run.sh: SIM_FLEET_API_KEY missing from infra/.env}"
mkdir -p "$OUT" "$RAW"
DUR=130
args=(-out "$OUT/alerts.jsonl" -duration $((DUR+15))s)
[ -n "$TOKEN" ] && args+=(-token "$TOKEN" -wards eval-ward-01,eval-ward-02,eval-ward-03,eval-ward-04)
"$E/alertwatch/alertwatch" "${args[@]}" 2>"$RAW/alertwatch.log" &
AW=$!
SPS=()
# If the script stops early, don't leave the recorder, the stats loop or the
# simulators running.
trap 'kill $AW ${ST:-} ${SPS[@]+"${SPS[@]}"} 2>/dev/null || true' EXIT
sleep 2
(while kill -0 $AW 2>/dev/null; do docker stats --no-stream --format '{{json .}}' >>"$OUT/stats.jsonl"; sleep 5; done) &
ST=$!
start=$(date +%s)
PER=$((N / PROCS))
for i in $(seq 1 "$PROCS"); do
  pre=eval; [ "$i" -eq 2 ] && pre=evalb
  log=$RAW/frames.jsonl; [ "$i" -gt 1 ] && log=$RAW/frames-$i.jsonl
  PULSESYNC_API_KEY=$SIM_FLEET_API_KEY "$SIM/.venv/bin/pulsesync-sim" --devices "$PER" --rate 1 --device-prefix $pre \
    --duration $DUR --control-port $((8090 + i)) --frame-log "$log" --seed "$i" >"$RAW/sim-$i.log" 2>&1 &
  SPS+=($!)
done
# Command lines are recorded relative to the repo, so no local path is
# committed.
(sleep 60; ps -o pid,pcpu,etime,cmd -p "$(IFS=,; echo "${SPS[*]}")" | sed "s#$SIM/##g" >"$OUT/sim-cpu.txt") &
sleep 30
# The burst rotates through the first process's devices, one patient per
# frame, so no alert is suppressed as a repeat of an open condition.
curl_ -XPOST localhost:8091/burst -H 'Content-Type: application/json' -d '{"count": 100, "interval_s": 0.5}' >"$OUT/burst.json"
for p in "${SPS[@]}"; do wait "$p" || echo "sim exited $?"; done
end=$(date +%s)
echo "$start $end" >"$OUT/window"
# Each simulator's final counts, including how many critical frames it sent,
# labelled by process. A simulator that failed at startup logs none.
for f in "$RAW"/sim-*.log; do
  printf '%s %s\n' "$(basename "$f" .log)" "$({ grep -m1 'stopped:' "$f" || echo 'stopped: none'; } | sed 's/^.*stopped: //')"
done >"$OUT/sim-stopped.txt"
wait $AW || true
kill $ST 2>/dev/null || true
# Prometheus over the steady part of the run (from 20 s in to the end).
win=$((end - start - 20))
{
for qq in 0.5 0.95 0.99; do
  for h in ingest_produce_duration_seconds workers_consume_delay_seconds workers_detect_delay_seconds workers_batch_duration_seconds persist_batch_duration_seconds api_live_delay_seconds; do
    # Assigned first, so a failed query stops the script (set -e) instead
    # of writing invalid JSON.
    r=$(q "histogram_quantile($qq, sum by (le) (increase(${h}_bucket[${win}s])))" "$end")
    echo "{\"metric\":\"$h\",\"q\":$qq,\"r\":$r}"
  done
done
for c in ingest_frames_accepted_total persist_rows_inserted_total workers_frames_windowed_total workers_alerts_total workers_alerts_suppressed_total ingest_frames_rejected_total; do
  r=$(q "sum(increase(${c}[${win}s]))/${win}" "$end")
  echo "{\"metric\":\"$c\",\"rate\":$r}"
done
r=$(q "sum(increase(kong_http_requests_total{code=\"429\"}[${win}s]))" "$end")
echo "{\"metric\":\"kong_429\",\"rate\":$r}"
} >"$OUT/prom.jsonl"
echo "done $TAG: python3 $E/analyze.py $OUT"
