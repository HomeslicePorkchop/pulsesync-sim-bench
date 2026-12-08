#!/bin/bash
# run.sh N [token-file]: one 130 s run of N simulated devices at 1 Hz against
# the local backend stack, with a burst of 100 critical frames from 30 s in.
# BURST_COUNT and BURST_INTERVAL (seconds, default 0.5) change the burst
# (#26); a longer burst lengthens the run, so it ends 20 s after the burst.
# Records every alert (from the alerts topic, and from the API's live feed
# through Kong when a Firebase ID token file is given), docker stats every
# 5 s, and Prometheus quantiles and rates over the run's steady part.
#
# Summaries go to results/phase3-local/<TAG>; frame logs and process logs to
# logs/phase3-local/<TAG> (gitignored). PROCS=2 splits the devices over two
# simulator processes (prefixes eval and evalb), since one tops out at about
# 2,700 frames/s. See ../README.md for setup.
#
# alertwatch logs in to Kafka as the read-only user bench, with
# KAFKA_BENCH_PASSWORD from the backend's infra/.env and its CA,
# infra/kafka-tls/ca.pem. To use other credentials, set KAFKA_SASL_USERNAME,
# KAFKA_SASL_PASSWORD (or KAFKA_SASL_PASSWORD_FILE), KAFKA_TLS_CA_FILE and
# KAFKA_BROKERS. LIVE_URL and LIVE_ORIGIN change the live feed's address
# and Origin.
#
# Where the stack is (#9): locally, the backend checkout's infra/.env gives
# its host ports (PROMETHEUS_HOST_PORT, KONG_PROXY_HOST_PORT and
# KAFKA_N_HOST_PORT), or compose's defaults. Elsewhere (the GCP sim VM, see
# ../README.md), set PROM_URL, INGEST_URL, LIVE_URL, KAFKA_BROKERS and
# KAFKA_TLS_CA_FILE, and give the fleet's key in a file,
# SIM_FLEET_API_KEY_FILE, and bench's password in KAFKA_SASL_PASSWORD_FILE;
# then no infra/.env is needed. STATS says how to record the services' CPU and
# memory: docker (docker stats on this machine, the default), prometheus (each
# service instance's process metrics, for a stack on other hosts) or none.
#
# SIM_RAMP (seconds) spreads the devices' first frames, and so their
# connections, over a ramp-up before the run's 130 s (#16): by default 30 s
# when a simulator has over 1,000 devices, else 0. Opening thousands at once
# times requests out for tens of seconds. The burst, the steady part and the
# Prometheus window all start after the ramp.
set -euo pipefail
N=$1; TOKEN=${2:-}; PROCS=${PROCS:-1}; TAG=${TAG:-n$N}
case "$PROCS" in
1 | 2) ;;
*) echo "run.sh: PROCS must be 1 or 2 (only the eval and evalb prefixes are seeded)" >&2; exit 1 ;;
esac
case "$N" in "" | *[!0-9]*) echo "run.sh: N must be a whole number of devices" >&2; exit 1 ;; esac
# Base 10: in bash arithmetic, a leading 0 would mean octal.
N=$((10#$N))
PER=$((N / PROCS))
RAMP=${SIM_RAMP:-$([ "$PER" -gt 1000 ] && echo 30 || echo 0)}
case "$RAMP" in "" | *[!0-9]*) echo "run.sh: SIM_RAMP must be a whole number of seconds" >&2; exit 1 ;; esac
RAMP=$((10#$RAMP))
# The burst rotates through the first simulator's devices, one critical frame
# per patient, so it can't have more frames than that simulator has devices:
# a second frame for a patient would be a repeat of its open condition, and
# its alert suppressed.
BURST_COUNT=${BURST_COUNT:-100}
BURST_INTERVAL=${BURST_INTERVAL:-0.5}
# At most six digits, so it can't overflow bash's arithmetic.
[[ $BURST_COUNT =~ ^[0-9]{1,6}$ ]] || { echo "run.sh: BURST_COUNT must be a whole number" >&2; exit 1; }
BURST_COUNT=$((10#$BURST_COUNT))
if [ "$BURST_COUNT" -lt 1 ] || [ "$BURST_COUNT" -gt "$PER" ]; then
  echo "run.sh: BURST_COUNT must be from 1 to the first simulator's $PER devices, one critical frame per patient" >&2
  exit 1
fi
# Written into the burst request's JSON as it is, so no leading zeros.
[[ $BURST_INTERVAL =~ ^(0|[1-9][0-9]{0,3})(\.[0-9]{1,3})?$ ]] ||
  { echo "run.sh: BURST_INTERVAL must be seconds, such as 0.5" >&2; exit 1; }
# The simulator's own limit (MAX_BURST_INTERVAL_S), checked here so the run
# doesn't fail at the burst, 30 s in.
awk -v i="$BURST_INTERVAL" 'BEGIN { exit !(i <= 3600) }' ||
  { echo "run.sh: BURST_INTERVAL must be at most 3600 s" >&2; exit 1; }
# The burst's length, in whole seconds rounded up.
BURST_S=$(awk -v n="$BURST_COUNT" -v i="$BURST_INTERVAL" 'BEGIN { s = n * i; printf "%d", (s == int(s)) ? s : int(s) + 1 }')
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
# Only the settings named are read from infra/.env; the file isn't run, and
# the values aren't printed. A missing line, or no file, gives an empty
# value.
envf=$B/infra/.env
env_setting() {
  [ -f "$envf" ] || return 0
  { grep -m1 "^$1=" "$envf" || true; } | cut -d= -f2- | tr -d '\r' | sed "s/^[\"']//; s/[\"']\$//"
}
# port SETTING DEFAULT: a host port as compose finds it: from the shell if
# it's set there, else the last line setting it in infra/.env (export, = or
# :, quotes and a trailing comment allowed), else compose's default.
port() {
  v=$(printenv "$1" || true)
  if [ -z "$v" ] && [ -f "$envf" ]; then
    v=$(tr -d '\r' <"$envf" | sed -nE "s/^[[:space:]]*(export[[:space:]]+)?$1[[:space:]]*[=:][[:space:]]*//p" | tail -n 1 |
      sed -E "s/^\"([^\"]*)\".*/\\1/;t;s/^'([^']*)'.*/\\1/;t;s/^#.*//;s/[[:space:]]#.*//;s/[[:space:]]+\$//")
  fi
  case $v in '' | *[!0-9]*) echo "$2" ;; *) echo "$v" ;; esac
}
PROM_URL=${PROM_URL:-http://127.0.0.1:$(port PROMETHEUS_HOST_PORT 9090)}
kong=$(port KONG_PROXY_HOST_PORT 8000)
INGEST_URL=${INGEST_URL:-http://localhost:$kong/v1/telemetry}
LIVE_URL=${LIVE_URL:-ws://localhost:$kong/v1/live}
KAFKA_BROKERS=${KAFKA_BROKERS:-localhost:$(port KAFKA_1_HOST_PORT 9094),localhost:$(port KAFKA_2_HOST_PORT 9096),localhost:$(port KAFKA_3_HOST_PORT 9097)}
export KAFKA_BROKERS
STATS=${STATS:-docker}
case "$STATS" in
docker | prometheus | none) ;;
*) echo "run.sh: STATS must be docker, prometheus or none" >&2; exit 1 ;;
esac
curl_() { curl -fsS -m 10 "$@"; }
q() { curl_ "$PROM_URL/api/v1/query" --data-urlencode "query=$1" ${2:+--data-urlencode "time=$2"}; }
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
# The fleet's key: from the file SIM_FLEET_API_KEY_FILE names (on a machine
# without the backend's infra/.env), else from infra/.env.
if [ -n "${SIM_FLEET_API_KEY_FILE:-}" ]; then
  SIM_FLEET_API_KEY=$(tr -d '\r\n' <"$SIM_FLEET_API_KEY_FILE")
else
  SIM_FLEET_API_KEY=$(env_setting SIM_FLEET_API_KEY)
fi
: "${SIM_FLEET_API_KEY:?run.sh: no fleet key: set SIM_FLEET_API_KEY_FILE, or SIM_FLEET_API_KEY in the backend infra/.env}"
# The Kafka password reaches alertwatch alone, through its environment,
# never its command line, where other processes could read it.
# infra/.env holds only bench's password, so another user needs its own.
kafka_pw=${KAFKA_SASL_PASSWORD:-}
if [ -z "$kafka_pw${KAFKA_SASL_PASSWORD_FILE:-}" ]; then
  if [ "${KAFKA_SASL_USERNAME:-bench}" != bench ]; then
    echo "run.sh: set KAFKA_SASL_PASSWORD or KAFKA_SASL_PASSWORD_FILE for Kafka user $KAFKA_SASL_USERNAME" >&2
    exit 1
  fi
  kafka_pw=$(env_setting KAFKA_BENCH_PASSWORD)
  : "${kafka_pw:?run.sh: KAFKA_BENCH_PASSWORD missing or empty in infra/.env, and no KAFKA_SASL_PASSWORD_FILE (see ../README.md)}"
fi
mkdir -p "$OUT" "$RAW"
# The burst starts 30 s after the ramp; the run lasts 130 s, or until 20 s
# after the burst, so its last alerts arrive within the recording.
DUR=$((RAMP + (30 + BURST_S + 20 > 130 ? 30 + BURST_S + 20 : 130)))
args=(-out "$OUT/alerts.jsonl" -duration $((DUR+15))s)
args+=(-live-url "$LIVE_URL")
[ -n "${LIVE_ORIGIN:-}" ] && args+=(-origin "$LIVE_ORIGIN")
[ -n "$TOKEN" ] && args+=(-token "$TOKEN" -wards eval-ward-01,eval-ward-02,eval-ward-03,eval-ward-04)
KAFKA_SASL_PASSWORD=$kafka_pw KAFKA_TLS_CA_FILE=${KAFKA_TLS_CA_FILE:-$B/infra/kafka-tls/ca.pem} \
  "$E/alertwatch/alertwatch" "${args[@]}" 2>"$RAW/alertwatch.log" &
AW=$!
SPS=()
# If the script stops early, don't leave the recorder, the stats loop or the
# simulators running.
trap 'kill $AW ${ST:-} ${SPS[@]+"${SPS[@]}"} 2>/dev/null || true' EXIT
# Start the load only once alertwatch is recording. It exits if it can't log
# in to Kafka (within 15 s) or reach the live feed.
for _ in $(seq 1 60); do
  grep -q 'recording$' "$RAW/alertwatch.log" && break
  kill -0 $AW 2>/dev/null || break
  sleep 0.5
done
if ! grep -q 'recording$' "$RAW/alertwatch.log"; then
  echo "run.sh: alertwatch isn't recording; from $RAW/alertwatch.log:" >&2
  tail -n 5 "$RAW/alertwatch.log" >&2
  exit 1
fi
# stats_prom writes each service instance's CPU (over the last 30 s) and
# resident memory, from Prometheus, in docker stats' format, which
# analyze.py reads: Name <job>-<instance>, CPUPerc, MemUsage. For a stack
# on other hosts, where docker stats here would see none of it. A failed
# query skips that sample.
stats_prom() {
  cpu=$(q 'rate(process_cpu_seconds_total{job=~"ingest|persist|workers|alerts|api"}[30s])') || return 0
  mem=$(q 'process_resident_memory_bytes{job=~"ingest|persist|workers|alerts|api"}') || return 0
  python3 -c '
import json, sys
cpu, mem = (json.loads(a)["data"]["result"] for a in sys.argv[1:3])
m = {(r["metric"]["job"], r["metric"]["instance"]): float(r["value"][1]) for r in mem}
for r in cpu:
    k = (r["metric"]["job"], r["metric"]["instance"])
    print(json.dumps({"Name": "%s-%s" % k, "CPUPerc": "%.2f%%" % (100 * float(r["value"][1])),
                      "MemUsage": "%.1fMiB / -" % (m.get(k, 0) / 2**20)}))
' "$cpu" "$mem"
}
: >"$OUT/stats.jsonl"
case "$STATS" in
docker) (while kill -0 $AW 2>/dev/null; do docker stats --no-stream --format '{{json .}}' >>"$OUT/stats.jsonl"; sleep 5; done) & ;;
prometheus) (while kill -0 $AW 2>/dev/null; do stats_prom >>"$OUT/stats.jsonl" || true; sleep 5; done) & ;;
none) (while kill -0 $AW 2>/dev/null; do sleep 5; done) & ;;
esac
ST=$!
# aw_running stops the run as soon as alertwatch has exited, which it only
# does early on an error, rather than running the rest of the load for
# nothing. The EXIT trap stops the simulators.
aw_running() {
  kill -0 $AW 2>/dev/null && return 0
  aw=0; wait $AW || aw=$?
  echo "run.sh: alertwatch stopped early (exit $aw), so the run is stopped; from $RAW/alertwatch.log:" >&2
  tail -n 5 "$RAW/alertwatch.log" >&2
  exit 1
}
# Each simulator keeps up to one connection per device open (its connection
# pool is sized to its devices), so its open files must allow that: over
# HTTPS to a remote load balancer, enough requests are in flight to use
# them, and a common default soft limit of 1,024 would make every request
# fail (#9). Raise the soft limit to the devices plus some headroom, if the
# hard limit allows.
need=$((PER + 512))
if [ "$(ulimit -Sn)" != unlimited ] && [ "$(ulimit -Sn)" -lt "$need" ]; then
  hard=$(ulimit -Hn)
  if [ "$hard" != unlimited ] && [ "$hard" -lt "$need" ]; then
    echo "run.sh: $PER devices per simulator need $need open files, but the hard limit is $hard; raise it (ulimit -Hn) or use more PROCS" >&2
    exit 1
  fi
  ulimit -n "$need"
fi
start=$(date +%s)
for i in $(seq 1 "$PROCS"); do
  pre=eval; [ "$i" -eq 2 ] && pre=evalb
  log=$RAW/frames.jsonl; [ "$i" -gt 1 ] && log=$RAW/frames-$i.jsonl
  PULSESYNC_API_KEY=$SIM_FLEET_API_KEY "$SIM/.venv/bin/pulsesync-sim" --url "$INGEST_URL" --devices "$PER" --rate 1 --device-prefix $pre \
    --duration $DUR --ramp "$RAMP" --control-port $((8090 + i)) --frame-log "$log" --seed "$i" >"$RAW/sim-$i.log" 2>&1 &
  SPS+=($!)
done
# Command lines are recorded relative to the repo, so no local path is
# committed.
# ps's %CPU is an average since the process started, so it's sampled 60 s
# after the ramp, to be mostly the steady part's.
(sleep $((60 + RAMP)); ps -o pid,pcpu,etime,cmd -p "$(IFS=,; echo "${SPS[*]}")" | sed "s#$SIM/##g" >"$OUT/sim-cpu.txt") &
for _ in $(seq 1 $((30 + RAMP))); do aw_running; sleep 1; done
# The burst rotates through the first process's devices, one patient per
# frame, so no alert is suppressed as a repeat of an open condition.
curl_ -XPOST localhost:8091/burst -H 'Content-Type: application/json' \
  -d "{\"count\": $BURST_COUNT, \"interval_s\": $BURST_INTERVAL}" >"$OUT/burst.json"
sims_running() { for p in "${SPS[@]}"; do kill -0 "$p" 2>/dev/null && return 0; done; return 1; }
while sims_running; do aw_running; sleep 1; done
for p in "${SPS[@]}"; do wait "$p" || echo "sim exited $?"; done
end=$(date +%s)
# The ramp-up, third, so analyze.py leaves it out of the steady part too.
echo "$start $end $RAMP" >"$OUT/window"
# Each simulator's final counts, including how many critical frames it sent,
# labelled by process. A simulator that failed at startup logs none.
for f in "$RAW"/sim-*.log; do
  printf '%s %s\n' "$(basename "$f" .log)" "$({ grep -m1 'stopped:' "$f" || echo 'stopped: none'; } | sed 's/^.*stopped: //')"
done >"$OUT/sim-stopped.txt"
# A failure while recording (e.g. lost access to the alerts topic) means the
# alerts are incomplete, so the run fails.
aw=0; wait $AW || aw=$?
kill $ST 2>/dev/null || true
if [ $aw -ne 0 ]; then
  echo "run.sh: alertwatch failed (exit $aw), so $OUT/alerts.jsonl is incomplete; from $RAW/alertwatch.log:" >&2
  tail -n 5 "$RAW/alertwatch.log" >&2
  exit 1
fi
# Prometheus over the steady part of the run (from 20 s after the ramp to
# the end).
win=$((end - start - 20 - RAMP))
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
# Alert receipts the API refused because the user was over its hourly cap
# (Experiment 1, #26): every receipt in each refused batch, so a batch the
# app sends again counts again. Above 0, some receipts may be missing.
r=$(q "sum(increase(api_alert_receipts_total{result=\"capped\"}[${win}s]))" "$end")
echo "{\"metric\":\"api_receipts_capped\",\"rate\":$r}"
} >"$OUT/prom.jsonl"
echo "done $TAG: python3 $E/analyze.py $OUT"
