#!/bin/bash
# fault.sh COMPONENT N: one run of N simulated devices at 1 Hz against the
# local fault-tolerant backend stack (pulsesync-backend#141), stopping one
# instance of COMPONENT under load and keeping it stopped (fail-stop) while a
# burst of 100 critical frames, one every 0.5 s, spans the stop. Then it
# restarts the instance and waits until the stack has fully recovered, so the
# next run starts clean.
#
#   COMPONENT  none (a baseline), kafka (kafka-1), redis (the Redis primary,
#              asked of Sentinel), postgres (the Patroni leader), kong, or an
#              app service: ingest, persist, workers, alerts or api (one copy).
#
# Timeline, by the clock from the load's start: the burst starts at BURST_AT
# (30 s) and lasts 50 s; the instance stops at FAULT_AT (40 s), so critical
# frames arrive before, during and after the failover; the load lasts DUR
# (200 s). With COMPONENT=none there is no stop and DUR is 130 s, Phase 3's
# timeline, so the baselines compare with results/phase3-local directly.
#
# Like ../../phase3-local/tools/run.sh, which it extends: summaries go to
# results/ft-local/<TAG> (TAG defaults to <COMPONENT>-n<N>), frame and
# process logs to logs/ft-local/<TAG> (gitignored); PROCS=2 splits the
# devices over two simulators. It also records:
#   fault.json      what was stopped; when the stop was asked for and when
#                   docker stop returned (ns); when it was restarted and when
#                   the stack was whole and redundant again;
#   dispatched.txt  every alert ID the alert service's copies logged as
#                   dispatched during the run, one per line;
#   pushes.txt      every alert ID they logged a (dry-run) push for, one per
#                   push: with seed-follower.sql each alert has one recipient,
#                   so an ID twice is a duplicate push;
#   stored.json     how many of the run's frames TimescaleDB holds.
# The stack is pulsesync-backend's local stack (BACKEND, default the checkout
# next to this repo), as compose project COMPOSE_PROJECT_NAME (from the
# environment, else its infra/.env, as its Makefile resolves it), on the
# default host ports (Prometheus 9090, Kong 8000, Kafka 9094/9096/9097).
set -euo pipefail
COMPONENT=$1; N=$2; PROCS=${PROCS:-1}; TAG=${TAG:-$COMPONENT-n$N}
BURST_AT=${BURST_AT:-30}
case "$COMPONENT" in
none) DUR=${DUR:-130}; FAULT_AT= ;;
kafka | redis | postgres | kong | ingest | persist | workers | alerts | api)
  DUR=${DUR:-200}; FAULT_AT=${FAULT_AT:-40} ;;
*) echo "fault.sh: COMPONENT must be none, kafka, redis, postgres, kong, ingest, persist, workers, alerts or api" >&2; exit 1 ;;
esac
case "$PROCS" in
1 | 2) ;;
*) echo "fault.sh: PROCS must be 1 or 2 (only the eval and evalb prefixes are seeded)" >&2; exit 1 ;;
esac
for v in N DUR BURST_AT ${FAULT_AT:+FAULT_AT}; do
  [[ ${!v} =~ ^[0-9]+$ ]] || { echo "fault.sh: $v must be a whole number" >&2; exit 1; }
done
E=$(cd "$(dirname "$0")" && pwd)
SIM=$(cd "$E/../../.." && pwd)
B=${BACKEND:-$SIM/../pulsesync-backend}
OUT=$E/../$TAG; RAW=$SIM/logs/ft-local/$TAG
AW_BIN=$SIM/results/phase3-local/tools/alertwatch/alertwatch
[ -x "$AW_BIN" ] || { echo "fault.sh: build alertwatch first (see ../README.md)" >&2; exit 1; }
for d in "$OUT" "$RAW"; do
  if [ -d "$d" ] && [ -n "$(ls -A "$d")" ]; then
    echo "fault.sh: $d already has results; move it away or pick another TAG" >&2
    exit 1
  fi
done

# A setting from infra/.env, read as compose reads it (as the backend
# Makefile's env_setting does): `export`, `=` or `:`, spaces, quotes, a
# trailing comment; the last line wins. The file isn't run, and the values
# aren't printed.
env_setting() {
  { sed -nE "s/^[[:space:]]*(export[[:space:]]+)?$1[[:space:]]*[=:][[:space:]]*//p" "$B/infra/.env" 2>/dev/null || true; } |
    tail -n 1 | tr -d '\r' | sed -E "s/^\"([^\"]*)\".*/\1/;t;s/^'([^']*)'.*/\1/;t;s/[[:space:]]#.*//;s/[[:space:]]+$//"
}
# The project as compose and make up resolve it: the environment first.
PROJECT=${COMPOSE_PROJECT_NAME:-$(env_setting COMPOSE_PROJECT_NAME)}; PROJECT=${PROJECT:-pulsesync}
[[ $PROJECT =~ ^[a-z0-9][a-z0-9_-]*$ ]] || { echo "fault.sh: compose project \"$PROJECT\" isn't a valid name" >&2; exit 1; }
# The metrics and the load go to this machine's 127.0.0.1, so the containers
# stopped must be this machine's too, not a remote Docker's.
# docker context inspect resolves DOCKER_HOST, DOCKER_CONTEXT and the
# context chosen with `docker context use` alike.
endpoint=$(docker context inspect --format '{{.Endpoints.docker.Host}}' 2>/dev/null) || endpoint=
if [ -n "${DOCKER_HOST:-}" ] || case "$endpoint" in unix://* | npipe://*) false ;; *) true ;; esac; then
  echo "fault.sh: Docker points at ${DOCKER_HOST:-${endpoint:-an unknown endpoint}}, not this machine's; run against this machine's Docker" >&2
  exit 1
fi
dc() { docker compose -p "$PROJECT" -f "$B/infra/docker-compose.yml" "$@"; }
curl_() { curl -fsS -m 10 "$@"; }
q() { curl_ 'http://127.0.0.1:9090/api/v1/query' --data-urlencode "query=$1" ${2:+--data-urlencode "time=$2"}; }
now_ns() { date +%s%N; }
# Everything this script measures (Prometheus, Kong, Kafka on the default
# host ports) must be this project's, or it would stop a container of one
# stack while measuring another.
# compose prints it as "[9090/tcp -> 127.0.0.1:9090]".
if ! dc ps --format '{{.Publishers}}' prometheus 2>/dev/null | grep -q -- '-> 127\.0\.0\.1:9090\]'; then
  echo "fault.sh: project $PROJECT's Prometheus isn't on 127.0.0.1:9090; is $PROJECT the stack being measured?" >&2
  exit 1
fi

# The stack must be whole before a run: every container of the project
# running (stopped ones included in the check), and healthy where it has a
# healthcheck. Only the one-shot jobs may have exited.
ONE_SHOT=" kafka-init etcd-init migrate db-init "
stack_whole() {
  dc --profile app --profile init ps -a --format '{{.Service}} {{.State}} {{.Health}}' |
    awk -v oneshot="$ONE_SHOT" 'index(oneshot, " " $1 " ") { next }
      $2 != "running" || ($3 != "" && $3 != "healthy") { bad = 1; print "  " $0 } END { exit bad }'
}
if ! stack_whole >&2; then
  echo "fault.sh: the stack isn't whole (above); fix it, or let it recover, before a run" >&2
  exit 1
fi

# --- What to stop -------------------------------------------------------------
# The pulsesync Redis user may ask Sentinel and read INFO; its password
# reaches redis-cli only through the environment (REDISCLI_AUTH), never argv.
REDIS_PASSWORD=$(env_setting REDIS_PASSWORD)
redis_cli() { # SERVICE PORT NAME ARGS...: redis-cli in SERVICE as pulsesync
  local svc=$1 port=$2 name=$3; shift 3
  REDISCLI_AUTH=$REDIS_PASSWORD dc exec -T -e REDISCLI_AUTH "$svc" redis-cli --tls --cacert /etc/redis/tls/ca.pem \
    --tls-expected-peer-name "$name" -p "$port" --user pulsesync "$@" </dev/null
}
# redis_primary prints the Redis primary's service (redis or redis-replica),
# asking Sentinel as the services do; it fails on anything else.
redis_primary() {
  local host
  host=$(redis_cli redis-sentinel-1 26379 redis-sentinel-1.pulsesync.internal --raw sentinel get-master-addr-by-name pulsesync | head -n 1) || return 1
  case "$host" in
  redis.pulsesync.internal) echo redis ;;
  redis-replica.pulsesync.internal) echo redis-replica ;;
  *) echo "fault.sh: Sentinel names an unknown primary \"$host\"" >&2; return 1 ;;
  esac
}
patroni_list() {
  dc exec -T timescaledb-1 patronictl -c /etc/patroni/patroni.yml list </dev/null 2>/dev/null ||
    dc exec -T timescaledb-2 patronictl -c /etc/patroni/patroni.yml list </dev/null
}
# pg_leader prints the Patroni leader's service, and fails unless exactly one
# member is the running leader.
pg_leader() {
  local l
  l=$(patroni_list | awk -F'|' '$4 ~ /Leader/ && $5 ~ /running/ { gsub(/ /, "", $2); print $2 }') || return 1
  [[ $l =~ ^timescaledb-[12]$ ]] || { echo "fault.sh: Patroni has no single running leader (\"$l\")" >&2; return 1; }
  echo "$l"
}
# first_container SERVICE prints one running container of SERVICE.
first_container() {
  [ -n "$1" ] || return 1
  dc ps --status running --format '{{.Name}}' "$1" | sort | head -n 1
}
target_container() {
  local svc
  case "$COMPONENT" in
  kafka) svc=kafka-1 ;;
  redis) svc=$(redis_primary) || return 1 ;;
  postgres) svc=$(pg_leader) || return 1 ;;
  *) svc=$COMPONENT ;;
  esac
  first_container "$svc"
}

# --- Recovery -----------------------------------------------------------------
# recovered succeeds once the stopped instance is back and the component is
# redundant again: every container healthy, and for Kafka every partition in
# sync (a failed check is not success), for Redis a replica linked to the
# primary, for Patroni a streaming standby. For Kong and the services, it's
# their healthchecks: that they rejoined lb or their consumer group isn't
# checked.
recovered() {
  stack_whole >/dev/null || return 1
  case "$COMPONENT" in
  kafka)
    local out
    out=$(dc exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9095,kafka-2:9095,kafka-3:9095 \
      --command-config /etc/kafka/pulsesync/admin.properties --describe --under-replicated-partitions </dev/null 2>/dev/null) || return 1
    [ -z "$out" ] ;;
  redis)
    local p r rport
    p=$(redis_primary) || return 1
    if [ "$p" = redis ]; then r=redis-replica rport=6380; else r=redis rport=6379; fi
    redis_cli "$r" "$rport" "$r.pulsesync.internal" info replication 2>/dev/null | tr -d '\r' | grep -qx 'master_link_status:up' ;;
  postgres)
    patroni_list | grep -Eq '(Replica|Standby) .*\| streaming' ;;
  *) return 0 ;;
  esac
}

# --- Before the run -------------------------------------------------------------
# Any other load would skew the results: wait up to 3 minutes for ingest to
# go idle (the previous run's frames can still be in the 15 s rate) and for
# the workers' Kafka backlog to drain (a 5,000-device run leaves a large one).
prom_value() {
  q "$1" | python3 -c 'import json,sys; r=json.load(sys.stdin)["data"]["result"]; print(round(float(r[0]["value"][1])) if r else 0)'
}
waited=0
while :; do
  rate=$(prom_value 'sum(rate(ingest_frames_accepted_total[15s]))')
  # -1 when there's no backlog series (the workers aren't being scraped):
  # that isn't a drained backlog.
  backlog=$(prom_value 'sum(workers_backlog_records) or vector(-1)')
  # Backlog 0: no frame still to be consumed could recreate a device's state
  # after it's forgotten below.
  [ "$rate" -gt 0 ] || [ "$backlog" -ne 0 ] || break
  if [ $waited -ge 180 ]; then
    echo "fault.sh: after 3 minutes, ingest still accepts about $rate frames/s and the workers' backlog is $backlog; stop other simulators first" >&2
    exit 1
  fi
  sleep 5; waited=$((waited + 5))
done
# Forget the simulated devices' heartbeat state (as the backend's
# workerstest.ForgetDevices does, once the workers have caught up). A device
# an earlier run left silent stays flagged disconnected and raises a new
# alert every WORKERS_ALERT_RENOTIFY (5 min) for a day: thousands of extra
# alerts landing in some runs and not others. Each run's devices start
# afresh with their first frame.
forget_devices() {
  local p port all ids out bad
  p=$(redis_primary) || return 1
  if [ "$p" = redis ]; then port=6379; else port=6380; fi
  # A failed lookup is an error, not "nothing to forget".
  all=$(redis_cli "$p" "$port" "$p.pulsesync.internal" --raw zrange device-heartbeats 0 -1) || return 1
  # Every line must be a member; anything else (ERR, NOPERM, LOADING, ...) is
  # an error reply.
  # Here-strings, not pipes from printf: with pipefail, a grep that stops at
  # the first match would make a large reply's printf fail and hide it.
  bad=$(grep -vE '^$|^[A-Za-z0-9._:{}-]+$' <<<"$all" | head -n 1 || true)
  if [ -n "$bad" ]; then
    echo "fault.sh: reading device-heartbeats failed: $bad" >&2
    return 1
  fi
  ids=$(printf '%s\n' "$all" | grep -E '^evalb?-dev-[0-9]+$' || true)
  [ -n "$ids" ] || return 0
  # redis-cli exits 0 even when a command it reads from stdin fails, so its
  # replies are checked: with --raw, an error reply starts with ERR, NOPERM,
  # READONLY and the like, a success is a number.
  out=$(printf '%s\n' "$ids" | awk '{ print "DEL device:{" $0 "}"; print "ZREM device-heartbeats " $0 }' |
    REDISCLI_AUTH=$REDIS_PASSWORD dc exec -T -e REDISCLI_AUTH "$p" redis-cli --tls --cacert /etc/redis/tls/ca.pem \
      --tls-expected-peer-name "$p.pulsesync.internal" -p "$port" --user pulsesync --raw) || return 1
  # Two numeric replies per device: a connection dropped partway leaves fewer.
  if [ "$(printf '%s\n' "$out" | grep -c .)" -ne $((2 * $(printf '%s\n' "$ids" | wc -l))) ]; then
    echo "fault.sh: forgetting devices failed: $(printf '%s\n' "$out" | grep -c .) replies for $(printf '%s\n' "$ids" | wc -l) devices" >&2
    return 1
  fi
  bad=$(grep -vE '^[0-9]+$' <<<"$out" | head -n 1 || true)
  if [ -n "$bad" ]; then
    echo "fault.sh: forgetting devices failed: $bad" >&2
    return 1
  fi
  echo "fault.sh: forgot $(printf '%s\n' "$ids" | wc -l) simulated devices' heartbeat state" >&2
}
forget_devices || { echo "fault.sh: couldn't forget the simulated devices' state" >&2; exit 1; }
SIM_FLEET_API_KEY=$(env_setting SIM_FLEET_API_KEY)
: "${SIM_FLEET_API_KEY:?fault.sh: SIM_FLEET_API_KEY missing from infra/.env}"
kafka_pw=${KAFKA_SASL_PASSWORD:-}
if [ -z "$kafka_pw${KAFKA_SASL_PASSWORD_FILE:-}" ]; then
  kafka_pw=$(env_setting KAFKA_BENCH_PASSWORD)
  : "${kafka_pw:?fault.sh: KAFKA_BENCH_PASSWORD missing or empty in infra/.env (see ../../phase3-local/README.md)}"
fi
mkdir -p "$OUT" "$RAW"

# --- The run --------------------------------------------------------------------
# All three brokers, so stopping kafka-1 doesn't take the recorder's only
# bootstrap address.
KAFKA_BROKERS=${KAFKA_BROKERS:-localhost:9094,localhost:9096,localhost:9097}
KAFKA_BROKERS=$KAFKA_BROKERS KAFKA_SASL_PASSWORD=$kafka_pw KAFKA_TLS_CA_FILE=${KAFKA_TLS_CA_FILE:-$B/infra/kafka-tls/ca.pem} \
  "$AW_BIN" -out "$OUT/alerts.jsonl" -duration $((DUR + 15))s 2>"$RAW/alertwatch.log" &
AW=$!
SPS=() BG=()
STOPPED=
# If the script stops early, don't leave the recorder, the stats loop, the
# simulators or their children running, nor the instance stopped.
cleanup() {
  local p
  for p in ${BG[@]+"${BG[@]}"}; do pkill -P "$p" 2>/dev/null || true; done
  kill $AW ${BG[@]+"${BG[@]}"} ${SPS[@]+"${SPS[@]}"} 2>/dev/null || true
  if [ -n "$STOPPED" ] && ! docker start "$STOPPED" >/dev/null 2>&1; then
    echo "fault.sh: couldn't restart $STOPPED; start it before the next run" >&2
  fi
}
trap cleanup EXIT
for _ in $(seq 1 60); do
  grep -q 'recording$' "$RAW/alertwatch.log" && break
  kill -0 $AW 2>/dev/null || break
  sleep 0.5
done
if ! grep -q 'recording$' "$RAW/alertwatch.log"; then
  echo "fault.sh: alertwatch isn't recording; from $RAW/alertwatch.log:" >&2
  tail -n 5 "$RAW/alertwatch.log" >&2
  exit 1
fi
# docker stats for this project's containers only, every 5 s or so.
(while kill -0 $AW 2>/dev/null; do
  ids=$(dc ps -q)
  # With no container IDs, docker stats would report every container.
  # shellcheck disable=SC2086 # one argument per container ID
  [ -z "$ids" ] || docker stats --no-stream --format '{{json .}}' $ids >>"$OUT/stats.jsonl" 2>/dev/null || true
  sleep 5
done) &
BG+=($!)
aw_running() {
  kill -0 $AW 2>/dev/null && return 0
  aw=0; wait $AW || aw=$?
  echo "fault.sh: alertwatch stopped early (exit $aw), so the run is stopped; from $RAW/alertwatch.log:" >&2
  tail -n 5 "$RAW/alertwatch.log" >&2
  exit 1
}
start_ns=$(now_ns); start=$((start_ns / 1000000000)); start_iso=$(date -u -d "@$start" +%Y-%m-%dT%H:%M:%SZ)
PER=$((N / PROCS))
for i in $(seq 1 "$PROCS"); do
  pre=eval; [ "$i" -eq 2 ] && pre=evalb
  log=$RAW/frames.jsonl; [ "$i" -gt 1 ] && log=$RAW/frames-$i.jsonl
  PULSESYNC_API_KEY=$SIM_FLEET_API_KEY "$SIM/.venv/bin/pulsesync-sim" --devices "$PER" --rate 1 --device-prefix $pre \
    --duration "$DUR" --control-port $((8090 + i)) --frame-log "$log" --seed "$i" >"$RAW/sim-$i.log" 2>&1 &
  SPS+=($!)
done
(sleep 60; ps -o pid,pcpu,etime,cmd -p "$(IFS=,; echo "${SPS[*]}")" | sed "s#$SIM/##g" >"$OUT/sim-cpu.txt") &
BG+=($!)
sims_running() { for p in "${SPS[@]}"; do kill -0 "$p" 2>/dev/null && return 0; done; return 1; }
# The burst and the stop happen at their times by the clock, whatever else is
# slow (docker stop waits for the container's graceful shutdown).
elapsed() { echo $((($(now_ns) - start_ns) / 1000000000)); }
burst_done= container= stop_ns= stopped_ns=
while sims_running; do
  aw_running
  t=$(elapsed)
  if [ -z "$burst_done" ] && [ "$t" -ge "$BURST_AT" ]; then
    # The burst rotates through the first process's devices, one patient per
    # frame, so no alert is suppressed as a repeat of an open condition.
    curl_ -XPOST localhost:8091/burst -H 'Content-Type: application/json' -d '{"count": 100, "interval_s": 0.5}' >"$OUT/burst.json"
    burst_done=1
  fi
  if [ -n "$FAULT_AT" ] && [ -z "$container" ] && [ "$t" -ge "$FAULT_AT" ]; then
    container=$(target_container) || true
    [ -n "$container" ] || { echo "fault.sh: found no running $COMPONENT container to stop" >&2; exit 1; }
    stop_ns=$(now_ns)
    STOPPED=$container
    docker stop "$container" >/dev/null
    stopped_ns=$(now_ns)
    echo "fault.sh: stopped $container at $(((stop_ns - start_ns) / 1000000)) ms (docker stop took $(((stopped_ns - stop_ns) / 1000000)) ms)" >&2
  fi
  sleep 0.2
done
for p in "${SPS[@]}"; do wait "$p" || echo "sim exited $?"; done
end=$(date +%s)
echo "$start $end" >"$OUT/window"
for f in "$RAW"/sim-*.log; do
  printf '%s %s\n' "$(basename "$f" .log)" "$({ grep -m1 'stopped:' "$f" || echo 'stopped: none'; } | sed 's/^.*stopped: //')"
done >"$OUT/sim-stopped.txt"
aw=0; wait $AW || aw=$?
for p in "${BG[@]}"; do pkill -P "$p" 2>/dev/null || true; kill "$p" 2>/dev/null || true; done
if [ $aw -ne 0 ]; then
  echo "fault.sh: alertwatch failed (exit $aw), so $OUT/alerts.jsonl is incomplete; from $RAW/alertwatch.log:" >&2
  tail -n 5 "$RAW/alertwatch.log" >&2
  exit 1
fi

# --- After the run --------------------------------------------------------------
# What the alert service's copies logged during the run (the stopped copy's
# too: docker keeps a stopped container's logs): each alert ID dispatched,
# and each push (dry run), one line each. A line that isn't JSON is skipped,
# and counted on stderr.
alert_ids() { # MESSAGE: the alert IDs of every log line with that message
  local c
  for c in $(dc ps -a --format '{{.Name}}' alerts); do
    docker logs --since "$start_iso" "$c" 2>&1
  done | python3 -c '
import json, sys
msg, bad = sys.argv[1], 0
for l in sys.stdin:
    if "\"msg\":\"" + msg + "\"" not in l:
        continue
    try:
        print(json.loads(l)["alert_id"])
    except (ValueError, KeyError):
        bad += 1
if bad:
    print(f"fault.sh: {bad} unreadable \"{msg}\" lines skipped", file=sys.stderr)
' "$1" | sort
}
alert_ids "alert dispatched" >"$OUT/dispatched.txt"
alert_ids "push not sent (dry run)" >"$OUT/pushes.txt"

# How many of the run's frames TimescaleDB holds: the run's patients, over
# the span of its frames' sent_at. Compared with the accepted frames by
# analyze_fault.py.
read -r lo hi < <(python3 -c '
import glob, json, sys
ts = [json.loads(l)["sent_at_ns"] for fn in glob.glob(sys.argv[1] + "/frames*.jsonl") for l in open(fn)]
print(min(ts), max(ts))' "$RAW")
[[ $lo =~ ^[0-9]+$ && $hi =~ ^[0-9]+$ ]] || { echo "fault.sh: couldn't read the frame logs' span" >&2; exit 1; }
db_node=$(dc ps --status running --format '{{.Service}}' timescaledb-1 timescaledb-2 | head -n 1)
stored=$(dc exec -T "$db_node" sh /etc/patroni/psql.sh -At -c \
  "SELECT count(*) FROM telemetry WHERE (patient_id LIKE 'eval-%' OR patient_id LIKE 'evalb-%') AND sent_at BETWEEN to_timestamp($lo / 1e9) - interval '1 ms' AND to_timestamp($hi / 1e9) + interval '1 ms'" </dev/null | tail -n 1)
[[ $stored =~ ^[0-9]+$ ]] || { echo "fault.sh: couldn't count the stored frames" >&2; exit 1; }
printf '{"stored": %s, "from_ns": %s, "to_ns": %s}\n' "$stored" "$lo" "$hi" >"$OUT/stored.json"

# Prometheus over the steady part of the run, as run.sh records it.
win=$((end - start - 20))
{
for qq in 0.5 0.95 0.99; do
  for h in ingest_produce_duration_seconds workers_consume_delay_seconds workers_detect_delay_seconds workers_batch_duration_seconds persist_batch_duration_seconds api_live_delay_seconds; do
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

# Restart the instance and wait (up to 10 minutes) for the stack to be whole
# and redundant again, timing it from the restart (checked every 5 s, so the
# time is an upper bound to within 5 s).
restart_ns= recovered_ns=
if [ -n "$STOPPED" ]; then
  restart_ns=$(now_ns)
  docker start "$STOPPED" >/dev/null
  STOPPED=
  for _ in $(seq 1 120); do
    if recovered; then recovered_ns=$(now_ns); break; fi
    sleep 5
  done
  [ -n "$recovered_ns" ] || echo "fault.sh: the stack hadn't recovered 10 minutes after the restart; check it before the next run" >&2
fi
python3 - "$OUT/fault.json" "$COMPONENT" "${container:-}" "$start_ns" "${stop_ns:-}" "${stopped_ns:-}" "${restart_ns:-}" "${recovered_ns:-}" "${FAULT_AT:-}" "$BURST_AT" "$DUR" "$N" "$PROCS" <<'EOF'
import json, sys
out, comp, cont, start, stop, stopped, restart, rec, fault_at, burst_at, dur, n, procs = sys.argv[1:]
num = lambda s: int(s) if s else None
json.dump({"component": comp, "container": cont or None, "start_ns": num(start),
           "stopped_ns": num(stop), "stop_returned_ns": num(stopped), "restarted_ns": num(restart),
           "recovered_ns": num(rec), "fault_at_s": num(fault_at), "burst_at_s": num(burst_at), "duration_s": num(dur),
           "devices": num(n), "procs": num(procs)}, open(out, "w"), indent=1)
EOF
echo "done $TAG: python3 $E/analyze_fault.py $OUT"
