#!/bin/sh
# clear-heartbeats.sh [prefix ...]: after a run, forget the simulated
# devices' heartbeat state in the backend's Redis, so devices that stopped
# sending don't raise disconnect alerts for the next 24 h, into the next
# run's results (#9). Deletes each device's state, device:{<prefix>-dev-*},
# and its entry in the sweep's sorted set, device-heartbeats. Default
# prefixes: eval evalb, the ones run.sh sends as.
#
# Run it where the backend's Redis runs, from a backend checkout (BACKEND,
# default ../pulsesync-backend next to this repo): the local stack, or, for
# the GCP deployment, on the data VM, where the checkout is /opt/pulsesync:
#
#   gcloud compute scp --zone us-east1-b --project pulsesync-48c25 --tunnel-through-iap \
#     results/phase3-local/tools/clear-heartbeats.sh pulsesync-data:
#   gcloud compute ssh pulsesync-data --zone us-east1-b --project pulsesync-48c25 --tunnel-through-iap \
#     --command 'sudo BACKEND=/opt/pulsesync sh clear-heartbeats.sh'
#
# It logs in to Redis as pulsesync with REDIS_PASSWORD from the checkout's
# infra/.env, passed to redis-cli through its environment, never a command
# line, and works on whichever server is the primary.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
B=${BACKEND:-$here/../../../../pulsesync-backend}
[ -f "$B/infra/.env" ] || { echo "clear-heartbeats.sh: no $B/infra/.env; set BACKEND to the backend checkout" >&2; exit 1; }
[ $# -gt 0 ] || set -- eval evalb
for p in "$@"; do
  case $p in
  "" | *[!a-z0-9]*) echo "clear-heartbeats.sh: prefix \"$p\" must be lower-case letters and digits" >&2; exit 1 ;;
  esac
done
cd "$B"
# A data VM (#176) runs the data part's compose files; a local stack, the
# whole stack's.
if [ -f infra/compose.data-vm.yml ] && grep -q '^DATA_BIND_IP=.' infra/.env; then
  set -- -f infra/compose.data.yml -f infra/compose.data-vm.yml -- "$@"
else
  set -- -f infra/docker-compose.yml -- "$@"
fi
# The project infra/.env names, as the backend's make targets pass it.
project=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' infra/.env | tail -n 1 | tr -d "\"'\r")
files="-p ${project:-pulsesync}"
while [ "$1" != -- ]; do files="$files $1"; shift; done
shift
REDISCLI_AUTH=$(sed -n 's/^REDIS_PASSWORD=//p' infra/.env | tail -n 1 | tr -d "\"'\r")
export REDISCLI_AUTH
[ -n "$REDISCLI_AUTH" ] || { echo "clear-heartbeats.sh: REDIS_PASSWORD missing from infra/.env" >&2; exit 1; }
# cli SERVICE PORT ARGS...: redis-cli in that Redis server's container.
cli() {
  s=$1 port=$2
  shift 2
  # shellcheck disable=SC2086 # the compose file arguments
  docker compose $files exec -T -e REDISCLI_AUTH "$s" \
    redis-cli --tls --cacert /etc/redis/tls/ca.pem --user pulsesync -p "$port" "$@"
}
# Which server is the primary, from the first Sentinel that answers (the
# pulsesync user may ask a Sentinel, but not run ROLE on a server). Each
# Sentinel's certificate is for its own name only (pulsesync-backend
# #158), and since #176 each listens on its own port.
primary=
for sp in redis-sentinel-1:26379 redis-sentinel-2:26380 redis-sentinel-3:26381; do
  # shellcheck disable=SC2086 # the compose file arguments
  primary=$(docker compose $files exec -T -e REDISCLI_AUTH "${sp%:*}" \
    redis-cli --tls --cacert /etc/redis/tls/ca.pem --tls-expected-peer-name "${sp%:*}.pulsesync.internal" \
    -p "${sp#*:}" --user pulsesync sentinel get-master-addr-by-name pulsesync 2>/dev/null | head -n 1) || primary=
  [ -n "$primary" ] && break
done
case $primary in
redis.pulsesync.internal) s=redis port=6379 ;;
redis-replica.pulsesync.internal) s=redis-replica port=6380 ;;
*) echo "clear-heartbeats.sh: no Sentinel named the Redis primary (got \"$primary\")" >&2; exit 1 ;;
esac
for p in "$@"; do
  # SCAN, not KEYS, so a large keyspace doesn't block Redis.
  keys=$(cli "$s" "$port" --scan --pattern "device:{$p-dev-*}" | wc -l)
  cli "$s" "$port" --scan --pattern "device:{$p-dev-*}" | sed 's/^/DEL /' | cli "$s" "$port" >/dev/null
  members=$(cli "$s" "$port" ZRANGE device-heartbeats 0 -1 | grep -c "^$p-dev-" || true)
  cli "$s" "$port" ZRANGE device-heartbeats 0 -1 | grep "^$p-dev-" | sed 's/^/ZREM device-heartbeats /' |
    cli "$s" "$port" >/dev/null
  echo "$p: forgot $keys devices' state and $members sweep entries (on $s)"
done
