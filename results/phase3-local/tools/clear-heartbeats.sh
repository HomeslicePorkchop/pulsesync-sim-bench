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
files=
while [ "$1" != -- ]; do files="$files $1"; shift; done
shift
REDISCLI_AUTH=$(sed -n 's/^REDIS_PASSWORD=//p' infra/.env | tail -n 1)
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
primary=
for sp in redis:6379 redis-replica:6380; do
  if [ "$(cli "${sp%:*}" "${sp#*:}" ROLE 2>/dev/null | head -n 1)" = master ]; then
    primary=$sp
    break
  fi
done
[ -n "$primary" ] || { echo "clear-heartbeats.sh: found no Redis primary (redis or redis-replica)" >&2; exit 1; }
s=${primary%:*} port=${primary#*:}
for p in "$@"; do
  # SCAN, not KEYS, so a large keyspace doesn't block Redis.
  keys=$(cli "$s" "$port" --scan --pattern "device:{$p-dev-*}" | wc -l)
  cli "$s" "$port" --scan --pattern "device:{$p-dev-*}" | sed 's/^/DEL /' | cli "$s" "$port" >/dev/null
  members=$(cli "$s" "$port" ZRANGE device-heartbeats 0 -1 | grep -c "^$p-dev-" || true)
  cli "$s" "$port" ZRANGE device-heartbeats 0 -1 | grep "^$p-dev-" | sed 's/^/ZREM device-heartbeats /' |
    cli "$s" "$port" >/dev/null || true
  echo "$p: forgot $keys devices' state and $members sweep entries (on $s)"
done
