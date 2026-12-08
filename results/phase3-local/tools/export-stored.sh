#!/bin/sh
# export-stored.sh START END [prefix ...]: prints, as CSV, the telemetry rows
# persist stored for the simulated devices between START and END (Unix
# seconds, as in a run's window file), so analyze.py can match each frame the
# simulators sent with its row and count the dropped ones (#24). Columns:
# device_id, seq, sent_at in microseconds since the epoch (TimescaleDB keeps
# microseconds; the backend truncates a frame's nanoseconds). Default
# prefixes: eval evalb, the ones run.sh sends as.
#
# Run it where the backend's TimescaleDB runs, from a backend checkout
# (BACKEND, default ../pulsesync-backend next to this repo): the local stack,
# or, for the GCP deployment, on the data VM, where the checkout is
# /opt/pulsesync. For a run whose results are in <run>, from this repo's
# root, check the window's two values are numbers before they go into the
# remote command (a root shell parses it), and keep the CSV only if the
# export succeeds:
#
#   run=results/phase3-local/<name>
#   read -r s e _ <"$run/window"
#   gcloud compute scp --zone us-east1-b --project pulsesync-48c25 --tunnel-through-iap \
#     results/phase3-local/tools/export-stored.sh pulsesync-data:
#   if expr "$s,$e" : '[0-9][0-9]*,[0-9][0-9]*$' >/dev/null; then
#     gcloud compute ssh pulsesync-data --zone us-east1-b --project pulsesync-48c25 --tunnel-through-iap \
#       --command "sudo BACKEND=/opt/pulsesync sh export-stored.sh $s $e" >stored.csv.tmp &&
#       mv stored.csv.tmp "$run/stored.csv"
#   else
#     echo "bad window in $run" >&2
#   fi
#
# Then run analyze.py on the run. The window file is on the machine that ran
# run.sh; for a run on the sim VM, copy it back first (or copy stored.csv to
# the sim VM and run analyze.py there).
#
# psql runs in a TimescaleDB node's container, as the backend's make targets
# do, with the password from the container's environment, in a read-only
# transaction, so the export can't change the database. (psql.sh asks for the
# primary, so the session itself can't be read-only.)
set -eu
usage() { echo "usage: export-stored.sh START END [prefix ...]" >&2; exit 2; }
[ $# -ge 2 ] || usage
start=$1 end=$2
shift 2
for t in "$start" "$end"; do
  case $t in
  "" | *[!0-9]*) echo "export-stored.sh: START and END must be Unix seconds (got \"$t\")" >&2; exit 2 ;;
  esac
done
[ "$start" -lt "$end" ] || { echo "export-stored.sh: START must be before END" >&2; exit 2; }
[ $# -gt 0 ] || set -- eval evalb
prefixes=
for p in "$@"; do
  case $p in
  "" | *[!a-z0-9]*) echo "export-stored.sh: prefix \"$p\" must be lower-case letters and digits" >&2; exit 2 ;;
  esac
  prefixes="$prefixes${prefixes:+,}$p"
done
here=$(cd "$(dirname "$0")" && pwd)
B=${BACKEND:-$here/../../../../pulsesync-backend}
[ -f "$B/infra/.env" ] || { echo "export-stored.sh: no $B/infra/.env; set BACKEND to the backend checkout" >&2; exit 1; }
cd "$B"
# A data VM (#176) runs the data part's compose files; a local stack, the
# whole stack's.
if [ -f infra/compose.data-vm.yml ] && grep -q '^DATA_BIND_IP=.' infra/.env; then
  files="-f infra/compose.data.yml -f infra/compose.data-vm.yml"
else
  files="-f infra/docker-compose.yml"
fi
project=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' infra/.env | tail -n 1 | tr -d "\"'\r")
# shellcheck disable=SC2086 # the compose file arguments
dc() { docker compose -p "${project:-pulsesync}" $files "$@"; }
# psql.sh connects to whichever node is the primary, so either running node
# will do.
node=$(dc ps --status running --format '{{.Service}}' timescaledb-1 timescaledb-2 2>/dev/null | head -n 1)
[ -n "$node" ] || { echo "export-stored.sh: no TimescaleDB node is running" >&2; exit 1; }
# The values reach psql as variables (-v), quoted by psql, never as SQL text.
dc exec -T "$node" \
  sh -c 'sh /etc/patroni/psql.sh -X -q -v ON_ERROR_STOP=1 -v start="$1" -v end="$2" -v prefixes="$3"' \
  sh "$start" "$end" "$prefixes" <<'SQL'
BEGIN READ ONLY;
COPY (
  SELECT device_id, seq, (extract(epoch FROM sent_at) * 1000000)::bigint
  FROM telemetry
  -- run.sh takes END, rounded down to the second, after the simulators
  -- exit, so frames sent in END's own second count too. Only the simulated
  -- devices' IDs, as seed-sim makes them: <prefix>-dev-<5 or more digits>.
  WHERE sent_at >= to_timestamp(:'start'::bigint) AND sent_at < to_timestamp(:'end'::bigint + 1)
    AND device_id ~ ('^(' || replace(:'prefixes', ',', '|') || ')-dev-[0-9]{5,}$')
) TO STDOUT WITH (FORMAT csv);
COMMIT;
SQL
