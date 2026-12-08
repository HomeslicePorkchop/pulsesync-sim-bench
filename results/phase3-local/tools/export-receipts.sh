#!/bin/sh
# export-receipts.sh START END: prints, as CSV, every alert the alert service
# dispatched between START and END + 60 s (Unix seconds, as in a run's window
# file), with its hops and each phone's receipt, so exp1.py can time the
# burst's alerts through to the phone (Experiment 1, #26). One row per
# receipt, or one with empty receipt columns for an alert no phone reported.
# Columns: alert_id; sent, ingested, consumed, detected and dispatched, in
# microseconds since the epoch (empty where the backend has no time);
# recipient, a number per staff member within this export (their user IDs
# stay in the database); received, the phone's clock, in microseconds; and
# delivery, foreground or background. The 60 s after END cover receipts for
# the burst's last alerts, and alerts dispatched just after the run.
#
# Only the simulated patients' alerts (eval and evalb, as seed-sim names
# them), and only timestamps leave the database: no patient, reading or user
# ID. exp1.py ignores the alerts that aren't the burst's.
#
# Run it where the backend's TimescaleDB runs, from a backend checkout
# (BACKEND, default ../pulsesync-backend next to this repo), as
# export-stored.sh is: the local stack, or, for the GCP deployment, on the
# data VM, where the checkout is /opt/pulsesync. Wait a minute after the run,
# so the phone has reported its receipts. From this repo's root:
#
#   run=results/phase3-local/<name>
#   read -r s e _ <"$run/window"
#   gcloud compute scp --zone us-east1-b --project pulsesync-48c25 --tunnel-through-iap \
#     results/phase3-local/tools/export-receipts.sh pulsesync-data:
#   if expr "$s,$e" : '[0-9][0-9]*,[0-9][0-9]*$' >/dev/null; then
#     gcloud compute ssh pulsesync-data --zone us-east1-b --project pulsesync-48c25 --tunnel-through-iap \
#       --command "sudo BACKEND=/opt/pulsesync sh export-receipts.sh $s $e" >receipts.csv.tmp &&
#       mv receipts.csv.tmp "$run/receipts.csv"
#   else
#     echo "bad window in $run" >&2
#   fi
#
# The window's values are checked before they go into the remote command,
# since a root shell parses it. The window file is on the machine that ran
# run.sh; for a run on the sim VM, copy it back first (or copy receipts.csv
# to the sim VM and run exp1.py there). It's self-contained, rather than sharing code
# with export-stored.sh, since each script is copied to the data VM alone.
#
# psql runs in a TimescaleDB node's container, as the backend's make targets
# do, with the password from the container's environment, in a read-only
# transaction, so the export can't change the database.
set -eu
usage() { echo "usage: export-receipts.sh START END" >&2; exit 2; }
[ $# -eq 2 ] || usage
start=$1 end=$2
for t in "$start" "$end"; do
  case $t in
  "" | *[!0-9]*) echo "export-receipts.sh: START and END must be Unix seconds (got \"$t\")" >&2; exit 2 ;;
  esac
done
[ "$start" -lt "$end" ] || { echo "export-receipts.sh: START must be before END" >&2; exit 2; }
here=$(cd "$(dirname "$0")" && pwd)
B=${BACKEND:-$here/../../../../pulsesync-backend}
[ -f "$B/infra/.env" ] || { echo "export-receipts.sh: no $B/infra/.env; set BACKEND to the backend checkout" >&2; exit 1; }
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
[ -n "$node" ] || { echo "export-receipts.sh: no TimescaleDB node is running" >&2; exit 1; }
# The values reach psql as variables (-v), quoted by psql, never as SQL text.
dc exec -T "$node" \
  sh -c 'sh /etc/patroni/psql.sh -X -q -v ON_ERROR_STOP=1 -v start="$1" -v end="$2"' \
  sh "$start" "$end" <<'SQL'
BEGIN READ ONLY;
COPY (
  SELECT h.alert_id,
    (extract(epoch FROM h.sent_at) * 1000000)::bigint,
    (extract(epoch FROM h.ingested_at) * 1000000)::bigint,
    (extract(epoch FROM h.consumed_at) * 1000000)::bigint,
    (extract(epoch FROM h.detected_at) * 1000000)::bigint,
    (extract(epoch FROM h.dispatched_at) * 1000000)::bigint,
    CASE WHEN r.user_id IS NOT NULL THEN dense_rank() OVER (ORDER BY r.user_id) END,
    (extract(epoch FROM r.received_at) * 1000000)::bigint,
    r.delivery
  FROM alert_hops h LEFT JOIN alert_receipts r USING (alert_id)
  WHERE h.dispatched_at >= to_timestamp(:'start'::bigint)
    AND h.dispatched_at < to_timestamp(:'end'::bigint + 60)
    -- The simulated patients' alerts only: <prefix>-pat-<5 or more digits>.
    AND EXISTS (SELECT 1 FROM alerts a WHERE a.alert_id = h.alert_id
      AND a.patient_id ~ '^(eval|evalb)-pat-[0-9]{5,}$')
) TO STDOUT WITH (FORMAT csv);
COMMIT;
SQL
