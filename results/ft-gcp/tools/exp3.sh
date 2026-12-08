#!/bin/bash
# exp3.sh TAG kill|vmstop|none: one run of Experiment 3 (#4) on the GCP deployment,
# from your machine (not the sim VM, which can't reach the app VMs): peak load
# from the sim VM, a burst of critical frames as probes, devices silenced,
# and, with kill, app-2's workers killed with SIGKILL mid-burst (half the
# workers: the deployment runs one copy per app VM). With vmstop, app-2 is
# powered off instead, at once, from inside (the kernel's sysrq "o": no
# shutdown, a fail-stop of a whole back-end server, pulsesync-backend#164):
# its Kong and every service copy go together, and the load balancer has to
# find out by its health check. See ../README.md.
#
# Timeline, aimed for from the burst's start (60 s into the run, after
# run.sh's 30 s ramp-up and 30 s steady state); each step is an IAP SSH call
# of about 3 s, so the steps land a few seconds late, and silence.json and
# kill.json record when they actually happened:
#   0 s    the burst: BURST frames, one every 0.05 s, one per patient, spread
#          over the topic's partitions (60 s for 1,200)
#   +5 s   20 devices silenced ("before the kill")
#   +20 s  kill (kill runs only): app-2's workers, with its restart policy off
#          until the run ends, so it stays down (fail-stop)
#   then   20 more devices silenced ("after the kill")
# Then the run ends (run.sh), app-2's workers are restored and must be
# healthy, the sim devices' heartbeats are cleared, and the run's stored rows
# are exported (../../phase3-local/tools/export-stored.sh, #24).
#
# Writes, in results/ft-gcp/<TAG> here: kill.json (what was killed and when,
# by app-2's clock, which like every GCP VM's follows Google's time servers),
# silence.json, rebalance.txt (the Kafka group coordinator's log lines for
# the workers group during the run), and the run's summary, summary.txt. The run's own files and
# frame logs stay on the sim VM, as for the other GCP runs; the summaries are
# made there.
set -euo pipefail
TAG=${1:?usage: exp3.sh TAG kill|none}
MODE=${2:?usage: exp3.sh TAG kill|vmstop|none}
case $MODE in kill | vmstop | none) ;; *) echo "exp3.sh: the mode must be kill, vmstop or none" >&2; exit 2 ;; esac
[[ $TAG =~ ^[a-z0-9][a-z0-9-]{0,40}$ ]] || { echo "exp3.sh: TAG must be lower-case letters, digits and -" >&2; exit 2; }
N=${N:-3000}
BURST=${BURST:-1200}
WORKERS=${WORKERS:-pulsesync-workers-1}
# These go into commands run on the VMs and into arithmetic, so they're
# checked first.
[[ $N =~ ^[0-9]{1,6}$ && $BURST =~ ^[0-9]{1,6}$ ]] || { echo "exp3.sh: N and BURST must be whole numbers" >&2; exit 2; }
[[ $WORKERS =~ ^[a-zA-Z0-9][a-zA-Z0-9_.-]*$ ]] || { echo "exp3.sh: WORKERS must be a container name" >&2; exit 2; }
G=(--project "${GCP_PROJECT:-pulsesync-48c25}" --zone "${GCP_ZONE:-us-east1-b}" --tunnel-through-iap)
E=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$E/../../.." && pwd)
OUT=$E/../$TAG
REMOTE=pulsesync-sim-bench/results/phase3-local
[ ! -e "$OUT" ] || { echo "exp3.sh: $OUT exists; pick another TAG" >&2; exit 1; }
# gcloud's errors (IAP, SSH) go to ssh.log, once the run's directory exists.
SSH_LOG=/dev/null
ssh_() { gcloud compute ssh "$1" "${G[@]}" --command "$2" 2>>"$SSH_LOG"; }

# The devices silenced: the first simulator's last 40, which the burst (its
# first BURST devices, in order) doesn't use.
group() { for i in $(seq "$1" "$2"); do printf '"eval-dev-%05d"%s' "$i" "$([ "$i" -lt "$2" ] && echo ,)"; done; }
PER=$((N / 2))
[ "$BURST" -le $((PER - 40)) ] || { echo "exp3.sh: BURST must leave 40 of the first simulator's $PER devices out" >&2; exit 1; }
A_LO=$((PER - 39)) A_HI=$((PER - 20)) B_LO=$((PER - 19)) B_HI=$PER

echo "== $TAG ($MODE): checking both app VMs' workers are healthy"
for vm in pulsesync-app-1 pulsesync-app-2; do
  h=$(ssh_ $vm "sudo docker inspect -f '{{.State.Health.Status}}' $WORKERS")
  [ "$h" = healthy ] || { echo "exp3.sh: $WORKERS on $vm is \"$h\"" >&2; exit 1; }
done
# A run left on the sim VM under this TAG would make the burst look started;
# the check must have reached the VM (its last line is ok).
x=$(ssh_ pulsesync-sim "ls -A $REMOTE/$TAG 2>/dev/null; echo ok" || true)
[ "$x" = ok ] || { echo "exp3.sh: the sim VM already has $REMOTE/$TAG, or couldn't be checked; pick another TAG" >&2; exit 1; }
# app-2's workers' restart policy, put back after the kill.
POLICY=$(ssh_ pulsesync-app-2 "sudo docker inspect -f '{{.HostConfig.RestartPolicy.Name}}' $WORKERS")
[[ $POLICY =~ ^[a-z-]+$ ]] || { echo "exp3.sh: can't read $WORKERS's restart policy on app-2" >&2; exit 1; }
# The load balancer must see both app VMs healthy before a run.
lbh=$(gcloud compute backend-services get-health pulsesync-kong --global --project "${GCP_PROJECT:-pulsesync-48c25}" \
  --format 'value(status.healthStatus[].healthState)' 2>/dev/null | tr ';' '\n' | grep -c '^HEALTHY$' || true)
[ "$lbh" = 2 ] || { echo "exp3.sh: the load balancer sees $lbh of 2 app VMs healthy" >&2; exit 1; }
mkdir -p "$OUT"
SSH_LOG=$OUT/ssh.log
log=$OUT/run.log
echo "== starting the run on the sim VM (log: $log)"
ssh_ pulsesync-sim "cd $REMOTE && set -a && . ~/.pulsesync/cloud.env && set +a && PROCS=2 BURST_COUNT=$BURST BURST_INTERVAL=0.05 TAG=$TAG tools/run.sh $N" >"$log" 2>&1 &
RUN=$!
# The restore runs whatever happens, so app-2's workers aren't left down; it
# fails loudly if they don't come back healthy.
restore() {
  # Only a VM the power-off was sent to is touched.
  if [ "$MODE" = vmstop ]; then [ -n "$powered_off" ] || return 0; restore_vm; return; fi
  [ "$MODE" = kill ] || return 0
  for _ in 1 2 3; do
    ssh_ pulsesync-app-2 "sudo docker update --restart=$POLICY $WORKERS >/dev/null && sudo docker start $WORKERS >/dev/null" && break
    sleep 5
  done
  for _ in $(seq 1 40); do
    [ "$(ssh_ pulsesync-app-2 "sudo docker inspect -f '{{.State.Health.Status}}' $WORKERS")" = healthy ] && return 0
    sleep 3
  done
  echo "exp3.sh: app-2's $WORKERS is NOT healthy again; restore it by hand: sudo docker update --restart=$POLICY $WORKERS && sudo docker start $WORKERS" >&2
  return 1
}
# app-2 powered off: bring it back, bring its stack up (its services restart
# only on failure, so not after a power-off), and wait until Kong and the
# workers are healthy and the load balancer sees both backends healthy. On
# GCP the sysrq power-off can hang the kernel part way instead (the VM stays
# RUNNING but is dead), so a VM still RUNNING is reset, a stopped one started.
restore_vm() {
  for _ in $(seq 1 24); do
    [ "$(gcloud compute instances describe pulsesync-app-2 "${G[@]:0:4}" --format 'value(status)' 2>>"$SSH_LOG")" = STOPPING ] || break
    sleep 5
  done
  if [ "$(gcloud compute instances describe pulsesync-app-2 "${G[@]:0:4}" --format 'value(status)' 2>>"$SSH_LOG")" = RUNNING ]; then
    gcloud compute instances reset pulsesync-app-2 "${G[@]:0:4}" --quiet 2>>"$SSH_LOG" || true
  else
    gcloud compute instances start pulsesync-app-2 "${G[@]:0:4}" --quiet 2>>"$SSH_LOG" || true
  fi
  for _ in $(seq 1 40); do ssh_ pulsesync-app-2 true && break; sleep 5; done
  ssh_ pulsesync-app-2 "cd /opt/pulsesync && sudo docker compose -p pulsesync -f infra/compose.app.yml -f infra/compose.app-vm.yml --profile app up -d >/dev/null 2>&1" || true
  for _ in $(seq 1 60); do
    if [ "$(ssh_ pulsesync-app-2 "sudo docker inspect -f '{{.State.Health.Status}}' $WORKERS")" = healthy ] &&
      [ "$(gcloud compute backend-services get-health pulsesync-kong --global --project "${GCP_PROJECT:-pulsesync-48c25}" \
        --format 'value(status.healthStatus[].healthState)' 2>>"$SSH_LOG" | tr ';' '\n' | grep -c '^HEALTHY$')" = 2 ]; then
      return 0
    fi
    sleep 5
  done
  echo "exp3.sh: app-2 is NOT back: check it (gcloud compute instances reset pulsesync-app-2 if RUNNING, else start, then its compose up)" >&2
  return 1
}
clear_heartbeats() {
  gcloud compute scp "${G[@]}" "$REPO/results/phase3-local/tools/clear-heartbeats.sh" pulsesync-data: 2>>"$SSH_LOG" &&
    ssh_ pulsesync-data 'sudo BACKEND=/opt/pulsesync sh clear-heartbeats.sh'
}
# On a failure: stop the load on the sim VM too (killing the local ssh
# doesn't), restore app-2's workers, and clear the heartbeats.
# shellcheck disable=SC2329 # run by the EXIT trap
on_fail() {
  kill "$RUN" 2>/dev/null || true
  ssh_ pulsesync-sim "pkill -f 'tools/[r]un.sh' ; pkill -f '[.]venv/bin/pulsesync-sim'" || true
  restore || true
  clear_heartbeats || true
}
trap on_fail EXIT

# Wait for the burst: run.sh writes burst.json when it starts it.
for _ in $(seq 1 120); do
  b=$(ssh_ pulsesync-sim "stat -c %Y $REMOTE/$TAG/burst.json 2>/dev/null" || true)
  # Checked before any arithmetic: bash would evaluate other text in it.
  [[ $b =~ ^[0-9]+$ ]] || b=''
  [ -n "$b" ] && break
  kill -0 "$RUN" 2>/dev/null || { echo "exp3.sh: run.sh stopped before the burst; see $log" >&2; exit 1; }
  sleep 3
done
[ -n "$b" ] || { echo "exp3.sh: the burst never started; see $log" >&2; exit 1; }
echo "== the burst started at $b"
silence() {  # silence LO HI: on the first simulator; prints when, by the sim VM's clock
  ssh_ pulsesync-sim "t=\$(date +%s%N); curl -fsS -m 5 -XPOST localhost:8091/silence -H 'Content-Type: application/json' -d '{\"devices\": [$(group "$1" "$2")]}' >/dev/null && echo \$t"
}
sleep_until() { local s=$(($1 - $(date +%s))); [ "$s" -le 0 ] || sleep "$s"; }

sleep_until $((b + 5))
sa=$(silence "$A_LO" "$A_HI")
killed='' target='' powered_off=''
# The baseline waits too, so its groups are silenced at the same points.
sleep_until $((b + 20))
if [ "$MODE" = kill ]; then
  # SIGKILL to the workers' process from the host: a crash, which the
  # container's restart policy (on-failure) would undo, so it's off until
  # the restore.
  # A pid of 0 (the container not running) would make kill -9 hit the
  # shell's own process group, so it's checked.
  r=$(ssh_ pulsesync-app-2 "sudo docker update --restart=no $WORKERS >/dev/null && pid=\$(sudo docker inspect -f '{{.State.Pid}}' $WORKERS) && [ \"\$pid\" -gt 1 ] && t=\$(date +%s%N) && sudo kill -9 \$pid && echo \$t \$pid")
  [[ $r =~ ^[0-9]+\ [0-9]+$ ]] || { echo "exp3.sh: the kill failed (got \"$r\")" >&2; exit 1; }
  killed=${r% *}
  target="$WORKERS on pulsesync-app-2 (pid ${r#* })"
  echo "== killed $target at $killed"
elif [ "$MODE" = vmstop ]; then
  # The power-off comes 1 s after the time is taken, in the background, so
  # the time gets back before the VM is gone. sleep's 1 s is good to a few
  # ms, so the power-off is at about t + 1 s.
  powered_off=1  # set first: the ssh may fail after the power-off has started
  r=$(ssh_ pulsesync-app-2 "t=\$(date +%s%N); sudo nohup sh -c 'sleep 1; echo o > /proc/sysrq-trigger' >/dev/null 2>&1 & echo \$t" || true)
  [[ $r =~ ^[0-9]+$ ]] || { echo "exp3.sh: the power-off failed (got \"$r\")" >&2; exit 1; }
  killed=$((r + 1000000000))
  target="pulsesync-app-2 (powered off: Kong and every service copy)"
  sleep 2
  echo "== powered off $target at $killed"
fi
sleep 1
sb=$(silence "$B_LO" "$B_HI")
[[ $sa =~ ^[0-9]+$ && $sb =~ ^[0-9]+$ ]] || { echo "exp3.sh: silencing failed" >&2; exit 1; }
python3 - "$OUT" "$sa" "$sb" "$A_LO" "$A_HI" "$B_LO" "$B_HI" "${killed:-}" "${target:-}" "$b" <<'EOF'
import json, sys
out, sa, sb, alo, ahi, blo, bhi, killed, target, burst = sys.argv[1:]
devs = lambda lo, hi: [f"eval-dev-{i:05d}" for i in range(int(lo), int(hi) + 1)]
# burst_s: when run.sh started the burst (burst.json's time, whole seconds).
json.dump({"burst_s": int(burst),
           "groups": [{"label": "before the kill", "silenced_ns": int(sa), "devices": devs(alo, ahi)},
                      {"label": "after the kill", "silenced_ns": int(sb), "devices": devs(blo, bhi)}]},
          open(f"{out}/silence.json", "w"), indent=1)
if killed:
    json.dump({"target": target, "killed_ns": int(killed),
               "signal": "power-off" if target.startswith("pulsesync-app-2 (") else "SIGKILL", "burst_s": int(burst)},
              open(f"{out}/kill.json", "w"), indent=1)
EOF

echo "== waiting for the run to end"
wait "$RUN" || { echo "exp3.sh: run.sh failed; see $log" >&2; exit 1; }
trap - EXIT
# A failed restore is reported at the end, after the heartbeats are cleared
# and the run's data saved.
rc=0
if [ "$MODE" = vmstop ]; then
  restore || rc=1
  echo "== app-2 restored: workers $(ssh_ pulsesync-app-2 "sudo docker inspect -f '{{.State.Health.Status}}' $WORKERS")"
elif [ "$MODE" = kill ]; then
  restore || rc=1
  echo "== app-2's workers restored: $(ssh_ pulsesync-app-2 "sudo docker inspect -f '{{.State.Health.Status}} restart={{.HostConfig.RestartPolicy.Name}}' $WORKERS")"
fi

echo "== clearing the sim devices' heartbeats"
sleep 10  # for the backlog to drain
clear_heartbeats

echo "== exporting the run's stored rows"
read -r s e _ < <(ssh_ pulsesync-sim "cat $REMOTE/$TAG/window")
[[ "$s,$e" =~ ^[0-9]+,[0-9]+$ ]] || { echo "exp3.sh: bad window \"$s $e\"" >&2; exit 1; }
# The workers group's rebalances during the run, from whichever broker
# coordinates the group: when it dropped the killed member, and when the
# group was stable again.
ssh_ pulsesync-data "for c in \$(sudo docker ps --format '{{.Names}}' | grep -E 'kafka-[0-9]+-[0-9]+\$'); do sudo docker logs --since $s --until $((e + 60)) \$c 2>&1 | grep -E '(Preparing to rebalance|Stabilized) group (workers|persist|alerts) '; done" >"$OUT/rebalance.txt" || true
gcloud compute scp "${G[@]}" "$REPO/results/phase3-local/tools/export-stored.sh" pulsesync-data: 2>>"$SSH_LOG"
ssh_ pulsesync-data "sudo BACKEND=/opt/pulsesync sh export-stored.sh $s $e" | gzip >"$OUT/stored.csv.gz"

echo "== summarizing on the sim VM"
gcloud compute scp "${G[@]}" "$OUT/stored.csv.gz" "$OUT/silence.json" "$OUT/rebalance.txt" ${killed:+"$OUT/kill.json"} "$E/analyze_exp3.py" pulsesync-sim:"$REMOTE/$TAG/" 2>>"$SSH_LOG"
ssh_ pulsesync-sim "cd pulsesync-sim-bench && d=results/phase3-local/$TAG && gunzip -f \$d/stored.csv.gz && .venv/bin/python -I \$d/analyze_exp3.py \$d logs/phase3-local/$TAG 2>&1; .venv/bin/python -I results/phase3-local/tools/analyze.py \$d 2>&1" >"$OUT/summary.txt" 2>&1 || true
rm -f "$OUT/stored.csv.gz"
for f in window burst.json sim-stopped.txt prom.jsonl; do
  gcloud compute scp "${G[@]}" "pulsesync-sim:$REMOTE/$TAG/$f" "$OUT/" 2>>"$SSH_LOG" || true
done
cat "$OUT/summary.txt"
exit $rc
