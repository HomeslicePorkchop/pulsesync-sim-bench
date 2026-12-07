#!/bin/sh
# setup-sim-vm.sh: set up the GCP deployment's sim VM (pulsesync-backend's
# make cloud-up creates it) to run run.sh against the deployment (#9). Run it
# from this repo's root, on your machine, logged in to gcloud as an account
# that can SSH to the VMs through IAP. Safe to re-run: it brings the VM up to
# this repo's HEAD.
#
# It never puts a credential for GitHub or for the deployment's admin on the
# VM, and never prints a secret:
# - pulsesync-schemas, a git dependency on the private backend repo, comes
#   from a copy of that repo made here (BACKEND, default ../pulsesync-backend
#   next to this repo), which the VM's git uses in place of GitHub
#   (url.insteadOf), so `uv sync --locked` installs the locked commit;
# - alertwatch is built here, for linux/amd64, and copied;
# - the fleet's API key, bench's Kafka password and the Kafka CA are piped
#   from the data VM straight into files on the sim VM, readable only by you
#   there (~/.pulsesync/);
# - ~/.pulsesync/cloud.env holds run.sh's settings for the deployment.
#
# Then, on the sim VM:
#   cd ~/pulsesync-sim-bench/results/phase3-local
#   set -a; . ~/.pulsesync/cloud.env; set +a
#   tools/run.sh 1000
set -eu
GCP_PROJECT=${GCP_PROJECT:-pulsesync-48c25}
GCP_ZONE=${GCP_ZONE:-us-east1-b}
SIM_VM=${SIM_VM:-pulsesync-sim}
DATA_VM=${DATA_VM:-pulsesync-data}
DATA_IP=${DATA_IP:-10.10.0.10}
LIVE_ORIGIN=${LIVE_ORIGIN:-https://$GCP_PROJECT.web.app}
# uv's version: pyproject.toml's [tool.uv] required-version.
UV_VERSION=0.13.13
die() { echo "setup-sim-vm.sh: $*" >&2; exit 1; }

root=$(git rev-parse --show-toplevel 2>/dev/null) || die "run it from this repo"
cd "$root"
[ -z "$(git status --porcelain)" ] || die "the worktree has uncommitted changes; the VM gets HEAD, so commit them first"
B=${BACKEND:-$root/../pulsesync-backend}
[ -d "$B/.git" ] || [ -f "$B/.git" ] || die "no backend checkout at $B; set BACKEND"
pin=$(sed -n 's/.*pulsesync-backend\.git?subdirectory=gen%2Fpython&rev=\([0-9a-f]\{40\}\).*/\1/p' uv.lock | head -n 1)
[ -n "$pin" ] || die "can't find pulsesync-schemas' commit in uv.lock"
git -C "$B" cat-file -e "$pin^{commit}" 2>/dev/null || die "$B doesn't have pulsesync-schemas' commit $pin; git fetch there"
command -v go >/dev/null || die "go is needed to build alertwatch"

g() { gcloud --project "$GCP_PROJECT" --quiet "$@"; }
ssh_vm() { vm=$1; shift; g compute ssh "$vm" --zone "$GCP_ZONE" --tunnel-through-iap --command "$*"; }
scp_to() { g compute scp --zone "$GCP_ZONE" --tunnel-through-iap "$2" "$1:$3"; }
lb_ip=$(g compute addresses describe pulsesync-lb-ip --global --format 'value(address)') ||
  die "no static IP pulsesync-lb-ip: run make cloud-up in pulsesync-backend first"
url=https://$lb_ip.sslip.io

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
trap 'rm -rf "$tmp"; exit 130' INT TERM HUP

echo "== Packing this repo at $(git rev-parse --short HEAD), the backend repo for pulsesync-schemas ($pin), and alertwatch"
git archive --format=tar.gz -o "$tmp/sim.tgz" HEAD
# A bare copy of the backend's history, local to this machine: no remote,
# so nothing of the original's configuration or credentials goes with it.
git clone -q --bare --no-local "$B" "$tmp/backend.git"
git -C "$tmp/backend.git" remote remove origin 2>/dev/null || true
tar -czf "$tmp/backend.tgz" -C "$tmp" backend.git
(cd results/phase3-local/tools && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o "$tmp/alertwatch" ./alertwatch)

echo "== Copying them to $SIM_VM"
for f in sim.tgz backend.tgz alertwatch; do scp_to "$SIM_VM" "$tmp/$f" "pulsesync-setup-$f"; done

echo "== Setting up $SIM_VM (git, uv $UV_VERSION, Python, the simulator)"
# One script, run on the VM: the values it needs are fixed or checked above
# (an IPv4, a version), so they're safe on its command line.
ssh_vm "$SIM_VM" "set -eu
sudo apt-get -o DPkg::Lock::Timeout=600 -qq update >/dev/null
sudo DEBIAN_FRONTEND=noninteractive apt-get -o DPkg::Lock::Timeout=600 -qq install -y git curl python3 ca-certificates >/dev/null
# The Kafka nodes' advertised names (pulsesync-backend #176), on the data VM.
for n in kafka-1 kafka-2 kafka-3; do
  grep -q \"[[:space:]]\$n\\\$\" /etc/hosts || echo \"$DATA_IP \$n\" | sudo tee -a /etc/hosts >/dev/null
done
# uv, checked against the release's own SHA-256.
if [ \"\$(\$HOME/.local/bin/uv --version 2>/dev/null | cut -d' ' -f2)\" != $UV_VERSION ]; then
  d=\$(mktemp -d)
  base=https://github.com/astral-sh/uv/releases/download/$UV_VERSION/uv-x86_64-unknown-linux-gnu.tar.gz
  curl -fsSL -o \$d/uv.tgz \$base && curl -fsSL -o \$d/uv.sha256 \$base.sha256
  (cd \$d && echo \"\$(cut -d' ' -f1 uv.sha256)  uv.tgz\" | sha256sum -c --quiet)
  mkdir -p \$HOME/.local/bin && tar -xzf \$d/uv.tgz -C \$d && install -m 755 \$d/uv-x86_64-unknown-linux-gnu/uv \$d/uv-x86_64-unknown-linux-gnu/uvx \$HOME/.local/bin/
  rm -rf \$d
fi
# The backend repo copy, which git uses in place of GitHub for pulsesync-schemas.
rm -rf \$HOME/.pulsesync-sim/backend.git && mkdir -p \$HOME/.pulsesync-sim
tar -xzf pulsesync-setup-backend.tgz -C \$HOME/.pulsesync-sim
git config --global url.\"file://\$HOME/.pulsesync-sim/backend.git\".insteadOf ssh://git@github.com/HomeslicePorkchop/pulsesync-backend.git
# This repo at the commit packed above: replaced, keeping logs/ and results.
mkdir -p \$HOME/pulsesync-sim-bench
tar -xzf pulsesync-setup-sim.tgz -C \$HOME/pulsesync-sim-bench
install -m 755 pulsesync-setup-alertwatch \$HOME/pulsesync-sim-bench/results/phase3-local/tools/alertwatch/alertwatch
rm -f pulsesync-setup-sim.tgz pulsesync-setup-backend.tgz pulsesync-setup-alertwatch
cd \$HOME/pulsesync-sim-bench && \$HOME/.local/bin/uv sync --locked --quiet
echo \"simulator: \$(.venv/bin/pulsesync-sim --help >/dev/null && echo ok)\""

echo "== Copying the fleet's key, bench's password and the Kafka CA from $DATA_VM, without displaying them"
# shellcheck disable=SC2016 # expanded on the VM
ssh_vm "$SIM_VM" 'umask 077; mkdir -p "$HOME/.pulsesync"'
# from_data FILE: the setting's value, or the CA, from the data VM, straight
# into ~/.pulsesync/FILE on the sim VM.
from_data() {
  ssh_vm "$DATA_VM" "$2" | ssh_vm "$SIM_VM" "umask 077; cat > \"\$HOME/.pulsesync/$1\"; test -s \"\$HOME/.pulsesync/$1\""
}
from_data fleet-key 'sudo sed -n "s/^SIM_FLEET_API_KEY=//p" /opt/pulsesync/infra/.env | tail -n 1 | tr -d "\n"' ||
  die "couldn't copy the fleet's key"
from_data bench-password 'sudo sed -n "s/^KAFKA_BENCH_PASSWORD=//p" /opt/pulsesync/infra/.env | tail -n 1 | tr -d "\n"' ||
  die "couldn't copy bench's password: is KAFKA_BENCH_PASSWORD set on the data VM (cloud-up sets it since pulsesync-backend #179)?"
from_data kafka-ca.pem 'cat /opt/pulsesync/infra/kafka-tls/ca.pem' || die "couldn't copy the Kafka CA"

echo "== Writing ~/.pulsesync/cloud.env on $SIM_VM"
ssh_vm "$SIM_VM" "umask 077; cat > \"\$HOME/.pulsesync/cloud.env\" <<EOF
# run.sh's settings for the GCP deployment, written by setup-sim-vm.sh.
PROM_URL=http://$DATA_IP:9090
INGEST_URL=$url/v1/telemetry
LIVE_URL=wss://$lb_ip.sslip.io/v1/live
LIVE_ORIGIN=$LIVE_ORIGIN
KAFKA_BROKERS=kafka-1:9094,kafka-2:9096,kafka-3:9097
KAFKA_TLS_CA_FILE=\$HOME/.pulsesync/kafka-ca.pem
KAFKA_SASL_PASSWORD_FILE=\$HOME/.pulsesync/bench-password
SIM_FLEET_API_KEY_FILE=\$HOME/.pulsesync/fleet-key
STATS=prometheus
EOF"

echo "Done. On $SIM_VM (gcloud compute ssh $SIM_VM --zone $GCP_ZONE --project $GCP_PROJECT --tunnel-through-iap):"
echo "  cd ~/pulsesync-sim-bench/results/phase3-local && set -a && . ~/.pulsesync/cloud.env && set +a && tools/run.sh 1000"
