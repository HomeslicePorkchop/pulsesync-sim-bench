"""analyze_exp3.py RESULTS_DIR [RAW_DIR]: Experiment 3 (#4) on the GCP
deployment, one run of tools/exp3.sh: half the workers (app-2's copy) killed
with SIGKILL at peak load, and devices silenced.

Reports, against the experiment's targets:

- Recovery (target 3 s), as a bracket: no earlier than the group coordinator
  logging the group stable again (below; the survivor gets its assignment
  and fetches after that), and no later than every partition's first probe
  consumed after the kill, backlog included. The probes are the burst's
  critical frames, spread over many devices, so over every partition: a
  frame's partition is the one ingest's Kafka client puts it on (Kafka's
  murmur2 of the device ID, as franz-go does), and its alert says when the
  workers consumed it. A partition's recovery is its first consumption after
  the kill, of any probe (a republished alert's too: the killed copy's
  uncommitted batch is delivered again once its partitions are reassigned).
  The surviving copy's partitions go on being consumed, so theirs comes
  within about one probe interval (about 0.6 s per partition at 20 probes a
  second, though the spacing is random and gaps of 4 s occur); the killed
  copy's wait for the group to rebalance, and their probes wait in Kafka
  meanwhile, so theirs marks when they were picked up again.
- Loss: the burst's critical frames ingest accepted that raised no alert, and
  alerts published more than once. (Stored frames are counted by
  ../phase3-local/tools/analyze.py with stored.csv, #24.)
- Detection (target 10 s): for each silenced device, the time from its last
  accepted frame to its disconnect alert's detection, and from the silence
  request. Devices silenced before the kill and after it are reported apart,
  with when each group was silenced.
- False disconnects: disconnect alerts for devices the backend had heard
  from more recently. A device whose requests time out at the client sends
  nothing the backend accepts, so it's rightly found silent, and isn't
  counted.
- The rebalance, from the Kafka group coordinator's log (rebalance.txt): when
  it dropped the killed member, and when it logged the group stable again
  (the end of the join phase; the assignment follows).

RESULTS_DIR holds run.sh's files plus exp3.sh's kill.json, silence.json and
rebalance.txt;
RAW_DIR the frame logs (default logs/phase3-local/<run>, where run.sh writes
them).
"""

import collections
import datetime
import glob
import json
import os
import sys

PARTITIONS = 12
MS = 1_000_000
RECOVERY_TARGET_S = 3
DETECT_TARGET_S = 10
MATCH_S = 60  # a silenced device's disconnect alert must come within this of the silence


def murmur2(b):
    """Kafka's murmur2 (and franz-go's), as a uint32."""
    m, r = 0x5BD1E995, 24
    h = (0x9747B28C ^ len(b)) & 0xFFFFFFFF
    i = 0
    while len(b) - i >= 4:
        k = b[i] | b[i + 1] << 8 | b[i + 2] << 16 | b[i + 3] << 24
        i += 4
        k = (k * m) & 0xFFFFFFFF
        k ^= k >> r
        k = (k * m) & 0xFFFFFFFF
        h = (h * m) & 0xFFFFFFFF
        h ^= k
    rest = len(b) - i
    if rest == 3:
        h ^= b[i + 2] << 16
    if rest >= 2:
        h ^= b[i + 1] << 8
    if rest >= 1:
        h ^= b[i]
        h = (h * m) & 0xFFFFFFFF
    h ^= h >> 13
    h = (h * m) & 0xFFFFFFFF
    h ^= h >> 15
    return h


def partition(device_id, n=PARTITIONS):
    return (murmur2(device_id.encode()) & 0x7FFFFFFF) % n


def pct(xs, p):
    if not xs:
        return float("nan")
    xs = sorted(xs)
    k = (len(xs) - 1) * p
    f = int(k)
    c = min(f + 1, len(xs) - 1)
    return xs[f] + (xs[c] - xs[f]) * (k - f)


def spread(xs, unit="s"):
    if not xs:
        return "none"
    return (f"n={len(xs)} min {min(xs):.2f} p50 {pct(xs, .5):.2f} p99 {pct(xs, .99):.2f} "
            f"max {max(xs):.2f} {unit}")


def broker_events(path, group="workers"):
    """A consumer group's coordinator events, as (UTC ns, line), from the
    brokers' log lines ("[2026-12-08 02:39:43,975] INFO ...")."""
    out = []
    if not os.path.exists(path):
        return out
    for l in open(path):
        if f"group {group} " not in l or not l.startswith("["):
            continue
        t = datetime.datetime.strptime(l[1:24], "%Y-%m-%d %H:%M:%S,%f").replace(tzinfo=datetime.timezone.utc)
        out.append((int(t.timestamp()) * 1_000_000_000 + t.microsecond * 1000, l.strip()))
    return sorted(out)


def load(d, raw):
    frames = [json.loads(l) for fn in sorted(glob.glob(f"{raw}/frames*.jsonl")) for l in open(fn)]
    alerts, every, repeats, seen = [], [], collections.Counter(), set()
    for l in open(f"{d}/alerts.jsonl"):
        a = json.loads(l)
        if a.get("source") != "kafka":
            continue
        every.append(a)  # each consumption, repeats included
        if a["alert_id"] in seen:
            repeats[a["alert_id"]] += 1
            continue
        seen.add(a["alert_id"])
        alerts.append(a)
    opt = lambda name: json.load(open(f"{d}/{name}")) if os.path.exists(f"{d}/{name}") else None
    return frames, alerts, every, repeats, opt("kill.json"), opt("silence.json")


def main():
    d = os.path.abspath(sys.argv[1])
    repo = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..")
    raw = sys.argv[2] if len(sys.argv) > 2 else os.path.join(repo, "logs", "phase3-local", os.path.basename(d))
    if not glob.glob(f"{raw}/frames*.jsonl"):
        sys.exit(f"analyze_exp3.py: no frame logs in {raw}")
    frames, alerts, every, repeats, kill, silence = load(d, raw)
    print(f"{os.path.basename(d)}: Experiment 3, {len(frames)} frames, {len(alerts)} alerts on the alerts topic"
          + (f"; {kill['target']} killed ({kill.get('signal', 'SIGKILL')})" if kill else "; nothing killed (baseline)"))

    # The burst: one alert per critical frame, the earliest detected of an
    # instant rule's (as analyze.py chooses them).
    crit = {(f["patient_id"], f["sent_at_ns"]): f for f in frames if f.get("critical")}
    by_frame = collections.defaultdict(list)
    for a in alerts:
        if (a["patient_id"], a["sent_ns"]) in crit and not a.get("window_s"):
            by_frame[(a["patient_id"], a["sent_ns"])].append(a)
    burst = {k: min(rs, key=lambda r: r["detected_ns"] or float("inf")) for k, rs in by_frame.items()}
    accepted = [k for k, f in crit.items() if f["status"] == 202]
    lost = [k for k in accepted if k not in burst]
    print(f"  burst: {len(crit)} critical frames, {len(accepted)} accepted, {len(burst)} raised their alert; "
          f"lost {len(lost)}")
    dup = sum(repeats.values())
    print(f"  alerts published more than once: {len(repeats)} ({dup} repeats)")

    if kill:
        k_ns = kill["killed_ns"]
        resumed = {}
        for a in every:
            f = crit.get((a["patient_id"], a["sent_ns"]))
            if f is None or a.get("window_s") or not a.get("consumed_ns") or a["consumed_ns"] <= k_ns:
                continue
            p = partition(f["device_id"])
            if p not in resumed or a["consumed_ns"] < resumed[p][0]:
                resumed[p] = (a["consumed_ns"], a["sent_ns"])
        rec = {p: (c - k_ns) / 1e9 for p, (c, _) in resumed.items()}
        worst = max(rec.values()) if rec else float("nan")
        # Partitions seen stopped: the first probe consumed after the kill had
        # waited in Kafka (over 0.5 s from sent to consumed). A stopped
        # partition with no probe sent while it waited isn't seen, so this
        # list can be short; the recovery figure doesn't depend on it.
        stalled = sorted(p for p, (c, sent) in resumed.items() if c - sent > 5e8)
        # The figure is an upper bound, within each partition's probe spacing
        # around the kill: the longest gap between two of its probes sent
        # from 5 s before to 5 s after.
        sends = collections.defaultdict(list)
        for (pid, sent), f in crit.items():
            if k_ns - 5e9 <= sent <= k_ns + 5e9:
                sends[partition(f["device_id"])].append(sent)
        gap = max((max(b - a for a, b in zip(sorted(v), sorted(v)[1:])) for v in sends.values() if len(v) > 1),
                  default=float("nan")) / 1e9
        # Not judged against the target: it includes draining the backlog the
        # stopped partitions built up, and the probes' spacing. The
        # rebalance below is when the partitions were reassigned.
        print(f"  probes: every partition had a probe consumed within {worst:.2f} s of the kill, backlog "
              f"included; {len(rec)} of {PARTITIONS} partitions had one consumed after the kill, and a "
              f"partition's probes were up to {gap:.2f} s apart")
        print("    per partition, s after the kill: "
              + ", ".join(f"p{p} {rec[p]:.2f}" for p in sorted(rec)))
        print(f"    partitions seen stopped (their first probe after the kill had waited over 0.5 s in Kafka): {stalled or 'none'}")
        if len(rec) < PARTITIONS:
            print(f"analyze_exp3.py: {PARTITIONS - len(rec)} partitions had no probe after the kill, so the "
                  "recovery can't be told for them; check the burst spanned the kill", file=sys.stderr)
        stable = None
        for grp in ("workers", "persist", "alerts"):
            ev = broker_events(f"{d}/rebalance.txt", grp)
            g_drop = next((t for t, l in ev if t >= k_ns and "heartbeat expiration" in l), None)
            g_stable = next((t for t, l in ev if g_drop and t >= g_drop and f"Stabilized group {grp} " in l), None)
            if grp == "workers":
                stable = g_stable
            if g_drop and g_stable:
                print(f"  rebalance of {grp} (the group coordinator's log): the killed member dropped "
                      f"{(g_drop - k_ns) / 1e9:.2f} s after the kill, the group logged stable again "
                      f"{(g_stable - k_ns) / 1e9:.2f} s after it")
            elif grp == "workers":
                print("  rebalance: not in rebalance.txt")
        first_stopped = min((resumed[p][0] for p in stalled), default=None)
        lo = (stable - k_ns) / 1e9 if stable else None
        print(f"  recovery (target {RECOVERY_TARGET_S} s): no earlier than "
              + (f"{lo:.2f} s (the group stable again)" if lo is not None else "the rebalance (not in rebalance.txt)")
              + (f"; a stopped partition consumed again at {(first_stopped - k_ns) / 1e9:.2f} s" if first_stopped else "")
              + f"; every partition by {worst:.2f} s at the latest, backlog and probe spacing included")
        # Requests that failed around the kill: with a whole app VM gone, those
        # the load balancer still sent there until its health check noticed.
        failed = sorted(((f["sent_at_ns"], f["status"]) for f in frames
                         if f["status"] != 202 and k_ns - 1e9 <= f["sent_at_ns"] <= k_ns + 60e9), key=lambda x: x[0])
        if failed:
            codes = collections.Counter(str(c) for _, c in failed)
            print(f"  requests failed from 1 s before to 60 s after the kill: {len(failed)} "
                  f"({', '.join(f'{c} {n}' for c, n in sorted(codes.items()))}), sent from "
                  f"{(failed[0][0] - k_ns) / 1e9:+.2f} s to {(failed[-1][0] - k_ns) / 1e9:+.2f} s")
        else:
            print("  requests failed from 1 s before to 60 s after the kill: 0")
        # How late the alerts sent around the kill were.
        near = [(a["consumed_ns"] - sent) / 1e9 for (pid, sent), a in burst.items()
                if a.get("consumed_ns") and k_ns - 5e9 <= sent <= k_ns + 15e9]
        print(f"  alerts for frames sent from 5 s before to 15 s after the kill, sent -> consumed: {spread(near)}")

    # Disconnect detection, for the devices silenced on purpose.
    last_ok = {}  # each device's last accepted frame
    accepted_at = collections.defaultdict(list)  # each accepted frame: (sent, when ingest had it: sent + round trip)
    for f in frames:
        if f["status"] == 202:
            last_ok[f["device_id"]] = max(last_ok.get(f["device_id"], 0), f["sent_at_ns"])
            accepted_at[f["device_id"]].append((f["sent_at_ns"], f["sent_at_ns"] + int((f.get("rtt_ms") or 0) * MS)))
    disc = [a for a in alerts if str(a.get("metric", "")).lower() == "device_connection"]
    by_patient = collections.defaultdict(list)
    for a in disc:
        by_patient[a["patient_id"]].append(a)
    silenced = set()
    if silence:
        for g in silence["groups"]:
            silenced |= set(g["devices"])
            det, det_req, missing = [], [], 0
            for dev in g["devices"]:
                pid = dev.replace("-dev-", "-pat-")
                rs = [a for a in by_patient.get(pid, []) if a["detected_ns"]
                      and g["silenced_ns"] <= a["detected_ns"] <= g["silenced_ns"] + MATCH_S * 1e9]
                if not rs:
                    missing += 1
                    continue
                a = min(rs, key=lambda r: r["detected_ns"])
                if dev not in last_ok:  # never had a frame accepted
                    missing += 1
                    continue
                det.append((a["detected_ns"] - last_ok[dev]) / 1e9)
                det_req.append((a["detected_ns"] - g["silenced_ns"]) / 1e9)
            worst = max(det) if det else float("nan")
            when = (f", silenced {(g['silenced_ns'] - kill['killed_ns']) / 1e9:+.2f} s from the kill" if kill
                    else (f", silenced {g['silenced_ns'] / 1e9 - silence['burst_s']:+.1f} s from the burst"
                          if "burst_s" in silence else ""))
            print(f"  detection, {g['label']} ({len(g['devices'])} devices{when}): last accepted frame -> detected "
                  f"{spread(det)}; silence request -> detected {spread(det_req)}; not detected {missing} "
                  f"(target {DETECT_TARGET_S} s: {'met' if det and worst <= DETECT_TARGET_S and not missing else 'not met'})")
    # A false disconnect: ingest had accepted a newer frame from the device
    # than the one the alert cites, at least a second before the alert (the
    # sweep's own slack for frames in flight).
    def newer(a):
        dev = a["patient_id"].replace("-pat-", "-dev-")
        return any(sent > a["sent_ns"] and had <= a["detected_ns"] - 1_000_000_000
                   for sent, had in accepted_at.get(dev, []))
    false = [a for a in disc if a["patient_id"].replace("-pat-", "-dev-") not in silenced and a["detected_ns"]
             and newer(a)]
    print(f"  false disconnects (alerts for devices the backend had heard from more recently): {len(false)}")
    # Disconnects for devices whose requests had timed out: rightly found
    # silent, as the backend accepted nothing from them for the timeout.
    timeouts = {f["device_id"] for f in frames if f["status"] != 202}
    late_frames = [a for a in disc if a not in false and a["patient_id"].replace("-pat-", "-dev-") in timeouts
                   and a["patient_id"].replace("-pat-", "-dev-") not in silenced
                   and last_ok.get(a["patient_id"].replace("-pat-", "-dev-"), 0) - a["sent_ns"] > 10e9]
    print(f"  disconnects for devices whose requests had timed out, then sent again: {len(late_frames)}")


if __name__ == "__main__":
    main()
