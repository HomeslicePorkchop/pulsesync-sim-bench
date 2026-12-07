"""analyze_fault.py RESULTS_DIR [RAW_DIR]: summarizes one run of fault.sh
(pulsesync-backend#141). RAW_DIR holds the frame logs; by default
logs/ft-local/<run> at the repo root, where fault.sh writes them.

Reports, beside ../../phase3-local/tools/analyze.py's summary of the same run:
  frames      sent, accepted (202) and failed, overall and while the
              instance was stopped; and how many of the run's frames
              TimescaleDB holds (stored.json), against the accepted ones;
  round trip  the client's, p50/p99, before the stop and while stopped;
  alerts lost the burst's critical frames ingest accepted that raised no
              alert on the alerts topic, split by when the frame was sent:
              before the stop, while docker stop ran, and after;
  republished alert IDs with more than one record on the alerts topic:
              the workers publish at least once, so a retry after a failure
              can publish an alert again; the alert service must absorb it;
  pushes      alert IDs pushed more than once (pushes.txt: with
              seed-follower.sql every alert has one recipient), and alerts
              on the topic never pushed (burst alerts and all others); also
              dispatched more than once (dispatched.txt);
  false disconnects
              disconnect alerts for this run's devices raised while the
              device was still sending: detected before its last frame was
              sent. Devices silent since earlier runs keep raising one every
              WORKERS_ALERT_RENOTIFY (5 min); those are counted apart;
  slow seconds
              a second is slow when its round-trip p99 is over LIMIT, or a
              frame failed. LIMIT is twice the p99 of the baseline none-n1000
              (and at least 5 ms over it), the same for every run, so runs
              compare; SLOW_BASELINE names another baseline run, or empty
              uses each run's own p99 before the stop. Slow seconds are listed
              for every run, baselines included, so the background rate is
              known. For a failure run, the slowdown is the first cluster of
              slow seconds (no more than 5 s apart) that starts within 60 s of
              the stop: when it started and ended, relative to the stop. One
              run can't show that a cluster was caused by the stop, rather
              than by chance; the baselines' slow seconds are the measure of
              chance;
  redundancy  how long after the restart the stack was whole and redundant
              again (fault.json; checked every 5 s).
"""
import collections, glob, json, os, sys


def pct(xs, p):
    if not xs:
        return float("nan")
    xs = sorted(xs)
    k = (len(xs) - 1) * p
    f = int(k)
    c = min(f + 1, len(xs) - 1)
    return xs[f] + (xs[c] - xs[f]) * (k - f)


here = os.path.dirname(os.path.abspath(__file__))
repo = os.path.join(here, "..", "..", "..")
d = os.path.abspath(sys.argv[1])
name = os.path.basename(d)


def load_frames(run_dir, raw_dir=None):
    raw_dir = raw_dir or os.path.join(repo, "logs", "ft-local", os.path.basename(run_dir))
    files = glob.glob(f"{raw_dir}/frames*.jsonl")
    if not files:
        sys.exit(f"analyze_fault.py: no frame logs in {raw_dir}")
    return [json.loads(l) for fn in files for l in open(fn)]


frames = load_frames(d, sys.argv[2] if len(sys.argv) > 2 else None)
fault = json.load(open(f"{d}/fault.json"))
t0 = fault.get("start_ns") or min(f["sent_at_ns"] for f in frames)
stop = fault["stopped_ns"]
stop_ret = fault.get("stop_returned_ns") or stop
ok = lambda f: f["status"] == 202
# One-second bins: from the start for a baseline; from the stop for a
# failure run, so that no second straddles it.
origin = stop or t0
sec = lambda f: int((f["sent_at_ns"] - origin) // 1e9)
print(f"{name}: {fault['component']}"
      + (f" ({fault['container']} stopped {(stop - t0) / 1e9:.1f} s in; docker stop took {(stop_ret - stop) / 1e9:.1f} s)" if stop else "")
      + f", {fault['devices']} devices, {fault['duration_s']} s")

# Frames.
codes = collections.Counter(str(f["status"]) for f in frames)
accepted = codes.get("202", 0)
print(f"  frames sent {len(frames)}, accepted {accepted}, failed {len(frames) - accepted}"
      f"  (status {dict(sorted(codes.items()))})")
if stop:
    during = [f for f in frames if f["sent_at_ns"] >= stop]
    dc = collections.Counter(str(f["status"]) for f in during)
    print(f"  while stopped: sent {len(during)}, accepted {dc.get('202', 0)}, failed {len(during) - dc.get('202', 0)}"
          f"  (status {dict(sorted(dc.items()))})")
if os.path.exists(f"{d}/stored.json"):
    stored = json.load(open(f"{d}/stored.json"))["stored"]
    print(f"  stored in TimescaleDB: {stored} of the {accepted} accepted frames"
          + (f" ({stored - accepted:+d}: frames the simulator gave up on that ingest still accepted)" if stored > accepted else "")
          + (f" ({accepted - stored} missing)" if stored < accepted else ""))

# Client round trips: the steady part (from 20 s in) before the stop, and
# while stopped.
pre = [f["rtt_ms"] for f in frames if ok(f) and f["sent_at_ns"] - t0 >= 20e9 and (not stop or f["sent_at_ns"] < stop)]
print(f"  round trip {'before the stop' if stop else 'steady'}: p50 {pct(pre, .5):.2f} ms, p99 {pct(pre, .99):.2f} ms (n={len(pre)})")
if stop:
    st = [f["rtt_ms"] for f in frames if ok(f) and f["sent_at_ns"] >= stop]
    print(f"  round trip while stopped:     p50 {pct(st, .5):.2f} ms, p99 {pct(st, .99):.2f} ms (n={len(st)})")

# The burst: alerts lost, by when their frame was sent, and their latency.
crit_frames = [f for f in frames if f.get("critical")]
crit_ok = {(f["patient_id"], f["sent_at_ns"]) for f in crit_frames if ok(f)}
al = [json.loads(l) for l in open(f"{d}/alerts.jsonl")]
kafka = {}
records = collections.Counter()
for r in al:
    if r["source"] == "kafka":
        kafka.setdefault(r["alert_id"], r)
        records[r["alert_id"]] += 1
by_frame = collections.defaultdict(list)
for r in kafka.values():
    if (r["patient_id"], r["sent_ns"]) in crit_ok and not r.get("window_s"):
        by_frame[(r["patient_id"], r["sent_ns"])].append(r)
burst = [min(rs, key=lambda r: r["detected_ns"] or float("inf")) for rs in by_frame.values()]
lost = [k for k in crit_ok if k not in by_frame]
print(f"  burst: {len(crit_frames)} critical frames sent, {len(crit_ok)} accepted, {len(by_frame)} raised an alert;"
      f" alerts lost: {len(lost)}")
if stop:
    phase = lambda ns: "before the stop" if ns < stop else ("while docker stop ran" if ns < stop_ret else "after it")
    sent = collections.Counter(phase(ns) for _, ns in crit_ok)
    lostp = collections.Counter(phase(ns) for _, ns in lost)
    print("  burst frames accepted / lost: " + ", ".join(f"{p} {sent[p]} / {lostp[p]}"
          for p in ("before the stop", "while docker stop ran", "after it")))
again = {a: n for a, n in records.items() if n > 1}
print(f"  alerts topic: {sum(records.values())} records for {len(records)} alert IDs;"
      f" republished: {len(again)}" + (" (" + ", ".join(f"{kafka[a]['patient_id']} {kafka[a].get('metric', '?')} x{n}" for a, n in again.items()) + ")" if again else ""))
lat = [(r["received_ns"] - r["sent_ns"]) / 1e6 for r in burst if r["received_ns"]]
print(f"  burst alert latency, sent -> alerts topic: min {min(lat) if lat else float('nan'):.1f} ms,"
      f" p50 {pct(lat, .5):.1f} ms, p99 {pct(lat, .99):.1f} ms, max {max(lat) if lat else float('nan'):.1f} ms")

# Pushes and dispatches.
def counts(fn):
    return collections.Counter(l.strip() for l in open(fn) if l.strip()) if os.path.exists(fn) else None
pushes = counts(f"{d}/pushes.txt")
disp = counts(f"{d}/dispatched.txt")
if pushes is not None:
    dup = {a: n for a, n in pushes.items() if n > 1}
    unpushed = sum(1 for r in burst if r["alert_id"] not in pushes)
    unpushed_all = len(set(kafka) - set(pushes))
    print(f"  pushes: {sum(pushes.values())} for {len(pushes)} alerts; duplicate pushes: {sum(n - 1 for n in dup.values())}"
          f" ({len(dup)} alerts); never pushed: {unpushed} burst alerts, {unpushed_all} of all {len(kafka)} on the topic")
if disp is not None:
    ddup = {a: n for a, n in disp.items() if n > 1}
    print(f"  dispatched: {len(disp)} alerts; dispatched more than once: {len(ddup)}")

# Workers' late frames and peak backlog (late.json, from tools/late.sh).
if os.path.exists(f"{d}/late.json"):
    late = json.load(open(f"{d}/late.json"))
    print(f"  workers: frames too late to alert {late['frames_late']:.0f}, peak backlog {late['backlog_max']:.0f} records")

# False disconnects: only this run's devices count.
last = {}
for f in frames:
    last[f["patient_id"]] = max(last.get(f["patient_id"], 0), f["sent_at_ns"])
disc = [r for r in kafka.values() if (r.get("metric") or "").lower() == "device_connection"]
own = [r for r in disc if r["patient_id"] in last]
false_disc = [r for r in own if r["detected_ns"] and r["detected_ns"] < last[r["patient_id"]]]
print(f"  disconnect alerts for this run's devices: {len(own)}, while still sending (false): {len(false_disc)};"
      f" for devices silent since earlier runs: {len(disc) - len(own)}")

# Slow seconds, against a fixed limit from a baseline (see the docstring).
baseline = os.environ.get("SLOW_BASELINE", os.path.join(os.path.dirname(d), "none-n1000"))
if baseline and os.path.isdir(baseline):
    bf = load_frames(baseline)
    bt0 = json.load(open(f"{baseline}/fault.json")).get("start_ns") or min(f["sent_at_ns"] for f in bf)
    base = pct([f["rtt_ms"] for f in bf if ok(f) and f["sent_at_ns"] - bt0 >= 20e9], .99)
    source = f"twice {os.path.basename(baseline)}'s p99 of {base:.2f} ms"
else:
    base = pct(pre, .99)
    source = f"twice this run's own p99 of {base:.2f} ms"
limit = max(2 * base, base + 5)
per = collections.defaultdict(list)
failed = collections.Counter()
for f in frames:
    if ok(f):
        per[sec(f)].append(f["rtt_ms"])
    else:
        failed[sec(f)] += 1
last_s = max(per) if per else 0
# From 20 s into the run; the last second is left out, as the simulator
# stops in it. Bins are numbered from the stop for a failure run.
first_s = int((t0 + 20e9 - origin) // 1e9) + (1 if stop else 0)
seconds = range(first_s, last_s)
slow = [x for x in seconds if failed[x] or (per[x] and pct(per[x], .99) > limit)]
print(f"  slow second: p99 > {limit:.2f} ms ({source}) or a failed frame; {len(slow)} of {len(seconds)} seconds"
      + (" (seconds from the stop)" if stop else " (seconds from the start)") + ":")
print("    " + (", ".join(f"{x}: {pct(per[x], .99) if per[x] else float('nan'):.0f} ms" + ("*" if failed[x] else "") for x in slow) or "none")
      + (" (* with failed frames)" if any(failed[x] for x in slow) else ""))
if stop:
    after = [x for x in slow if x >= 0]
    cluster = []
    for x in after:
        if not cluster:
            if x > 60:
                break
            cluster = [x]
        elif x - cluster[-1] <= 5:
            cluster.append(x)
        else:
            break
    worst = max((pct(per[x], .99) for x in seconds if x >= 0 and per[x]), default=float("nan"))
    if cluster:
        print(f"  slowdown after the stop: from {max(0, cluster[0])} s to {cluster[-1] + 1} s"
              f" ({len(cluster)} slow seconds); {len(after) - len(cluster)} other slow seconds after the stop;"
              f" worst per-second p99 while stopped {worst:.0f} ms")
    else:
        print(f"  slowdown after the stop: none within 60 s; {len(after)} other slow seconds after the stop;"
              f" worst per-second p99 while stopped {worst:.0f} ms")
    if fault.get("recovered_ns") and fault.get("restarted_ns"):
        print(f"  after the restart, whole and redundant again within {(fault['recovered_ns'] - fault['restarted_ns']) / 1e9:.0f} s")
    elif fault.get("restarted_ns"):
        print("  after the restart: didn't recover within 10 minutes")
