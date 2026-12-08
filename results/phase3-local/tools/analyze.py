import collections, glob, json, os, statistics, sys
def pct(xs, p):
    if not xs: return float('nan')
    xs = sorted(xs); k = (len(xs)-1)*p; f = int(k); c = min(f+1, len(xs)-1)
    return xs[f] + (xs[c]-xs[f])*(k-f)
def row(name, xs):
    print(f"  {name:38s} n={len(xs):6d}  p50={pct(xs,.5):8.2f}  p95={pct(xs,.95):8.2f}  p99={pct(xs,.99):8.2f}  max={max(xs) if xs else float('nan'):8.2f} ms")
# analyze.py RESULTS_DIR [RAW_DIR]: summarizes one run of run.sh. RAW_DIR holds
# the frame logs; by default logs/phase3-local/<run> at the repo root, where
# run.sh writes them.
d = os.path.abspath(sys.argv[1])
repo = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..")
raw = sys.argv[2] if len(sys.argv) > 2 else os.path.join(repo, "logs", "phase3-local", os.path.basename(d))
if not glob.glob(f"{raw}/frames*.jsonl"):
    sys.exit(f"analyze.py: no frame logs in {raw}")
# start, end and, since #16, the ramp-up's seconds, which the steady part
# leaves out too.
start, end, *rest = map(int, open(f"{d}/window").read().split())
ramp = rest[0] if rest else 0
frames = [json.loads(l) for fn in glob.glob(f"{raw}/frames*.jsonl") for l in open(fn)]
t0 = min(f["sent_at_ns"] for f in frames)
steady = [f for f in frames if f["sent_at_ns"] - t0 >= (20 + ramp) * 1e9]
span = (max(f["sent_at_ns"] for f in steady) - min(f["sent_at_ns"] for f in steady)) / 1e9
ok = [f for f in steady if f["status"] == 202]
codes = collections.Counter(f["status"] for f in frames)
print(f"{d.split('/')[-1]}: frames sent {len(frames)}, status {dict(codes)}")
print(f"  steady-state accepted rate: {len(ok)/span:.1f} frames/s over {span:.0f} s")
row("client RTT sim->Kong->ingest (202)", [f["rtt_ms"] for f in ok])
# Dropped frames (#24): with the run's stored rows in RESULTS_DIR/stored.csv
# (tools/export-stored.sh), match every frame sent, over the whole run, with
# its row by device, seq and sent_at. TimescaleDB keeps microseconds, and the
# backend truncates a frame's nanoseconds to them.
if os.path.exists(f"{d}/stored.csv"):
    import csv
    stored = set()
    for i, r in enumerate(csv.reader(open(f"{d}/stored.csv", newline="")), 1):
        if not r: continue
        if len(r) != 3 or not r[1].isdigit() or not r[2].isdigit():
            sys.exit(f"analyze.py: stored.csv line {i} isn't device_id,seq,sent_at microseconds: {r}; "
                     "was the export cut off?")
        stored.add((r[0], int(r[1]), int(r[2])))
    # A frame repeated with the same key counts as accepted if any copy was.
    sent = {}
    for f in frames:
        k = (f["device_id"], f["seq"], f["sent_at_ns"] // 1000)
        sent[k] = sent.get(k, False) or f["status"] == 202
    if len(sent) != len(frames):
        print(f"analyze.py: {len(frames) - len(sent)} frames repeat another's device, seq and sent_at; "
              "each is counted once", file=sys.stderr)
    n = collections.Counter((acc, k in stored) for k, acc in sent.items())
    accepted = n[True, True] + n[True, False]
    print(f"  stored rows: {len(stored)}; accepted and stored {n[True, True]}; "
          f"accepted but not stored (dropped) {n[True, False]} ({100 * n[True, False] / accepted if accepted else 0:.4f}%); "
          f"unanswered or failed but stored {n[False, True]}; unanswered or failed and not stored {n[False, False]}")
    if not stored and accepted:
        print("analyze.py: stored.csv is empty, though frames were accepted; check that the export "
              "succeeded and used this run's window", file=sys.stderr)
    elif n[True, False]:
        some = sorted((k for k, acc in sent.items() if acc and k not in stored), key=lambda k: k[2])
        print(f"analyze.py: {n[True, False]} accepted frames weren't stored, the first and last sent: "
              + ", ".join(f"{dev} seq {s}" for dev, s, _ in dict.fromkeys(some[:3] + some[-3:])), file=sys.stderr)
    if extra := len(stored - sent.keys()):
        print(f"analyze.py: {extra} stored rows match no frame in {raw}; "
              "check that stored.csv covers only this run's window", file=sys.stderr)
for l in open(f"{d}/prom.jsonl"):
    m = json.loads(l)
    res = m["r"]["data"]["result"] if "r" in m else m["rate"]["data"]["result"]
    v = float(res[0]["value"][1]) if res else float('nan')
    if "q" in m: print(f"  prom {m['metric']:36s} q{m['q']:<5} {v*1000:9.2f} ms")
    else: print(f"  prom {m['metric']:36s} {v:9.2f}" + (" (count)" if m['metric'] in ('kong_429', 'api_receipts_capped') else " /s"))
# Latency figures cover only the burst's alerts: those whose triggering frame
# (the alert's sent_ns, its frame's sent_at) is one of the burst's critical
# frames for that patient, one alert per frame. Other alerts, such as a
# disconnect alert when the simulator stops, are only counted, by kind.
# exp1.py chooses the same alerts for Experiment 1; keep the two in step.
crit_frames = [f for f in frames if f.get("critical")]
crit = {(f["patient_id"], f["sent_at_ns"]) for f in crit_frames}
crit_ok = sum(f["status"] == 202 for f in crit_frames)
def kind(r):
    if "metric" not in r: return "unknown (not recorded)"
    k = f"{r['metric']} {r.get('severity', 'unknown')}"
    return k + (f", {r['window_s']:g} s window" if r.get("window_s") else "")
al = [json.loads(l) for l in open(f"{d}/alerts.jsonl")]
for src in ("kafka", "live"):
    a = {}
    for r in al:
        if r["source"] == src: a.setdefault(r["alert_id"], r)
    if not a: continue
    # Only instant rules' alerts are timed (a windowed rule fires seconds after
    # its frame). If a critical frame raised several, time the earliest
    # detected; count the rest as others.
    by_frame = collections.defaultdict(list)
    windowed = 0
    for r in a.values():
        if (r["patient_id"], r["sent_ns"]) not in crit: continue
        if r.get("window_s"): windowed += 1
        else: by_frame[(r["patient_id"], r["sent_ns"])].append(r)
    burst = [min(rs, key=lambda r: r["detected_ns"] or float("inf")) for rs in by_frame.values()]
    timed = {id(r) for r in burst}
    other = collections.Counter(kind(r) for r in a.values() if id(r) not in timed)
    print(f"  alerts via {src}: {len(a)}; from the burst: {len(burst)} of {len(crit)} critical frames ({crit_ok} accepted); others: {sum(other.values())}")
    for k, n in sorted(other.items()): print(f"    other {k}: {n}")
    extra = sum(len(rs) - 1 for rs in by_frame.values())
    if extra:
        print(f"analyze.py: {src}: {extra} more alerts came from critical frames that had already raised one; "
              "only one per frame is timed", file=sys.stderr)
    if windowed:
        print(f"analyze.py: {src}: {windowed} windowed alerts came from critical frames; they aren't timed", file=sys.stderr)
    if not burst:
        print(f"analyze.py: {src}: no alert matches a critical frame, so no latency is reported. "
              f"Check that the frame logs in {raw} are this run's and mark critical frames, "
              "and that the backend keeps sent_at to the nanosecond", file=sys.stderr)
    a = burst
    ms = lambda x, y: [(r[y]-r[x])/1e6 for r in a if r[x] and r[y]]
    row("sent -> ingested", ms("sent_ns","ingested_ns"))
    row("ingested -> consumed (Kafka->workers)", ms("ingested_ns","consumed_ns"))
    row("consumed -> detected (rules)", ms("consumed_ns","detected_ns"))
    if src == "kafka": row("detected -> on alerts topic (watcher)", ms("detected_ns","received_ns"))
    else: row("detected -> received on WebSocket", ms("detected_ns","received_ns"))
    row("END TO END sent -> " + ("alerts topic" if src=="kafka" else "dashboard WS"), ms("sent_ns","received_ns"))
if crit and not any(r["source"] in ("kafka", "live") for r in al):
    print(f"analyze.py: no alerts were recorded, though {len(crit)} critical frames were sent. "
          "Check alertwatch.log", file=sys.stderr)
st = collections.defaultdict(list)
for l in open(f"{d}/stats.jsonl"):
    s = json.loads(l); st[s["Name"].replace("pulsesync-","")].append(s)
print("  container CPU% (mean/max), mem (last):")
for n, ss in sorted(st.items()):
    cpu = [float(s["CPUPerc"].rstrip('%')) for s in ss]
    print(f"    {n:28s} {statistics.mean(cpu):6.1f} / {max(cpu):6.1f}   {ss[-1]['MemUsage'].split(' / ')[0]}")
