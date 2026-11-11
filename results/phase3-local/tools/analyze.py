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
start, end = map(int, open(f"{d}/window").read().split())
frames = [json.loads(l) for fn in glob.glob(f"{raw}/frames*.jsonl") for l in open(fn)]
t0 = min(f["sent_at_ns"] for f in frames)
steady = [f for f in frames if f["sent_at_ns"] - t0 >= 20e9]
span = (max(f["sent_at_ns"] for f in steady) - min(f["sent_at_ns"] for f in steady)) / 1e9
ok = [f for f in steady if f["status"] == 202]
codes = collections.Counter(f["status"] for f in frames)
print(f"{d.split('/')[-1]}: frames sent {len(frames)}, status {dict(codes)}")
print(f"  steady-state accepted rate: {len(ok)/span:.1f} frames/s over {span:.0f} s")
row("client RTT sim->Kong->ingest (202)", [f["rtt_ms"] for f in ok])
for l in open(f"{d}/prom.jsonl"):
    m = json.loads(l)
    res = m["r"]["data"]["result"] if "r" in m else m["rate"]["data"]["result"]
    v = float(res[0]["value"][1]) if res else float('nan')
    if "q" in m: print(f"  prom {m['metric']:36s} q{m['q']:<5} {v*1000:9.2f} ms")
    else: print(f"  prom {m['metric']:36s} {v:9.2f}" + (" (count)" if m['metric']=='kong_429' else " /s"))
al = [json.loads(l) for l in open(f"{d}/alerts.jsonl")]
for src in ("kafka", "live"):
    a = {}
    for r in al:
        if r["source"] == src: a.setdefault(r["alert_id"], r)
    if not a: continue
    a = list(a.values())
    print(f"  alerts via {src}: {len(a)}")
    ms = lambda x, y: [(r[y]-r[x])/1e6 for r in a if r[x] and r[y]]
    row("sent -> ingested", ms("sent_ns","ingested_ns"))
    row("ingested -> consumed (Kafka->workers)", ms("ingested_ns","consumed_ns"))
    row("consumed -> detected (rules)", ms("consumed_ns","detected_ns"))
    if src == "kafka": row("detected -> on alerts topic (watcher)", ms("detected_ns","received_ns"))
    else: row("detected -> received on WebSocket", ms("detected_ns","received_ns"))
    row("END TO END sent -> " + ("alerts topic" if src=="kafka" else "dashboard WS"), ms("sent_ns","received_ns"))
st = collections.defaultdict(list)
for l in open(f"{d}/stats.jsonl"):
    s = json.loads(l); st[s["Name"].replace("pulsesync-","")].append(s)
print("  container CPU% (mean/max), mem (last):")
for n, ss in sorted(st.items()):
    cpu = [float(s["CPUPerc"].rstrip('%')) for s in ss]
    print(f"    {n:28s} {statistics.mean(cpu):6.1f} / {max(cpu):6.1f}   {ss[-1]['MemUsage'].split(' / ')[0]}")
