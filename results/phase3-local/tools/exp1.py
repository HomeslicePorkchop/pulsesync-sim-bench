"""exp1.py RESULTS_DIR [RAW_DIR]: Experiment 1 (#2, #26), the time from a
critical frame being sent to its alert's push arriving on the phone.

Takes the run's burst alerts, as analyze.py does (one per critical frame: the
earliest-detected instant rule's alert on the alerts topic), and joins them by
alert ID with their hops and the phone's receipt, from
RESULTS_DIR/receipts.csv (tools/export-receipts.sh). Prints each hop's
p50/p95/p99/max, end to end against the 800 ms p99 target, and the FCM share
(dispatched -> received), and writes, in RESULTS_DIR:

- exp1.csv: one row per burst alert, with its status (received, no receipt,
  or not exported), times and hops;
- exp1-latency.svg: the end-to-end latency's distribution (a CDF);
- exp1-hops.svg: each hop's p50, p95 and p99.

The phone's received_at is its own clock. With RESULTS_DIR/clock.jsonl
(tools/clock-offsets.py, before and after the run), it's corrected by the
phone's offset from the host and the host's from time.google.com, which the
GCP VMs' clocks follow. What's left of the error is at most half the
measurements' spread plus the largest error of one measurement (half its
round trips). Without it, received_at is used as it is, and the summary
says so.

The burst's alerts are chosen as analyze.py chooses those it times; keep the
two in step.

RAW_DIR holds the frame logs; by default logs/phase3-local/<run> at the repo
root, as for analyze.py.
"""

import collections
import csv
import glob
import html
import json
import os
import re
import statistics
import sys

TARGET_MS = 800
# Each hop: from, to, its name in the summary, and in the chart.
HOPS = [("sent", "ingested", "sent → ingested (Kong, ingest)", "sent → ingested"),
        ("ingested", "consumed", "ingested → consumed (Kafka → workers)", "ingested → consumed"),
        ("consumed", "detected", "consumed → detected (rules)", "consumed → detected"),
        ("detected", "dispatched", "detected → dispatched (alerts topic → alert service)", "detected → dispatched"),
        ("dispatched", "received", "dispatched → received (FCM → phone)", "dispatched → received (FCM)")]
COLUMNS = ["alert_id", "sent", "ingested", "consumed", "detected", "dispatched", "recipient", "received", "delivery"]
ALERT_ID = re.compile(r"[0-9a-f]{32}")
INT = re.compile(r"-?[0-9]+")


def pct(xs, p):
    if not xs:
        return float("nan")
    xs = sorted(xs)
    k = (len(xs) - 1) * p
    f = int(k)
    c = min(f + 1, len(xs) - 1)
    return xs[f] + (xs[c] - xs[f]) * (k - f)


def quantiles(xs):
    return {"n": len(xs), "p50": pct(xs, .5), "p95": pct(xs, .95), "p99": pct(xs, .99),
            "max": max(xs) if xs else float("nan")}


def row(name, xs):
    q = quantiles(xs)
    print(f"  {name:52s} n={q['n']:5d}  p50={q['p50']:8.1f}  p95={q['p95']:8.1f}  "
          f"p99={q['p99']:8.1f}  max={q['max']:8.1f} ms")


def burst_alerts(d, raw):
    """The burst's alerts on the alerts topic: for each critical frame, the
    earliest-detected alert of an instant rule (as in analyze.py)."""
    frames = [json.loads(l) for fn in glob.glob(f"{raw}/frames*.jsonl") for l in open(fn)]
    crit = {(f["patient_id"], f["sent_at_ns"]) for f in frames if f.get("critical")}
    by_frame = collections.defaultdict(list)
    seen = set()
    for l in open(f"{d}/alerts.jsonl"):
        r = json.loads(l)
        if r["source"] != "kafka" or r["alert_id"] in seen:
            continue
        seen.add(r["alert_id"])
        if (r["patient_id"], r["sent_ns"]) in crit and not r.get("window_s"):
            by_frame[(r["patient_id"], r["sent_ns"])].append(r)
    burst = [min(rs, key=lambda r: r["detected_ns"] or float("inf")) for rs in by_frame.values()]
    return crit, burst


def read_receipts(path):
    """Each alert's hops (microseconds) and its receipts, from export-receipts.sh."""
    hops, receipts = {}, collections.defaultdict(list)
    for i, r in enumerate(csv.reader(open(path, newline="")), 1):
        if not r:
            continue
        if (len(r) != len(COLUMNS) or not ALERT_ID.fullmatch(r[0])
                or any(v and not INT.fullmatch(v) for v in r[1:8]) or r[8] not in ("", "foreground", "background")):
            sys.exit(f"exp1.py: {path} line {i} isn't {','.join(COLUMNS)}: {r}; was the export cut off?")
        rec = dict(zip(COLUMNS, r))
        hops[rec["alert_id"]] = {k: int(rec[k]) if rec[k] else None for k in COLUMNS[1:6]}
        if rec["received"]:
            receipts[rec["alert_id"]].append((int(rec["received"]), rec["recipient"], rec["delivery"]))
    return hops, receipts


def clock_correction(path):
    """The phone's offset from true time (the mean of the measurements), the
    bound on what's left of the error (half their spread, plus the largest
    error of one measurement), both in microseconds, and the labels measured
    (before, after)."""
    if not os.path.exists(path):
        return None, None, set()
    offs, errs, labels = [], [], set()
    for l in open(path):
        if not l.strip():
            continue
        m = json.loads(l)
        offs.append(m["phone_minus_host_ms"] + m["host_minus_ntp_ms"])
        errs.append(m.get("phone_error_ms", 0) + m.get("host_error_ms", 0))
        labels.add(m.get("label"))
    if not offs:
        return None, None, set()
    return statistics.mean(offs) * 1000, ((max(offs) - min(offs)) / 2 + max(errs)) * 1000, labels


# Charts: static SVG with their own light and dark colours (prefers-color-
# scheme), and a <title> on each mark for a hover tooltip. exp1.csv is the
# table view.
STYLE = """<style>
.bg{fill:#ffffff}.ink{fill:#191919}.ink2{fill:#666666}.grid{stroke:#e7e7e7}.axis{stroke:#c2c2c2}
.s1{stroke:#257de0}.q50{fill:#84b9f3}.q95{fill:#257de0}.q99{fill:#0f4a96}.target{stroke:#666666}
@media (prefers-color-scheme: dark){.bg{fill:#191919}.ink{fill:#efefef}.ink2{fill:#9c9c9c}
.grid{stroke:#303030}.axis{stroke:#474747}.s1{stroke:#338ced}.q50{fill:#1757ac}.q95{fill:#338ced}
.q99{fill:#9dc8f7}.target{stroke:#9c9c9c}}
text{font:12px system-ui,-apple-system,"Segoe UI",sans-serif}.title{font-size:14px;font-weight:600}
</style>"""


def nice_max(v):
    """The smallest 1, 2, 2.5 or 5 times a power of ten that's at least v."""
    for e in range(0, 9):
        for m in (1, 2, 2.5, 5):
            if m * 10 ** e >= v:
                return m * 10 ** e
    return v


def ticks(top, n=5):
    return [top * i / n for i in range(n + 1)]


def cdf_svg(e2e, title):
    w, h, l, r, t, b = 640, 360, 56, 24, 48, 44
    pw, ph = w - l - r, h - t - b
    xs = sorted(e2e)
    top = nice_max(max(xs[-1], TARGET_MS) * 1.05)
    x = lambda v: l + pw * v / top
    y = lambda p: t + ph * (1 - p)
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" role="img" '
           f'aria-label="{html.escape(title)}">', STYLE, f'<rect class="bg" width="{w}" height="{h}"/>',
           f'<text class="ink title" x="{l}" y="22">{html.escape(title)}</text>',
           f'<text class="ink2" x="{l}" y="38">Share of the burst\'s alerts received within a time; '
           f'n = {len(xs)}</text>']
    for p in (0, .25, .5, .75, 1):
        out.append(f'<line class="grid" x1="{l}" x2="{l + pw}" y1="{y(p):.1f}" y2="{y(p):.1f}"/>')
        out.append(f'<text class="ink2" x="{l - 8}" y="{y(p) + 4:.1f}" text-anchor="end">{p:.0%}</text>')
    for v in ticks(top):
        out.append(f'<text class="ink2" x="{x(v):.1f}" y="{t + ph + 18}" text-anchor="middle">{v:g}</text>')
    out.append(f'<line class="axis" x1="{l}" x2="{l + pw}" y1="{t + ph}" y2="{t + ph}"/>')
    out.append(f'<text class="ink2" x="{l + pw / 2}" y="{h - 6}" text-anchor="middle">'
               'sent → received on the phone (ms)</text>')
    # The 800 ms target, and the distribution as a step line.
    out.append(f'<line class="target" x1="{x(TARGET_MS):.1f}" x2="{x(TARGET_MS):.1f}" y1="{t}" y2="{t + ph}" '
               'stroke-width="1" stroke-dasharray="4 4"/>')
    out.append(f'<text class="ink2" x="{x(TARGET_MS) + 6:.1f}" y="{t + ph - 8}">{TARGET_MS} ms target (p99)</text>')
    pts = [f"{x(xs[0]):.1f},{y(0):.1f}"]
    for i, v in enumerate(xs, 1):
        pts.append(f"{x(v):.1f},{y((i - 1) / len(xs)):.1f}")
        pts.append(f"{x(v):.1f},{y(i / len(xs)):.1f}")
    out.append(f'<polyline class="s1" fill="none" stroke-width="2" stroke-linejoin="round" points="{" ".join(pts)}">'
               f'<title>p50 {pct(xs, .5):.0f} ms, p95 {pct(xs, .95):.0f} ms, p99 {pct(xs, .99):.0f} ms, '
               f'max {xs[-1]:.0f} ms</title></polyline>')
    p99 = pct(xs, .99)
    out.append(f'<circle class="bg s1" cx="{x(p99):.1f}" cy="{y(.99):.1f}" r="4" stroke-width="2">'
               f'<title>p99: {p99:.0f} ms</title></circle>')
    out.append(f'<text class="ink" x="{x(p99) + 8:.1f}" y="{y(.99) + 18:.1f}">p99 {p99:.0f} ms</text>')
    out.append("</svg>")
    return "\n".join(out) + "\n"


def hops_svg(stats, title):
    """Grouped horizontal bars: each hop's p50, p95 and p99."""
    qs = [("p50", "q50"), ("p95", "q95"), ("p99", "q99")]
    stats = [(n, s) for n, s in stats if s["n"]]  # a hop with no times has no bars
    bar, gap, group = 8, 2, 16
    l, r, t = 200, 56, 76
    gh = len(qs) * bar + (len(qs) - 1) * gap
    w = 760
    h = t + len(stats) * (gh + group) + 40
    pw = w - l - r
    top = nice_max(max(s[q] for _, s in stats for q, _ in qs) * 1.05)
    x = lambda v: l + pw * v / top
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" role="img" '
           f'aria-label="{html.escape(title)}">', STYLE, f'<rect class="bg" width="{w}" height="{h}"/>',
           f'<text class="ink title" x="16" y="22">{html.escape(title)}</text>']
    lx = 16
    for q, cls in qs:
        out.append(f'<rect class="{cls}" x="{lx}" y="36" width="12" height="12" rx="2"/>')
        out.append(f'<text class="ink2" x="{lx + 18}" y="46">{q}</text>')
        lx += 64
    for v in ticks(top):
        out.append(f'<line class="grid" x1="{x(v):.1f}" x2="{x(v):.1f}" y1="{t - 8}" y2="{h - 34}"/>')
        out.append(f'<text class="ink2" x="{x(v):.1f}" y="{h - 18}" text-anchor="middle">{v:g}</text>')
    out.append(f'<text class="ink2" x="{l + pw / 2}" y="{h - 2}" text-anchor="middle">ms</text>')
    for i, (name, s) in enumerate(stats):
        gy = t + i * (gh + group)
        out.append(f'<text class="ink" x="{l - 10}" y="{gy + gh / 2 + 4:.1f}" text-anchor="end">'
                   f'{html.escape(name)}</text>')
        for j, (q, cls) in enumerate(qs):
            by = gy + j * (bar + gap)
            bw = max(x(s[q]) - l, 1)
            out.append(f'<path class="{cls}" d="M{l},{by} h{bw - 4:.1f} a4,4 0 0 1 4,4 a4,4 0 0 1 -4,4 '
                       f'h{-(bw - 4):.1f} z"><title>{html.escape(name)}: {q} {s[q]:.1f} ms</title></path>'
                       if bw > 4 else
                       f'<rect class="{cls}" x="{l}" y="{by}" width="{bw:.1f}" height="{bar}">'
                       f'<title>{html.escape(name)}: {q} {s[q]:.1f} ms</title></rect>')
        # Only the p99 carries a value label.
        out.append(f'<text class="ink2" x="{x(s["p99"]) + 6:.1f}" y="{gy + 2 * (bar + gap) + bar - 1:.1f}">'
                   f'{s["p99"]:.0f}</text>')
    out.append(f'<line class="axis" x1="{l}" x2="{l}" y1="{t - 8}" y2="{h - 34}"/>')
    out.append("</svg>")
    return "\n".join(out) + "\n"


def main():
    d = os.path.abspath(sys.argv[1])
    repo = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..")
    raw = sys.argv[2] if len(sys.argv) > 2 else os.path.join(repo, "logs", "phase3-local", os.path.basename(d))
    if not glob.glob(f"{raw}/frames*.jsonl"):
        sys.exit(f"exp1.py: no frame logs in {raw}")
    if not os.path.exists(f"{d}/receipts.csv"):
        sys.exit(f"exp1.py: no {d}/receipts.csv; export it with tools/export-receipts.sh")
    crit, burst = burst_alerts(d, raw)
    hops, receipts = read_receipts(f"{d}/receipts.csv")
    corr, bound, labels = clock_correction(f"{d}/clock.jsonl")
    recipients = {rc for rs in receipts.values() for _, rc, _ in rs}

    # One row per burst alert. status: received; no receipt (the phone never
    # reported it); or not exported (it isn't in receipts.csv at all).
    hop_cols = [f"{a_}_to_{b_}_ms" for a_, b_, _, _ in HOPS]
    fields = ["alert_id", "status", *COLUMNS[1:6], "received_raw", "received", "delivery", *hop_cols, "end_to_end_ms"]
    rows = []
    for a in burst:
        hp = hops.get(a["alert_id"])
        rs = receipts.get(a["alert_id"]) if hp else None
        row_ = dict.fromkeys(fields)
        row_["alert_id"] = a["alert_id"]
        row_["status"] = "not exported" if hp is None else "no receipt" if not rs else "received"
        if hp:
            row_.update(hp)
        if rs:
            received, _, delivery = min(rs)
            t = dict(hp, received=received - corr if corr is not None else received)
            row_.update(received_raw=received, received=t["received"], delivery=delivery,
                        end_to_end_ms=(t["received"] - t["sent"]) / 1000 if t["sent"] is not None else None,
                        **{c: (t[b_] - t[a_]) / 1000 if t[a_] is not None and t[b_] is not None else None
                           for c, (a_, b_, _, _) in zip(hop_cols, HOPS)})
        rows.append(row_)
    timed = [r for r in rows if r["status"] == "received"]
    n = collections.Counter(r["status"] for r in rows)

    print(f"{os.path.basename(d)}: Experiment 1, {len(burst)} burst alerts for {len(crit)} critical frames; "
          f"{n['received']} with a receipt, {n['no receipt']} without, {n['not exported']} not in receipts.csv")
    if corr is None:
        print("  clock: no clock.jsonl, so received_at is the phone's clock as it is; its offset is unknown")
    else:
        print(f"  clock: received_at corrected by {-corr / 1000:+.1f} ms (the phone's offset from true time); "
              f"what's left of the error is within ±{bound / 1000:.1f} ms")
        if labels != {"before", "after"}:
            print("exp1.py: clock.jsonl doesn't have both a before and an after measurement, so a drift during "
                  "the run isn't covered", file=sys.stderr)
    if len(recipients) > 1:
        print(f"exp1.py: {len(recipients)} staff members reported receipts; each alert uses its earliest",
              file=sys.stderr)
    if n["not exported"]:
        print(f"exp1.py: {n['not exported']} burst alerts aren't in receipts.csv; check its window, that the "
              "alert service dispatched them, and that persist had stored them (the export takes the simulated "
              "patients' alerts from the alerts table)", file=sys.stderr)
    if n["no receipt"]:
        print(f"exp1.py: {n['no receipt']} burst alerts have no receipt; check the phone, and the API's "
              "api_receipts_capped count in prom.jsonl", file=sys.stderr)

    with open(f"{d}/exp1.csv", "w", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=fields)
        wr.writeheader()
        wr.writerows(rows)
    ms = lambda k: [r[k] for r in timed if r[k] is not None]
    e2e = ms("end_to_end_ms")
    if not e2e:
        sys.exit("exp1.py: no burst alert has a receipt and a sent time, so there's nothing to time")

    stats = []
    for c, (_, _, name, short) in zip(hop_cols, HOPS):
        row(name, ms(c))
        stats.append((short, quantiles(ms(c))))
    row("END TO END sent -> received on the phone", e2e)
    for dl in ("foreground", "background"):
        sub = [r for r in timed if r["delivery"] == dl]
        if sub:
            row(f"  {dl}: end to end", [r["end_to_end_ms"] for r in sub if r["end_to_end_ms"] is not None])
            row(f"  {dl}: dispatched -> received (FCM)",
                [r["dispatched_to_received_ms"] for r in sub if r["dispatched_to_received_ms"] is not None])
    p99 = pct(e2e, .99)
    fcm = ms("dispatched_to_received_ms")
    share = statistics.mean(fcm) / statistics.mean(e2e) if fcm and statistics.mean(e2e) > 0 else float("nan")
    print(f"  target: p99 {p99:.0f} ms against {TARGET_MS} ms: {'met' if p99 <= TARGET_MS else 'not met'}; "
          f"FCM (dispatched -> received) is {share:.0%} of the mean end to end")

    with open(f"{d}/exp1-latency.svg", "w") as f:
        f.write(cdf_svg(e2e, f"Experiment 1: critical frame sent → push received ({os.path.basename(d)})"))
    with open(f"{d}/exp1-hops.svg", "w") as f:
        f.write(hops_svg(stats + [("end to end", quantiles(e2e))],
                         f"Experiment 1: each hop's latency ({os.path.basename(d)})"))


if __name__ == "__main__":
    main()
