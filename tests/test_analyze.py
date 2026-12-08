"""results/phase3-local/tools/analyze.py: latency figures cover only the burst's alerts."""

import json
import re
import subprocess
import sys
from pathlib import Path

ANALYZE = Path(__file__).resolve().parents[1] / "results" / "phase3-local" / "tools" / "analyze.py"
MS = 1_000_000


def frame(pid, sent, critical=False, status=202):
    return {"device_id": pid.replace("pat", "dev"), "patient_id": pid, "seq": 1, "sent_at_ns": sent,
            "critical": critical, "status": status, "error": None, "rtt_ms": 5.0}


def alert(aid, pid, sent, e2e_ms, **kind):
    return {"source": "kafka", "alert_id": aid, "patient_id": pid, "sent_ns": sent,
            "ingested_ns": sent + MS, "consumed_ns": sent + 2 * MS, "detected_ns": sent + 3 * MS,
            "received_ns": sent + e2e_ms * MS, **kind}


def run(tmp_path, frames, alerts, window="0 1", stored=None):
    res, raw = tmp_path / "res", tmp_path / "raw"
    res.mkdir()
    raw.mkdir()
    (raw / "frames.jsonl").write_text("".join(json.dumps(f) + "\n" for f in frames))
    (res / "alerts.jsonl").write_text("".join(json.dumps(a) + "\n" for a in alerts))
    (res / "window").write_text(window + "\n")
    (res / "prom.jsonl").write_text("")
    (res / "stats.jsonl").write_text("")
    if stored is not None:
        (res / "stored.csv").write_text("".join(f"{d},{s},{us}\n" for d, s, us in stored))
    out = subprocess.run([sys.executable, "-I", str(ANALYZE), str(res), str(raw)],
                         capture_output=True, text=True, check=True)
    return out.stdout, out.stderr


def e2e(out):
    m = re.search(r"END TO END sent -> alerts topic\s+n=\s*(\d+)\s+p50=\s*([\d.]+).*max=\s*([\d.]+)", out)
    return int(m[1]), float(m[2]), float(m[3])


def test_only_the_bursts_alerts_are_timed(tmp_path):
    t0 = 1_000_000_000_000
    pids = [f"eval-pat-{i:05d}" for i in range(1, 5)]
    frames = []
    for i, p in enumerate(pids):
        frames += [frame(p, t0 + i * MS), frame(p, t0 + 30_000 * MS + i * MS, critical=True),
                   frame(p, t0 + 42_000 * MS + i * MS)]
    # One alert per critical frame, but the burst's third is missing.
    alerts = [alert(f"b{i}", p, t0 + 30_000 * MS + i * MS, 10,
                    metric="spo2", severity="critical") for i, p in enumerate(pids) if i != 2]
    # A windowed alert per patient for a later frame, 7.5 s after it.
    alerts += [alert(f"w{i}", p, t0 + 42_000 * MS + i * MS, 7_500,
                     metric="heart_rate", severity="warning", window_s=30) for i, p in enumerate(pids)]
    # An old record, without the kind, for a non-critical frame.
    alerts.append(alert("x", pids[0], t0, 50))
    # A repeat of a burst alert (the same alert_id) counts once.
    alerts.append(alerts[0])
    # An alert with a critical frame's time but another patient isn't the burst's.
    alerts.append(alert("y", pids[1], t0 + 30_000 * MS, 20, metric="spo2", severity="critical"))
    out, err = run(tmp_path, frames, alerts)
    assert "alerts via kafka: 9; from the burst: 3 of 4 critical frames (4 accepted); others: 6" in out
    assert "other heart_rate warning, 30 s window: 4" in out
    assert "other spo2 critical: 1" in out
    assert "other unknown (not recorded): 1" in out
    assert e2e(out) == (3, 10.0, 10.0)
    assert err == ""


def test_old_records_of_a_burst_still_count(tmp_path):
    t0 = 2_000_000_000_000
    frames = [frame("eval-pat-00001", t0, critical=True), frame("eval-pat-00002", t0 + MS, critical=True),
              frame("eval-pat-00001", t0 + 25_000 * MS), frame("eval-pat-00002", t0 + 26_000 * MS)]
    alerts = [alert("a", "eval-pat-00001", t0, 4), alert("b", "eval-pat-00002", t0 + MS, 6)]
    out, _ = run(tmp_path, frames, alerts)
    assert "alerts via kafka: 2; from the burst: 2 of 2 critical frames (2 accepted); others: 0" in out
    assert "other " not in out
    assert e2e(out) == (2, 5.0, 6.0)


def steady_frames(t0):
    return [frame("eval-pat-00009", t0 + 25_000 * MS), frame("eval-pat-00009", t0 + 26_000 * MS)]


def test_one_alert_per_critical_frame_is_timed(tmp_path):
    t0 = 3_000_000_000_000
    frames = [frame("eval-pat-00001", t0, critical=True), frame("eval-pat-00002", t0 + MS, critical=True)]
    frames += steady_frames(t0)
    alerts = [
        # A windowed rule citing the critical frame: the instant rule's alert is timed instead.
        alert("w", "eval-pat-00001", t0, 7_500, metric="spo2", severity="warning", window_s=30),
        alert("i", "eval-pat-00001", t0, 10, metric="spo2", severity="critical"),
        # Two instant rules on one frame: the earlier detection is timed.
        alert("t", "eval-pat-00002", t0 + MS, 40, metric="temperature", severity="warning"),
        alert("s", "eval-pat-00002", t0 + MS, 12, metric="spo2", severity="critical"),
    ]
    alerts[2]["detected_ns"] += MS
    out, err = run(tmp_path, frames, alerts)
    assert "alerts via kafka: 4; from the burst: 2 of 2 critical frames (2 accepted); others: 2" in out
    assert "other spo2 warning, 30 s window: 1" in out
    assert "other temperature warning: 1" in out
    assert e2e(out) == (2, 11.0, 12.0)
    assert "1 more alerts came from critical frames" in err
    assert "1 windowed alerts came from critical frames" in err


def test_rejected_critical_frames_are_counted_apart(tmp_path):
    t0 = 4_000_000_000_000
    frames = [frame("eval-pat-00001", t0, critical=True), frame("eval-pat-00002", t0 + MS, critical=True, status=429),
              frame("eval-pat-00003", t0 + 2 * MS, critical=True, status=None)] + steady_frames(t0)
    out, _ = run(tmp_path, frames, [alert("a", "eval-pat-00001", t0, 5)])
    assert "from the burst: 1 of 3 critical frames (1 accepted); others: 0" in out


def test_no_match_is_reported(tmp_path):
    t0 = 5_000_000_000_000
    frames = [frame("eval-pat-00001", t0, critical=True)] + steady_frames(t0)
    # sent_at rounded to the microsecond no longer matches the frame log.
    out, err = run(tmp_path, frames, [alert("a", "eval-pat-00001", t0 + 1, 5)])
    assert "from the burst: 0 of 1 critical frames (1 accepted); others: 1" in out
    assert "no alert matches a critical frame" in err


def test_a_lone_windowed_alert_is_not_timed(tmp_path):
    t0 = 6_000_000_000_000
    frames = [frame("eval-pat-00001", t0, critical=True), frame("eval-pat-00002", t0 + MS, critical=True)]
    frames += steady_frames(t0)
    alerts = [alert("i", "eval-pat-00001", t0, 10, metric="spo2", severity="critical"),
              # The instant alert for the second frame is missing; only a windowed one cites it.
              alert("w", "eval-pat-00002", t0 + MS, 7_500, metric="spo2", severity="warning", window_s=30)]
    out, err = run(tmp_path, frames, alerts)
    assert "from the burst: 1 of 2 critical frames (2 accepted); others: 1" in out
    assert "other spo2 warning, 30 s window: 1" in out
    assert e2e(out) == (1, 10.0, 10.0)
    assert "1 windowed alerts came from critical frames" in err


def test_no_alerts_at_all_is_reported(tmp_path):
    t0 = 7_000_000_000_000
    frames = [frame("eval-pat-00001", t0, critical=True)] + steady_frames(t0)
    out, err = run(tmp_path, frames, [])
    assert "alerts via" not in out
    assert "no alerts were recorded, though 1 critical frames were sent" in err


def rate(out):
    m = re.search(r"steady-state accepted rate: ([\d.]+) frames/s over (\d+) s", out)
    return float(m[1]), int(m[2])


def test_the_steady_part_leaves_out_the_ramp(tmp_path):
    # 60 s of frames, 10 a second; all rejected during a 30 s ramp-up (#16),
    # accepted after. Without the ramp, the steady part (from 20 s in) would
    # include 10 s of rejected frames.
    t0 = 7_000_000_000_000
    frames = [frame("eval-pat-00001", t0 + i * 100 * MS, status=503 if i < 300 else 202) for i in range(600)]
    out, _ = run(tmp_path, frames, [], window="0 60 30")
    accepted, span = rate(out)
    assert span == 10
    assert abs(accepted - 10.0) < 1.0


def test_an_old_window_has_no_ramp(tmp_path):
    t0 = 7_000_000_000_000
    frames = [frame("eval-pat-00001", t0 + i * 100 * MS) for i in range(600)]
    out, _ = run(tmp_path, frames, [], window="0 60")
    assert rate(out)[1] == 40


def test_dropped_frames_are_counted(tmp_path):
    # Frames sent at a nanosecond offset: the stored rows keep only the
    # microsecond, truncated, as the backend does.
    t0 = 8_000_000_000_123
    frames = [frame("eval-pat-00001", t0 + i * 10_000 * MS, critical=i == 0) for i in range(5)]
    for i, f in enumerate(frames):
        f["seq"] = i + 1
    frames[3]["status"] = None   # timed out, but stored anyway
    frames[4]["status"] = 503    # refused, and not stored
    row = lambda f: (f["device_id"], f["seq"], f["sent_at_ns"] // 1000)
    # frames[1] was accepted but isn't stored; a row from another run matches nothing.
    stored = [row(frames[0]), row(frames[2]), row(frames[3]), ("eval-dev-00001", 1, 1)]
    out, err = run(tmp_path, frames, [], stored=stored)
    assert ("stored rows: 4; accepted and stored 2; accepted but not stored (dropped) 1 (33.3333%); "
            "unanswered or failed but stored 1; unanswered or failed and not stored 1") in out
    assert "1 accepted frames weren't stored, the first and last sent: eval-dev-00001 seq 2" in err
    assert "1 stored rows match no frame" in err


def test_no_stored_csv_no_dropped_count(tmp_path):
    t0 = 9_000_000_000_000
    out, _ = run(tmp_path, [frame("eval-pat-00001", t0, critical=True)] + steady_frames(t0), [])
    assert "stored rows" not in out


def test_an_empty_export_is_flagged(tmp_path):
    t0 = 9_100_000_000_000
    out, err = run(tmp_path, [frame("eval-pat-00001", t0)] + steady_frames(t0), [], stored=[])
    assert "accepted but not stored (dropped) 3 (100.0000%)" in out
    assert "stored.csv is empty, though frames were accepted" in err


def test_a_cut_off_export_stops_analyze(tmp_path):
    t0 = 9_200_000_000_000
    res, raw = tmp_path / "res", tmp_path / "raw"
    for p in (res, raw):
        p.mkdir()
    (raw / "frames.jsonl").write_text("".join(json.dumps(f) + "\n" for f in [frame("eval-pat-00001", t0)] + steady_frames(t0)))
    for name, text in (("alerts.jsonl", ""), ("window", "0 1\n"), ("prom.jsonl", ""), ("stats.jsonl", ""),
                       ("stored.csv", "eval-dev-00009,1,25000000000\neval-dev-00009,1")):
        (res / name).write_text(text)
    out = subprocess.run([sys.executable, "-I", str(ANALYZE), str(res), str(raw)], capture_output=True, text=True)
    assert out.returncode != 0
    assert "stored.csv line 2 isn't device_id,seq,sent_at microseconds" in out.stderr


def test_repeated_frames_are_reported(tmp_path):
    t0 = 9_300_000_000_000
    frames = [frame("eval-pat-00001", t0)] + steady_frames(t0) + steady_frames(t0)[:1]
    frames[-1] = dict(frames[-1], status=None)   # a repeat that timed out: the accepted copy counts
    row = lambda f: (f["device_id"], f["seq"], f["sent_at_ns"] // 1000)
    out, err = run(tmp_path, frames, [], stored=[row(f) for f in frames[:3]])
    assert "accepted and stored 3; accepted but not stored (dropped) 0" in out
    assert "1 frames repeat another's device, seq and sent_at" in err
