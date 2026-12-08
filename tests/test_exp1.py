"""results/phase3-local/tools/exp1.py and clock-offsets.py: Experiment 1's
matching of the burst's alerts with the phone's receipts (#26)."""

import json
import os
import socket
import struct
import subprocess
import sys
import threading
import time
import xml.etree.ElementTree as ET
from pathlib import Path

TOOLS = Path(__file__).resolve().parents[1] / "results" / "phase3-local" / "tools"
MS = 1_000_000
US = 1_000


def aid(name):
    """A 32-hex alert ID, as the backend makes them."""
    return name.encode().hex().ljust(32, "0")[:32]


def frame(pid, sent, critical=False):
    return {"device_id": pid.replace("pat", "dev"), "patient_id": pid, "seq": 1, "sent_at_ns": sent,
            "critical": critical, "status": 202, "error": None, "rtt_ms": 5.0}


def alert(name, pid, sent, detected_ms=3, **kind):
    return {"source": "kafka", "alert_id": aid(name), "patient_id": pid, "sent_ns": sent, "ingested_ns": sent + MS,
            "consumed_ns": sent + 2 * MS, "detected_ns": sent + detected_ms * MS, "received_ns": sent + 5 * MS,
            "metric": "spo2", "severity": "critical", **kind}


def hops(name, sent_ns, received_ms, recipient="1", delivery="foreground"):
    """A receipts.csv row: hops 1, 2, 3 and 10 ms after sent, received after received_ms."""
    s = sent_ns // US
    received = "" if received_ms is None else str(s + received_ms * 1000)
    return [aid(name), str(s), str(s + 1000), str(s + 2000), str(s + 3000), str(s + 10_000),
            recipient if received else "", received, delivery if received else ""]


def run(tmp_path, frames, alerts, receipts, clock=None, check=True):
    res, raw = tmp_path / "res", tmp_path / "raw"
    res.mkdir()
    raw.mkdir()
    (raw / "frames.jsonl").write_text("".join(json.dumps(f) + "\n" for f in frames))
    (res / "alerts.jsonl").write_text("".join(json.dumps(a) + "\n" for a in alerts))
    (res / "receipts.csv").write_text("".join(",".join(r) + "\n" for r in receipts))
    if clock is not None:
        (res / "clock.jsonl").write_text("".join(json.dumps(c) + "\n" for c in clock))
    out = subprocess.run([sys.executable, "-I", str(TOOLS / "exp1.py"), str(res), str(raw)],
                         capture_output=True, text=True, check=check)
    return out, res


def burst(t0, n):
    pids = [f"eval-pat-{i:05d}" for i in range(1, n + 1)]
    frames = [frame(p, t0 + i * 500 * MS, critical=True) for i, p in enumerate(pids)]
    frames.append(frame("eval-pat-09999", t0 + 60_000 * MS))
    return pids, frames


def test_burst_alerts_are_timed_to_the_phone(tmp_path):
    t0 = 1_000_000_000_000_000
    pids, frames = burst(t0, 4)
    sent = [f["sent_at_ns"] for f in frames[:4]]
    alerts = [alert(f"a{i}", p, sent[i]) for i, p in enumerate(pids)]
    # A windowed alert for a critical frame and another alert aren't the burst's.
    alerts += [alert("w", pids[0], sent[0], window_s=30), alert("x", "eval-pat-09999", t0 + 60_000 * MS)]
    receipts = [hops("a0", sent[0], 100), hops("a1", sent[1], 200, delivery="background"),
                hops("a2", sent[2], 300), hops("a3", sent[3], None),  # no phone reported a3
                hops("w", sent[0], 7_600), hops("x", t0 + 60_000 * MS, 50)]
    out, res = run(tmp_path, frames, alerts, receipts)
    assert "4 burst alerts for 4 critical frames; 3 with a receipt, 1 without, 0 not in receipts.csv" in out.stdout
    assert "no clock.jsonl" in out.stdout
    assert "1 burst alerts have no receipt" in out.stderr
    e2e = [l for l in out.stdout.splitlines() if "END TO END" in l][0]
    assert "n=    3" in e2e and "p50=   200.0" in e2e and "max=   300.0" in e2e
    fcm = [l for l in out.stdout.splitlines() if l.strip().startswith("dispatched → received")][0]
    assert "p50=   190.0" in fcm
    assert "background: end to end" in out.stdout
    assert "target: p99 298 ms against 800 ms: met; FCM (dispatched -> received) is 95% of the mean end to end" \
        in out.stdout
    rows = (res / "exp1.csv").read_text().splitlines()
    # Every burst alert has a row, the one without a receipt too.
    assert len(rows) == 5 and rows[0].startswith("alert_id,status,sent,ingested,consumed,detected,dispatched,")
    assert sum(",no receipt," in r for r in rows) == 1
    for svg in ("exp1-latency.svg", "exp1-hops.svg"):
        ET.parse(res / svg)  # well-formed
        assert "nan" not in (res / svg).read_text()
    assert "p99 298 ms" in (res / "exp1-latency.svg").read_text()


def test_the_phones_clock_is_corrected(tmp_path):
    t0 = 2_000_000_000_000_000
    pids, frames = burst(t0, 2)
    sent = [f["sent_at_ns"] for f in frames[:2]]
    alerts = [alert(f"a{i}", p, sent[i]) for i, p in enumerate(pids)]
    # The phone is 40 ms ahead of the host, and the host 10 ms ahead of NTP,
    # then 44 and 10 after the run: a 52 ms correction, spread over 4 ms.
    # Each measurement is good to 1.5 ms at most, so what's left is within
    # half the spread (2 ms) plus 1.5 ms.
    clock = [{"label": "before", "phone_minus_host_ms": 40, "phone_error_ms": 1, "host_minus_ntp_ms": 10,
              "host_error_ms": 0.5},
             {"label": "after", "phone_minus_host_ms": 44, "phone_error_ms": 0.5, "host_minus_ntp_ms": 10,
              "host_error_ms": 0.5}]
    out, _ = run(tmp_path, frames, alerts, [hops("a0", sent[0], 252), hops("a1", sent[1], 352)], clock)
    assert "corrected by -52.0 ms" in out.stdout and "within ±3.5 ms" in out.stdout
    assert "doesn't have both a before and an after" not in out.stderr
    e2e = [l for l in out.stdout.splitlines() if "END TO END" in l][0]
    assert "p50=   250.0" in e2e


def test_several_recipients_use_the_earliest(tmp_path):
    t0 = 3_000_000_000_000_000
    pids, frames = burst(t0, 1)
    sent = frames[0]["sent_at_ns"]
    receipts = [hops("a0", sent, 500, recipient="1"), hops("a0", sent, 120, recipient="2")]
    out, _ = run(tmp_path, frames, [alert("a0", pids[0], sent)], receipts)
    assert "2 staff members reported receipts" in out.stderr
    assert "max=   120.0" in [l for l in out.stdout.splitlines() if "END TO END" in l][0]


def test_a_cut_off_export_stops_it(tmp_path):
    t0 = 4_000_000_000_000_000
    pids, frames = burst(t0, 1)
    sent = frames[0]["sent_at_ns"]
    for bad in (hops("a0", sent, 100)[:5], ["x" * 32] + hops("a0", sent, 100)[1:],
                hops("a0", sent, 100)[:8] + ["sideways"], hops("a0", sent, 100)[:7] + ["²", "foreground"]):
        out, _ = run(tmp_path, frames, [alert("a0", pids[0], sent)], [bad], check=False)
        assert out.returncode != 0 and "receipts.csv line 1 isn't alert_id," in out.stderr, bad
        for f in tmp_path.iterdir():
            subprocess.run(["rm", "-r", str(f)], check=True)


def test_no_receipt_at_all_stops_it(tmp_path):
    t0 = 5_000_000_000_000_000
    pids, frames = burst(t0, 1)
    sent = frames[0]["sent_at_ns"]
    out, _ = run(tmp_path, frames, [alert("a0", pids[0], sent)], [hops("a0", sent, None)], check=False)
    assert out.returncode != 0 and "no burst alert has a receipt" in out.stderr


def test_burst_alerts_are_chosen_as_analyze_does(tmp_path):
    t0 = 6_000_000_000_000_000
    pids, frames = burst(t0, 3)
    sent = [f["sent_at_ns"] for f in frames[:3]]
    alerts = [
        # Two instant rules on one frame: the earlier detected is the burst's.
        alert("late", pids[0], sent[0], detected_ms=9), alert("early", pids[0], sent[0], detected_ms=2),
        # A repeat of an alert on the topic counts once; the live feed's copy not at all.
        alert("b", pids[1], sent[1]), alert("b", pids[1], sent[1]), dict(alert("c", pids[2], sent[2]), source="live"),
    ]
    receipts = [hops("late", sent[0], 900), hops("early", sent[0], 100), hops("b", sent[1], 200),
                hops("c", sent[2], 300)]
    out, res = run(tmp_path, frames, alerts, receipts)
    assert "2 burst alerts for 3 critical frames; 2 with a receipt" in out.stdout
    csv_text = (res / "exp1.csv").read_text()
    assert aid("early") in csv_text and aid("late") not in csv_text and aid("c") not in csv_text


def test_a_burst_alert_missing_from_the_export_is_reported(tmp_path):
    t0 = 7_000_000_000_000_000
    pids, frames = burst(t0, 2)
    sent = [f["sent_at_ns"] for f in frames[:2]]
    alerts = [alert(f"a{i}", p, sent[i]) for i, p in enumerate(pids)]
    out, res = run(tmp_path, frames, alerts, [hops("a0", sent[0], 150)],
                   clock=[{"label": "before", "phone_minus_host_ms": 5, "host_minus_ntp_ms": 0}])
    assert "1 with a receipt, 0 without, 1 not in receipts.csv" in out.stdout
    assert "1 burst alerts aren't in receipts.csv" in out.stderr
    assert "doesn't have both a before and an after" in out.stderr
    assert ",not exported," in (res / "exp1.csv").read_text()


def test_a_hop_without_times_is_left_out_of_the_chart(tmp_path):
    t0 = 8_000_000_000_000_000
    pids, frames = burst(t0, 2)
    sent = [f["sent_at_ns"] for f in frames[:2]]
    receipts = [hops(f"a{i}", sent[i], 100 + i) for i in range(2)]
    for r in receipts:
        r[2] = ""  # no ingested time
    out, res = run(tmp_path, frames, [alert(f"a{i}", p, sent[i]) for i, p in enumerate(pids)], receipts)
    assert "nan" not in (res / "exp1-hops.svg").read_text()
    assert "sent → ingested" not in (res / "exp1-hops.svg").read_text()
    assert "END TO END" in out.stdout


# clock-offsets.py, with a fake adb and a fake SNTP server on localhost.

def fake_adb(tmp_path, ahead_ms):
    adb = tmp_path / "adb"
    adb.write_text(f"#!{sys.executable}\nimport time\nprint(time.time_ns() + {ahead_ms} * 1_000_000)\n")
    adb.chmod(0o755)
    return adb


def fake_ntp(ahead_ms, echo=True, stratum=2):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.bind(("127.0.0.1", 0))

    def ntp(ns):
        secs, rest = divmod(ns, 1_000_000_000)
        return struct.pack("!II", secs + 2_208_988_800, rest * 2 ** 32 // 1_000_000_000)

    def serve():
        while True:
            try:
                req, addr = s.recvfrom(48)
            except OSError:
                return
            now = time.time_ns() + ahead_ms * 1_000_000
            resp = bytearray(48)
            resp[0] = 0x24  # version 4, mode 4 (server)
            resp[1] = stratum
            if echo:
                resp[24:32] = req[40:48]  # the request's transmit time, as originate
            resp[32:40] = ntp(now)
            resp[40:48] = ntp(now)
            s.sendto(bytes(resp), addr)

    threading.Thread(target=serve, daemon=True).start()
    return s


def test_clock_offsets_are_measured(tmp_path):
    srv = fake_ntp(ahead_ms=-25)  # the host is 25 ms ahead of the server
    try:
        out = subprocess.run([sys.executable, "-I", str(TOOLS / "clock-offsets.py"), str(tmp_path), "before",
                              "--adb", str(fake_adb(tmp_path, 300)), "--ntp", "127.0.0.1",
                              "--ntp-port", str(srv.getsockname()[1])], capture_output=True, text=True, check=True)
    finally:
        srv.close()
    m = json.loads((tmp_path / "clock.jsonl").read_text())
    assert m["label"] == "before"
    # Within the fake adb's start-up time, and a loopback round trip.
    assert abs(m["phone_minus_host_ms"] - 300) < m["phone_error_ms"] + 1
    assert abs(m["host_minus_ntp_ms"] - 25) < m["host_error_ms"] + 1
    assert json.loads(out.stdout) == m


def test_a_failed_adb_stops_clock_offsets(tmp_path):
    adb = tmp_path / "adb"
    adb.write_text("#!/bin/sh\necho 'error: no devices/emulators found' >&2\nexit 1\n")
    adb.chmod(0o755)
    out = subprocess.run([sys.executable, "-I", str(TOOLS / "clock-offsets.py"), str(tmp_path), "after",
                          "--adb", str(adb)], capture_output=True, text=True)
    assert out.returncode != 0 and "is the emulator running" in out.stderr
    assert not os.path.exists(tmp_path / "clock.jsonl")


def test_unmatched_and_kiss_of_death_replies_are_dropped(tmp_path):
    for srv in (fake_ntp(0, echo=False), fake_ntp(0, stratum=0)):
        try:
            out = subprocess.run([sys.executable, "-I", str(TOOLS / "clock-offsets.py"), str(tmp_path), "before",
                                  "--adb", str(fake_adb(tmp_path, 0)), "--ntp", "127.0.0.1",
                                  "--ntp-port", str(srv.getsockname()[1])], capture_output=True, text=True,
                                 timeout=60)
        finally:
            srv.close()
        assert out.returncode != 0 and "no SNTP reply" in out.stderr
