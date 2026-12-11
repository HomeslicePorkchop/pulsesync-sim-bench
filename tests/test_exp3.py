"""results/ft-gcp/tools/analyze_exp3.py: Experiment 3's recovery, loss and
detection figures (#4)."""

import importlib.util
import json
import re
import subprocess
import sys
from pathlib import Path

TOOL = Path(__file__).resolve().parents[1] / "results" / "ft-gcp" / "tools" / "analyze_exp3.py"
S = 1_000_000_000
MS = 1_000_000

spec = importlib.util.spec_from_file_location("analyze_exp3", TOOL)
exp3 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(exp3)


def test_murmur2_matches_kafka():
    # Kafka's own test vectors (UtilsTest.testMurmur2), as signed ints.
    for word, want in [("21", -973932308), ("foobar", -790332482), ("a-little-bit-long-string", -985981536),
                       ("a-little-bit-longer-string", -1486304829), ("abc", 479470107)]:
        got = exp3.murmur2(word.encode())
        assert (got - 2 ** 32 if got >= 2 ** 31 else got) == want, word


def test_partitions_match_franz_go():
    # data/franz-go-partitions.txt: 100 device IDs (eval and evalb) and the
    # partition franz-go v1.22.3's default partitioner (UniformBytesPartitioner,
    # keyed records, PartitionByBackup) gives each of 12, as ingest produces
    # them.
    pairs = [l.split() for l in (Path(__file__).parent / "data" / "franz-go-partitions.txt").read_text().splitlines()]
    assert len(pairs) == 100
    for dev, p in pairs:
        assert exp3.partition(dev) == int(p), dev


def frame(dev, sent, critical=False, status=202):
    return {"device_id": dev, "patient_id": dev.replace("-dev-", "-pat-"), "seq": 1, "sent_at_ns": sent,
            "critical": critical, "status": status, "error": None, "rtt_ms": 5.0}


def alert(aid, f, consumed_after_ms, detected_after_ms=None, **kind):
    sent = f["sent_at_ns"]
    consumed = sent + consumed_after_ms * MS
    return {"source": "kafka", "alert_id": aid, "patient_id": f["patient_id"], "sent_ns": sent,
            "ingested_ns": sent + MS, "consumed_ns": consumed,
            "detected_ns": consumed + MS if detected_after_ms is None else sent + detected_after_ms * MS,
            "received_ns": consumed + 2 * MS, "metric": "spo2", "severity": "critical", **kind}


def run(tmp_path, frames, alerts, kill=None, silence=None, rebalance=None):
    res, raw = tmp_path / "res", tmp_path / "raw"
    res.mkdir()
    raw.mkdir()
    (raw / "frames.jsonl").write_text("".join(json.dumps(f) + "\n" for f in frames))
    (res / "alerts.jsonl").write_text("".join(json.dumps(a) + "\n" for a in alerts))
    if kill:
        (res / "kill.json").write_text(json.dumps(kill))
    if silence:
        (res / "silence.json").write_text(json.dumps(silence))
    if rebalance:
        (res / "rebalance.txt").write_text(rebalance)
    out = subprocess.run([sys.executable, "-I", str(TOOL), str(res), str(raw)], capture_output=True, text=True,
                         check=True)
    return out.stdout, out.stderr


def test_recovery_loss_and_detection(tmp_path):
    t0 = 1_000 * S
    kill = t0 + 20 * S
    devs = [f"eval-dev-{i:05d}" for i in range(1, 801)]
    # The killed copy owned the even partitions: their frames sent after the
    # kill wait until 2.2 s after it, then are consumed at once.
    orphan = lambda d: exp3.partition(d) % 2 == 0
    frames, alerts = [], []
    for i, d in enumerate(devs):
        f = frame(d, t0 + i * 50 * MS, critical=True)  # one probe every 0.05 s, from 0 to 40 s
        frames.append(f)
        sent = f["sent_at_ns"]
        if i == 7:
            f["status"] = None  # timed out at the client: not counted as lost
            continue
        if i == 600:
            continue  # accepted, but no alert: lost
        # (a dead copy can't consume, so anything it would have consumed
        # after the kill waits too)
        if orphan(d) and kill - 10 * MS < sent < kill + 2200 * MS:
            consumed_ms = (kill + 2200 * MS - sent) / MS + 5
        else:
            consumed_ms = 10
        alerts.append(alert(f"a{i}", f, consumed_ms))
    alerts.append(dict(alerts[0]))  # published twice
    # Silenced devices: d1 before the kill, detected 6 s after its last frame;
    # d2 after it, never detected.
    d1, d2 = "eval-dev-01001", "eval-dev-01002"
    last1, last2 = t0 + 5 * S, t0 + 21 * S
    frames += [frame(d1, last1), frame(d2, last2)]
    alerts.append(dict(alert("d1", frame(d1, last1), 0, detected_after_ms=6_000), metric="device_connection",
                       severity="warning"))
    # A false disconnect: ingest accepted d3's frames every second, but the
    # alert cites its frame at 2 s. d4's requests timed out from 2 s on, so
    # the backend rightly found it silent: not false.
    d3, d4 = "eval-dev-01003", "eval-dev-01004"
    frames += [frame(d3, t0 + j * S) for j in range(2, 40)]
    frames += [frame(d4, t0 + 2 * S)] + [frame(d4, t0 + j * S, status=None) for j in range(3, 12)]
    for d in (d3, d4):
        alerts.append(dict(alert(d, frame(d, t0 + 2 * S), 0, detected_after_ms=7_500), metric="device_connection",
                           severity="warning"))
    silence = {"groups": [{"label": "before the kill", "silenced_ns": last1 - 100 * MS, "devices": [d1]},
                          {"label": "after the kill", "silenced_ns": last2 - 100 * MS, "devices": [d2]}]}
    # The coordinator's log, in UTC: t0 is 1970-01-01 00:16:40.
    rebalance = ("[1970-01-01 00:16:59,000] INFO ... Preparing to rebalance group workers in state "
                 "PreparingRebalance with old generation 1 (reason: Leader re-joining group during Stable)\n"
                 "[1970-01-01 00:17:02,010] INFO ... Preparing to rebalance group workers in state PreparingRebalance "
                 "with old generation 2 (reason: removing member kgo-x on heartbeat expiration.)\n"
                 "[1970-01-01 00:17:02,330] INFO ... Stabilized group workers generation 3 with 1 members.\n")
    out, err = run(tmp_path, frames, alerts, {"target": "workers on app-2", "killed_ns": kill}, silence, rebalance)
    assert ("rebalance of workers (the group coordinator's log): the killed member dropped 2.01 s after the kill, "
            "the group logged stable again 2.33 s after it") in out
    assert "requests failed from 1 s before to 60 s after the kill: 0" in out
    assert "recovery (target 3 s): no earlier than 2.33 s (the group stable again); a stopped partition consumed" in out
    assert "800 critical frames, 799 accepted, 798 raised their alert; lost 1" in out
    assert "alerts published more than once: 1 (1 repeats)" in out
    rec = float(re.search(r"every partition by ([\d.]+) s at the latest", out)[1])
    assert 2.2 <= rec <= 2.4
    assert "12 of 12 partitions had one consumed after the kill" in out
    seen = re.search(r"partitions seen stopped \(.*?\): \[([\d, ]+)\]", out)[1]
    # Only the killed copy's partitions, though not necessarily all of them.
    assert {int(p) for p in seen.split(", ")} <= {p for p in range(12) if p % 2 == 0}
    assert ("detection, before the kill (1 devices, silenced -15.10 s from the kill): last accepted frame -> "
            "detected n=1 min 6.00") in out
    assert "detection, after the kill (1 devices, silenced +0.90 s from the kill)" in out
    assert "not detected 1 (target 10 s: not met)" in out
    assert "disconnects for devices whose requests had timed out, then sent again: 0" in out
    assert "false disconnects (alerts for devices the backend had heard from more recently): 1" in out
    assert err == ""


def test_a_baseline_has_no_recovery(tmp_path):
    t0 = 2_000 * S
    f = frame("eval-dev-00001", t0, critical=True)
    out, _ = run(tmp_path, [f, frame("eval-dev-00002", t0 + 30 * S)], [alert("a", f, 10)])
    assert "nothing killed (baseline)" in out
    assert "recovery" not in out
    assert "lost 0" in out


def test_broker_events_are_read_in_utc(tmp_path):
    f = tmp_path / "rebalance.txt"
    f.write_text("[2026-12-08 02:39:43,975] INFO [GroupCoordinator id=3] Preparing to rebalance group workers in state "
                "PreparingRebalance with old generation 69 (reason: removing member kgo-x on heartbeat expiration.)\n"
                "noise\n[2026-12-08 02:39:44,289] INFO [GroupCoordinator id=3] Stabilized group workers generation 70 "
                 "with 1 members.\n")
    ev = exp3.broker_events(str(f))
    assert [t for t, _ in ev] == [1796697583975000000, 1796697584289000000]


def test_a_kill_without_a_rebalance_log_says_so(tmp_path):
    t0 = 3_000 * S
    f = frame("eval-dev-00001", t0 + 21 * S, critical=True)
    out, _ = run(tmp_path, [frame("eval-dev-00002", t0), f], [alert("a", f, 10)],
                 {"target": "workers on app-2", "killed_ns": t0 + 20 * S})
    assert "rebalance: not in rebalance.txt" in out
    assert "no earlier than the rebalance (not in rebalance.txt)" in out


def test_failed_requests_around_a_vm_stop(tmp_path):
    t0 = 4_000 * S
    kill = t0 + 20 * S
    good = frame("eval-dev-00001", t0, critical=True)
    frames = [good] + [frame(f"eval-dev-{i:05d}", kill + i * 100 * MS, status=502 if i % 2 else None)
                       for i in range(2, 12)]
    rebalance = ("[1970-01-01 01:07:02,000] INFO ... Preparing to rebalance group persist in state PreparingRebalance "
                 "with old generation 4 (reason: removing member kgo-p on heartbeat expiration.)\n"
                 "[1970-01-01 01:07:02,400] INFO ... Stabilized group persist generation 5 with 1 members.\n")
    out, _ = run(tmp_path, frames, [alert("a", good, 10)], {"target": "pulsesync-app-2", "killed_ns": kill},
                 rebalance=rebalance)
    assert "requests failed from 1 s before to 60 s after the kill: 10 (502 5, None 5), sent from +0.20 s to +1.10 s" in out
    assert "rebalance of persist (the group coordinator's log): the killed member dropped 2.00 s after the kill" in out
    assert "rebalance: not in rebalance.txt" in out
