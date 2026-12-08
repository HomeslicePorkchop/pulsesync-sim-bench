"""clock-offsets.py RESULTS_DIR LABEL: measures how far the Android emulator's
clock is from this host's, and this host's from time.google.com, and appends
one JSON line to RESULTS_DIR/clock.jsonl for exp1.py (Experiment 1, #26).
Run it just before and just after the run, with LABEL before or after.

The phone's received_at is the emulator's clock. The sim VM's sent_at and the
backend's hops follow Google's time servers (the GCP metadata server), which
time.google.com serves too. So phone_minus_host_ms + host_minus_ntp_ms is
how far received_at is ahead of the backend's clocks.

- Phone: `adb shell date +%s%N`, several times; each sample's offset is the
  phone's time minus the midpoint of the host's clock before and after the
  call, and the sample with the shortest round trip is kept. Its error is
  at most half that round trip.
- Host: an SNTP query (RFC 4330) to time.google.com, the same way, with
  the standard offset ((t1 - t0) + (t2 - t3)) / 2. Each request carries a
  random transmit time that the reply must echo, from the server's address;
  unsynchronised servers' and kiss-o'-death replies are dropped.

The host's clock must read finer than 1 ms, or the round trips can't be
timed: on Windows, Python before 3.13 reads it in 15.6 ms steps. Run it with
the repo's Python (uv run python ...), as .python-version pins a newer one.

--adb names the adb binary (default adb on PATH) and -s a device serial;
--ntp the server (default time.google.com, port 123). Nothing is sent to the
phone or the server but these time queries.
"""

import argparse
import json
import os
import secrets
import socket
import struct
import subprocess
import sys
import time

NTP_EPOCH = 2_208_988_800  # seconds from 1900 to 1970
SAMPLES = 8


def phone_offset(adb, serial):
    cmd = [adb] + (["-s", serial] if serial else []) + ["shell", "date", "+%s%N"]
    best = None
    for _ in range(SAMPLES):
        t0 = time.time_ns()
        try:
            out = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
        except (OSError, subprocess.TimeoutExpired) as e:
            sys.exit(f"clock-offsets.py: can't run `{' '.join(cmd)}`: {e}")
        t1 = time.time_ns()
        v = out.stdout.strip()
        if out.returncode != 0 or not (v.isascii() and v.isdigit()) or len(v) < 16:
            sys.exit(f"clock-offsets.py: `{' '.join(cmd)}` gave {v!r} (exit {out.returncode}); "
                     "is the emulator running and adb connected?")
        rtt = t1 - t0
        if best is None or rtt < best[1]:
            best = (int(v) - (t0 + t1) // 2, rtt)
    return best[0] / 1e6, best[1] / 2e6


def clock_step():
    """The smallest step the host's clock reads, in seconds, measured rather
    than taken from time.get_clock_info, which may not say what time_ns()
    actually does."""
    step = None
    for _ in range(20):
        t0 = time.time_ns()
        t1 = time.time_ns()
        while t1 == t0:
            t1 = time.time_ns()
        step = t1 - t0 if step is None else min(step, t1 - t0)
    return step / 1e9


def ntp_time(b, at):
    secs, frac = struct.unpack("!II", b[at:at + 8])
    return (secs - NTP_EPOCH) * 1_000_000_000 + frac * 1_000_000_000 // 2 ** 32


def host_offset(server, port):
    # Resolved once, before timing, so the lookup isn't in a round trip.
    try:
        addr = socket.getaddrinfo(server, port, socket.AF_INET, socket.SOCK_DGRAM)[0][4]
    except OSError as e:
        sys.exit(f"clock-offsets.py: can't resolve {server}: {e}")
    best = None
    for _ in range(SAMPLES):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.settimeout(3)
            req = bytearray(48)
            req[0] = 0x23  # LI 0, version 4, mode 3 (client)
            # A random transmit time, which the reply echoes as its
            # originate time, so a reply can't be one to another request.
            nonce = secrets.token_bytes(8)
            req[40:48] = nonce
            t0 = time.time_ns()
            try:
                s.sendto(req, addr)
                resp, src = s.recvfrom(48)
            except OSError:  # a timeout, or the network
                continue
            t3 = time.time_ns()
        # From the server, a server reply (mode 4) to this request, from a
        # synchronised server (LI isn't 3), and not a kiss-o'-death (stratum
        # 0), with a transmit time.
        if (src[:2] != addr[:2] or len(resp) < 48 or resp[0] & 0x07 != 4 or resp[0] >> 6 == 3
                or resp[1] == 0 or resp[24:32] != nonce or resp[40:48] == bytes(8)):
            continue
        t1, t2 = ntp_time(resp, 32), ntp_time(resp, 40)
        rtt = (t3 - t0) - (t2 - t1)
        off = ((t1 - t0) + (t2 - t3)) // 2
        if rtt >= 0 and (best is None or rtt < best[1]):
            best = (off, rtt)
    if best is None:
        sys.exit(f"clock-offsets.py: no SNTP reply from {server}:{port}")
    # The offset is the server's clock minus the host's; host_minus_ntp is its negative.
    return -best[0] / 1e6, best[1] / 2e6


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("results_dir")
    ap.add_argument("label", choices=["before", "after"])
    ap.add_argument("--adb", default="adb")
    ap.add_argument("-s", dest="serial", default="")
    ap.add_argument("--ntp", default="time.google.com")
    ap.add_argument("--ntp-port", type=int, default=123)
    a = ap.parse_args()
    if not os.path.isdir(a.results_dir):
        sys.exit(f"clock-offsets.py: no directory {a.results_dir}")
    res = clock_step()
    if res > 1e-3:
        sys.exit(f"clock-offsets.py: this Python reads the clock in {res * 1000:.1f} ms steps, too coarse to time "
                 "the round trips; use the repo's Python (uv run python ...)")
    phone, phone_err = phone_offset(a.adb, a.serial)
    host, host_err = host_offset(a.ntp, a.ntp_port)
    m = {"label": a.label, "at": time.time_ns() // 1_000_000_000,
         "phone_minus_host_ms": round(phone, 3), "phone_error_ms": round(phone_err, 3),
         "host_minus_ntp_ms": round(host, 3), "host_error_ms": round(host_err, 3)}
    with open(os.path.join(a.results_dir, "clock.jsonl"), "a") as f:
        f.write(json.dumps(m) + "\n")
    print(json.dumps(m))


if __name__ == "__main__":
    main()
