"""Command-line entry point: ``pulsesync-sim`` or ``python -m pulsesync_sim``."""

from __future__ import annotations

import argparse
import asyncio
import logging
import math
import os
import signal
from datetime import UTC, datetime
from pathlib import Path

from aiohttp import web

from pulsesync_sim.control import create_app, is_loopback_host
from pulsesync_sim.framelog import FrameLog
from pulsesync_sim.simulator import MAX_CRITICAL_COUNT, Simulator, SimulatorConfig

log = logging.getLogger("pulsesync_sim")

API_KEY_ENV = "PULSESYNC_API_KEY"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="pulsesync-sim",
        description="Stream synthetic patient telemetry to the PulseSync ingest service. "
        f"The ingest API key, if any, is read from ${API_KEY_ENV}.",
    )
    p.add_argument("--url", default="http://localhost:8000/v1/telemetry",
                   help="ingest endpoint (default: Kong's proxy port, %(default)s)")
    p.add_argument("--devices", type=int, default=100, help="number of devices (default: %(default)s)")
    p.add_argument("--rate", type=float, default=1.0,
                   help="frames per second per device (default: %(default)s)")
    p.add_argument("--api-key-header", default="apikey",
                   help="header carrying the API key (default: %(default)s, Kong key-auth)")
    p.add_argument("--timeout", type=float, default=5.0,
                   help="per-request timeout in seconds (default: %(default)s)")
    p.add_argument("--device-prefix", default="sim",
                   help="prefix for device and patient ids (default: %(default)s)")
    p.add_argument("--seed", type=int, help="random seed, for reproducible vitals")
    p.add_argument("--frame-log", type=Path,
                   help="JSON Lines log of every frame sent (default: logs/frames-<UTC time>.jsonl)")
    p.add_argument("--duration", type=float, help="stop after this many seconds (default: run until Ctrl-C)")
    p.add_argument("--ramp", type=float, default=0.0, metavar="SECONDS",
                   help="spread the devices' first frames, and so their connections, over this many "
                   "seconds instead of one period (default: %(default)s)")
    p.add_argument("--burst", type=int, metavar="N", help="inject N critical frames at startup")
    p.add_argument("--burst-interval", type=float, default=1.0, metavar="SECONDS",
                   help="spacing between burst frames (default: %(default)s)")
    p.add_argument("--control-host", default="127.0.0.1",
                   help="control API bind address (default: %(default)s; the API has no auth)")
    p.add_argument("--control-port", type=int, default=8090,
                   help="control API port, 0 to disable (default: %(default)s)")
    p.add_argument("--allowed-host", action="append", default=[], metavar="HOST",
                   help="extra Host name or address the control API accepts, for a non-loopback "
                   "bind (repeatable; loopback and the bind address are always accepted)")
    p.add_argument("-v", "--verbose", action="store_true", help="debug logging")
    args = p.parse_args(argv)
    if args.devices < 1:
        p.error("--devices must be at least 1")
    for flag, value in [("--rate", args.rate), ("--timeout", args.timeout), ("--duration", args.duration)]:
        if value is not None and not (math.isfinite(value) and value > 0):
            p.error(f"{flag} must be a positive finite number")
    if args.burst is not None and not 1 <= args.burst <= MAX_CRITICAL_COUNT:
        p.error(f"--burst must be between 1 and {MAX_CRITICAL_COUNT}")
    if not (math.isfinite(args.burst_interval) and args.burst_interval >= 0):
        p.error("--burst-interval must be a non-negative finite number")
    if not (math.isfinite(args.ramp) and args.ramp >= 0):
        p.error("--ramp must be a non-negative finite number")
    return args


def control_allowed_hosts(bind: str, extra: list[str]) -> list[str]:
    """Hosts the control API accepts besides loopback: the bind address
    (unless it's a wildcard) plus any ``--allowed-host`` values."""
    hosts = list(extra)
    if bind not in ("0.0.0.0", "::", ""):
        hosts.append(bind)
    return hosts


async def run(args: argparse.Namespace) -> None:
    config = SimulatorConfig(
        url=args.url,
        devices=args.devices,
        rate_hz=args.rate,
        api_key=os.environ.get(API_KEY_ENV) or None,
        api_key_header=args.api_key_header,
        timeout_s=args.timeout,
        device_prefix=args.device_prefix,
        seed=args.seed,
        ramp_s=args.ramp,
    )
    frame_log_path = args.frame_log or Path("logs") / (
        f"frames-{datetime.now(UTC).strftime('%Y%m%dT%H%M%S.%fZ')}.jsonl"
    )
    try:
        frame_log = FrameLog(frame_log_path)
    except FileExistsError as exc:
        if exc.filename is not None and Path(exc.filename) == frame_log_path:
            raise SystemExit(
                f"pulsesync-sim: frame log {frame_log_path} already exists; pick a new --frame-log"
            ) from None
        raise SystemExit(f"pulsesync-sim: cannot create frame log {frame_log_path}: {exc}") from None
    simulator = Simulator(config, frame_log)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    if args.duration is not None:
        loop.call_later(args.duration, stop.set)

    runner: web.AppRunner | None = None
    try:
        if args.control_port:
            allowed = control_allowed_hosts(args.control_host, args.allowed_host)
            if not is_loopback_host(args.control_host):
                log.warning(
                    "control API bound to %s has no authentication; it accepts Host %s besides loopback",
                    args.control_host, ", ".join(allowed) or "nothing",
                )
            runner = web.AppRunner(create_app(simulator, allowed_hosts=allowed), access_log=None)
            await runner.setup()
            await web.TCPSite(runner, args.control_host, args.control_port).start()
            log.info("control API on http://%s:%d", args.control_host, args.control_port)

        log.info("streaming %d devices at %g Hz to %s; logging frames to %s",
                 config.devices, config.rate_hz, config.url, frame_log_path)
        if args.burst:
            simulator.start_burst(args.burst, args.burst_interval)
        await simulator.run(stop)
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)
        if runner is not None:
            await runner.cleanup()
        frame_log.close()
        log.info("stopped: %s", simulator.status())


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    asyncio.run(run(args))
