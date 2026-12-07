"""Runs N simulated devices, each posting one frame per period to ingest."""

from __future__ import annotations

import asyncio
import itertools
import logging
import math
import random
import time
from collections.abc import Iterable
from dataclasses import dataclass

import aiohttp

from pulsesync_sim.device import Device
from pulsesync_sim.framelog import FrameLog

log = logging.getLogger(__name__)

PROTOBUF_CONTENT_TYPE = "application/x-protobuf"

# Upper bounds on critical frames per command, queued per device, on burst
# spacing and on bursts running at once, so a bad command can't make devices
# send critical frames indefinitely or hold every burst slot for good.
MAX_CRITICAL_COUNT = 1_000_000
MAX_PENDING_CRITICAL = 1_000_000
MAX_BURST_INTERVAL_S = 3600.0
MAX_CONCURRENT_BURSTS = 16


class BurstLimitError(Exception):
    """Raised when MAX_CONCURRENT_BURSTS bursts are already running."""


@dataclass(frozen=True)
class SimulatorConfig:
    url: str
    devices: int = 100
    rate_hz: float = 1.0
    api_key: str | None = None
    # Kong's key-auth plugin reads the key from this header by default.
    api_key_header: str = "apikey"
    timeout_s: float = 5.0
    device_prefix: str = "sim"
    seed: int | None = None
    # Seconds over which the devices' first frames are spread (#16). With
    # thousands of devices, starting them all in the first second opens as
    # many connections at once, and the surge times requests out for tens
    # of seconds. 0 (or anything up to one period) spreads them over one
    # period, as always.
    ramp_s: float = 0.0

    def __post_init__(self) -> None:
        if self.devices < 1:
            raise ValueError("devices must be at least 1")
        if not (math.isfinite(self.rate_hz) and self.rate_hz > 0):
            raise ValueError("rate_hz must be a positive finite number")
        if not (math.isfinite(self.timeout_s) and self.timeout_s > 0):
            raise ValueError("timeout_s must be a positive finite number")
        if not (math.isfinite(self.ramp_s) and self.ramp_s >= 0):
            raise ValueError("ramp_s must be a non-negative finite number")


@dataclass
class Stats:
    sent: int = 0
    # Requests that got a 2xx response.
    accepted: int = 0
    # Requests that got a non-2xx response or never completed.
    failed: int = 0
    critical_sent: int = 0


class Simulator:
    def __init__(self, config: SimulatorConfig, frame_log: FrameLog) -> None:
        self.config = config
        self.stats = Stats()
        self._log = frame_log
        self._rng = random.Random(config.seed)
        self.devices: dict[str, Device] = {}
        for i in range(1, config.devices + 1):
            device = Device.create(i, self._rng, config.device_prefix)
            self.devices[device.device_id] = device
        self._bursts: set[asyncio.Task[None]] = set()
        self._session: aiohttp.ClientSession | None = None
        # Devices whose last error was logged with a traceback; repeats are
        # logged at debug level until the device sends cleanly again.
        self._erroring: set[str] = set()

    async def run(self, stop: asyncio.Event) -> None:
        """Stream from every device until ``stop`` is set."""
        headers = {"Content-Type": PROTOBUF_CONTENT_TYPE}
        if self.config.api_key:
            headers[self.config.api_key_header] = self.config.api_key
        connector = aiohttp.TCPConnector(limit=self.config.devices)
        timeout = aiohttp.ClientTimeout(total=self.config.timeout_s)
        async with aiohttp.ClientSession(
            connector=connector, timeout=timeout, headers=headers
        ) as session:
            self._session = session
            tasks = [asyncio.create_task(self._device_loop(d, stop)) for d in self.devices.values()]
            try:
                await stop.wait()
                for burst in self._bursts:
                    burst.cancel()
                # Devices stop before their next tick; let in-flight requests
                # finish so they aren't miscounted as failures.
                await asyncio.wait(tasks, timeout=self.config.timeout_s + 1.0)
            finally:
                for task in [*tasks, *self._bursts]:
                    task.cancel()
                results = await asyncio.gather(*tasks, *self._bursts, return_exceptions=True)
                for result in results:
                    if isinstance(result, Exception):
                        log.error("task failed during shutdown", exc_info=result)
                self._session = None

    # --- Commands -----------------------------------------------------------

    def inject(self, device_ids: Iterable[str] | None = None, count: int = 1) -> list[str]:
        """Make the next ``count`` frames of each device critical.

        With no ``device_ids``, picks one random device that isn't silent.
        The critical frame goes out on the device's next tick.
        """
        _check_count(count)
        if device_ids is None:
            candidates = [d for d in self.devices.values() if not d.silent]
            if not candidates:
                raise ValueError("every device is silent")
            targets = [self._rng.choice(candidates)]
        else:
            targets = self._lookup(device_ids)
        full = [d.device_id for d in targets if d.pending_critical + count > MAX_PENDING_CRITICAL]
        if full:
            raise ValueError(
                f"would queue more than {MAX_PENDING_CRITICAL} critical frames on: {', '.join(full[:10])}"
            )
        for device in targets:
            device.pending_critical += count
        return [d.device_id for d in targets]

    def silence(self, device_ids: Iterable[str]) -> list[str]:
        targets = self._lookup(device_ids)
        for device in targets:
            device.silent = True
        return [d.device_id for d in targets]

    def resume(self, device_ids: Iterable[str]) -> list[str]:
        targets = self._lookup(device_ids)
        for device in targets:
            device.silent = False
        return [d.device_id for d in targets]

    def start_burst(
        self, count: int, interval_s: float, device_ids: Iterable[str] | None = None
    ) -> None:
        """Inject ``count`` critical frames, one every ``interval_s`` seconds,
        rotating through the given devices (all devices by default) and
        skipping silent ones."""
        _check_count(count)
        if not (math.isfinite(interval_s) and 0 <= interval_s <= MAX_BURST_INTERVAL_S):
            raise ValueError(f"interval_s must be between 0 and {MAX_BURST_INTERVAL_S:g}")
        if len(self._bursts) >= MAX_CONCURRENT_BURSTS:
            raise BurstLimitError(f"{MAX_CONCURRENT_BURSTS} bursts are already running")
        targets = self._lookup(device_ids) if device_ids is not None else list(self.devices.values())
        if not targets:
            raise ValueError("no devices to burst")
        task = asyncio.create_task(self._burst(count, interval_s, targets))
        self._bursts.add(task)
        task.add_done_callback(self._bursts.discard)

    def cancel_bursts(self) -> int:
        """Stop every running burst. Critical frames already queued still go out."""
        running = list(self._bursts)
        for task in running:
            task.cancel()
        # Free the slots now rather than when the cancellations are processed,
        # so a burst started right after this isn't refused.
        self._bursts.clear()
        return len(running)

    def status(self) -> dict[str, object]:
        return {
            "devices": len(self.devices),
            "rate_hz": self.config.rate_hz,
            "silent": sorted(d.device_id for d in self.devices.values() if d.silent),
            "pending_critical": sum(d.pending_critical for d in self.devices.values()),
            "bursts_running": len(self._bursts),
            "sent": self.stats.sent,
            "accepted": self.stats.accepted,
            "failed": self.stats.failed,
            "critical_sent": self.stats.critical_sent,
        }

    # --- Internals ----------------------------------------------------------

    def _lookup(self, device_ids: Iterable[str]) -> list[Device]:
        ids = list(dict.fromkeys(device_ids))
        unknown = [i for i in ids if i not in self.devices]
        if unknown:
            raise KeyError(f"unknown device ids: {', '.join(unknown[:10])}")
        return [self.devices[i] for i in ids]

    async def _burst(self, count: int, interval_s: float, targets: list[Device]) -> None:
        rotation = itertools.cycle(targets)
        injected = 0
        while injected < count:
            device = next((d for d in itertools.islice(rotation, len(targets)) if not d.silent), None)
            if device is None:
                log.warning("burst: every target device is silent; waiting")
                # Wait at least a little, so a zero-interval burst doesn't spin.
                await asyncio.sleep(max(interval_s, 0.1))
                continue
            device.pending_critical = min(device.pending_critical + 1, MAX_PENDING_CRITICAL)
            injected += 1
            if injected < count:
                await asyncio.sleep(interval_s)
        log.info("burst: injected %d critical frames", count)

    async def _device_loop(self, device: Device, stop: asyncio.Event) -> None:
        loop = asyncio.get_running_loop()
        period = 1.0 / self.config.rate_hz
        # Spread devices across the period, or the ramp if it's longer, so
        # they don't all send (and connect) at once.
        next_tick = loop.time() + self._rng.uniform(0.0, max(period, self.config.ramp_s))
        while True:
            delay = next_tick - loop.time()
            if delay > 0:
                try:
                    await asyncio.wait_for(stop.wait(), delay)
                except TimeoutError:
                    pass
            # Checked explicitly because a late device skips the wait above,
            # and wait_for with a zero timeout never sees an already-set event.
            if stop.is_set():
                return
            if not device.silent:
                try:
                    await self._send(device)
                except Exception:
                    # Keep the device streaming; a dead loop would look like a
                    # silenced device and be blamed on the backend.
                    self._device_error(device, "unexpected error sending a frame")
            next_tick += period
            # If a slow request put the device more than a period behind,
            # skip the missed ticks instead of sending them all at once.
            if loop.time() > next_tick + period:
                next_tick = loop.time()

    async def _send(self, device: Device) -> None:
        assert self._session is not None
        frame, critical = device.next_frame(time.time_ns())
        body = frame.SerializeToString()
        status: int | None = None
        error: str | None = None
        start = time.perf_counter()
        try:
            # No redirects: they would forward the API key header to another
            # host, and a load generator should count them as failures anyway.
            async with self._session.post(self.config.url, data=body, allow_redirects=False) as resp:
                status = resp.status
                await resp.read()
        except asyncio.CancelledError:
            error = "cancelled"
            raise
        except (aiohttp.ClientError, TimeoutError) as exc:
            error = f"{type(exc).__name__}: {exc}"
        finally:
            ok = status is not None and 200 <= status < 300
            self.stats.sent += 1
            self.stats.accepted += ok
            self.stats.failed += not ok
            self.stats.critical_sent += critical
            # Handled here so a log failure can't replace a propagating
            # CancelledError and keep the device running after a cancel.
            try:
                self._log.record(
                    frame,
                    critical=critical,
                    status=status,
                    error=error,
                    rtt_ms=(time.perf_counter() - start) * 1000.0,
                )
            except Exception:
                self._device_error(device, "failed to write the frame log")
            else:
                self._erroring.discard(device.device_id)

    def _device_error(self, device: Device, what: str) -> None:
        """Log an error from inside an ``except`` block, with a traceback only
        the first time in a row, so a persistent failure doesn't flood the log."""
        if device.device_id in self._erroring:
            log.debug("device %s: %s", device.device_id, what, exc_info=True)
            return
        self._erroring.add(device.device_id)
        log.exception(
            "device %s: %s; repeats are logged at debug level until it recovers",
            device.device_id,
            what,
        )


def _check_count(count: int) -> None:
    if not 1 <= count <= MAX_CRITICAL_COUNT:
        raise ValueError(f"count must be between 1 and {MAX_CRITICAL_COUNT}")
