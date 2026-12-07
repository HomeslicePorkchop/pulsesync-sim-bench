import asyncio
import json
import logging
import time
from collections.abc import Callable
from pathlib import Path

import pytest

from aiohttp import web
from aiohttp.test_utils import TestServer

from conftest import FakeIngest, Running
from pulsesync_sim.simulator import (
    MAX_BURST_INTERVAL_S,
    MAX_CONCURRENT_BURSTS,
    MAX_CRITICAL_COUNT,
    MAX_PENDING_CRITICAL,
    PROTOBUF_CONTENT_TYPE,
    BurstLimitError,
    SimulatorConfig,
)


async def wait_for(condition: Callable[[], bool], timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.02)


def read_log(running: Running) -> list[dict[str, object]]:
    path: Path = running.frame_log.path
    return [json.loads(line) for line in path.read_text().splitlines()]


async def test_streams_100_devices_at_1hz(ingest: FakeIngest, start_sim: Callable[..., Running]) -> None:
    running = start_sim(url=ingest.url, devices=100, rate_hz=1.0)
    await asyncio.sleep(2.5)
    await running.finish()

    per_device = ingest.by_device()
    assert len(per_device) == 100
    for frames in per_device.values():
        # 2.5 s at 1 Hz with a random phase in the first second: 2 or 3 frames.
        assert 2 <= len(frames) <= 3
        assert [f.seq for f in frames] == list(range(1, len(frames) + 1))
        sent = [f.sent_at.ToNanoseconds() for f in frames]
        gaps = [(b - a) / 1e9 for a, b in zip(sent, sent[1:])]
        assert all(0.9 <= g <= 1.1 for g in gaps)
    assert running.simulator.stats.failed == 0


async def test_ramp_spreads_the_first_frames(ingest: FakeIngest, start_sim: Callable[..., Running]) -> None:
    # 200 devices at 1 Hz with a 3 s ramp: the first frames are spread over
    # 3 s, not crowded into the first second (#16).
    running = start_sim(url=ingest.url, devices=200, rate_hz=1.0, ramp_s=3.0)
    await asyncio.sleep(3.5)
    await running.finish()

    firsts = sorted(min(f.sent_at.ToNanoseconds() for f in frames) for frames in ingest.by_device().values())
    assert len(firsts) == 200
    offsets = [(t - firsts[0]) / 1e9 for t in firsts]
    in_first_second = sum(1 for o in offsets if o < 1.0)
    # Uniform over 3 s: about a third start in the first second, the rest later.
    assert in_first_second < 120
    assert offsets[-1] > 2.0
    assert running.simulator.stats.failed == 0


def test_ramp_must_be_non_negative_and_finite() -> None:
    for bad in (-1.0, float("nan"), float("inf")):
        with pytest.raises(ValueError):
            SimulatorConfig(url="http://localhost", ramp_s=bad)


async def test_every_sent_frame_is_logged(ingest: FakeIngest, start_sim: Callable[..., Running]) -> None:
    running = start_sim(url=ingest.url, devices=5, rate_hz=20.0)
    await wait_for(lambda: len(ingest.frames) >= 50)
    await running.finish()

    logged = read_log(running)
    received = {(f.device_id, f.seq): f for f in ingest.frames}
    assert {(e["device_id"], e["seq"]) for e in logged} == set(received)
    for entry in logged:
        frame = received[(entry["device_id"], entry["seq"])]
        assert entry["sent_at_ns"] == frame.sent_at.ToNanoseconds()
        assert entry["sent_at"] == frame.sent_at.ToJsonString()
        assert entry["spo2_percent"] == frame.spo2_percent
        assert entry["status"] == 202
        assert entry["error"] is None


async def test_sends_protobuf_with_api_key_header(ingest: FakeIngest, start_sim: Callable[..., Running]) -> None:
    running = start_sim(url=ingest.url, devices=1, rate_hz=20.0, api_key="k-123")
    await wait_for(lambda: len(ingest.frames) >= 1)
    await running.finish()
    assert ingest.headers[0]["Content-Type"] == PROTOBUF_CONTENT_TYPE
    assert ingest.headers[0]["apikey"] == "k-123"


async def test_failed_sends_are_counted_and_logged(ingest: FakeIngest, start_sim: Callable[..., Running]) -> None:
    ingest.status = 400
    running = start_sim(url=ingest.url, devices=2, rate_hz=20.0)
    await wait_for(lambda: len(ingest.frames) >= 4)
    await running.finish()
    assert running.simulator.stats.accepted == 0
    assert running.simulator.stats.failed == running.simulator.stats.sent
    assert all(e["status"] == 400 for e in read_log(running))


async def test_unreachable_ingest_is_logged_as_error(start_sim: Callable[..., Running]) -> None:
    # Port 9 (discard) is almost never listening, so the connection is refused.
    running = start_sim(url="http://127.0.0.1:9/v1/telemetry", devices=1, rate_hz=20.0)
    await wait_for(lambda: running.simulator.stats.sent >= 2)
    await running.finish()
    entries = read_log(running)
    assert entries and all(e["status"] is None and e["error"] for e in entries)
    # Sequence numbers keep increasing, so lost frames show up as gaps downstream.
    assert [e["seq"] for e in entries][:2] == [1, 2]


async def test_inject_sends_critical_frame_on_next_tick(
    ingest: FakeIngest, start_sim: Callable[..., Running]
) -> None:
    running = start_sim(url=ingest.url, devices=3, rate_hz=20.0)
    await wait_for(lambda: len(ingest.frames) >= 6)
    target = "sim-dev-00002"
    assert running.simulator.inject([target]) == [target]
    await wait_for(lambda: any(f.spo2_percent < 90 for f in ingest.frames))
    await running.finish()

    critical = [f for f in ingest.frames if f.spo2_percent < 90]
    assert [f.device_id for f in critical] == [target]
    assert running.simulator.stats.critical_sent == 1
    assert [e["critical"] for e in read_log(running)].count(True) == 1


async def test_inject_without_devices_picks_one_non_silent(
    ingest: FakeIngest, start_sim: Callable[..., Running]
) -> None:
    running = start_sim(url=ingest.url, devices=3, rate_hz=20.0)
    running.simulator.silence(["sim-dev-00001", "sim-dev-00003"])
    assert running.simulator.inject() == ["sim-dev-00002"]
    running.simulator.silence(["sim-dev-00002"])
    with pytest.raises(ValueError):
        running.simulator.inject()


async def test_burst_sends_n_critical_frames_spread_over_devices(
    ingest: FakeIngest, start_sim: Callable[..., Running]
) -> None:
    running = start_sim(url=ingest.url, devices=4, rate_hz=20.0)
    running.simulator.start_burst(8, interval_s=0.05)
    await wait_for(lambda: running.simulator.stats.critical_sent == 8)
    await running.finish()

    critical = [f for f in ingest.frames if f.spo2_percent < 90]
    assert len(critical) == 8
    counts = {d: sum(f.device_id == d for f in critical) for d in running.simulator.devices}
    assert set(counts.values()) == {2}


async def test_burst_skips_silent_devices(ingest: FakeIngest, start_sim: Callable[..., Running]) -> None:
    running = start_sim(url=ingest.url, devices=3, rate_hz=20.0)
    running.simulator.silence(["sim-dev-00001"])
    running.simulator.start_burst(4, interval_s=0.0)
    await wait_for(lambda: running.simulator.stats.critical_sent == 4)
    await running.finish()
    assert running.simulator.devices["sim-dev-00001"].pending_critical == 0
    assert all(f.device_id != "sim-dev-00001" for f in ingest.frames)


async def test_silent_device_stops_sending_and_resumes_with_next_seq(
    ingest: FakeIngest, start_sim: Callable[..., Running]
) -> None:
    running = start_sim(url=ingest.url, devices=2, rate_hz=20.0)
    quiet = "sim-dev-00001"
    await wait_for(lambda: len(ingest.by_device().get(quiet, [])) >= 2)
    running.simulator.silence([quiet])
    await asyncio.sleep(0.1)  # let any in-flight request land
    before = len(ingest.by_device()[quiet])
    other_before = len(ingest.by_device()["sim-dev-00002"])
    await asyncio.sleep(0.5)
    assert len(ingest.by_device()[quiet]) == before
    assert len(ingest.by_device()["sim-dev-00002"]) >= other_before + 5

    running.simulator.resume([quiet])
    await wait_for(lambda: len(ingest.by_device()[quiet]) > before)
    await running.finish()
    seqs = [f.seq for f in ingest.by_device()[quiet]]
    assert seqs == list(range(1, len(seqs) + 1))


async def test_unknown_devices_raise_key_error(ingest: FakeIngest, start_sim: Callable[..., Running]) -> None:
    running = start_sim(url=ingest.url, devices=2)
    for command in (running.simulator.inject, running.simulator.silence, running.simulator.resume):
        with pytest.raises(KeyError):
            command(["nope"])
    with pytest.raises(KeyError):
        running.simulator.start_burst(1, 0.1, ["nope"])


async def test_stop_is_honoured_when_devices_are_behind(
    ingest: FakeIngest, start_sim: Callable[..., Running]
) -> None:
    # Responses slower than the period keep every device behind schedule.
    ingest.delay = 0.3
    running = start_sim(url=ingest.url, devices=3, rate_hz=10.0, timeout_s=2.0)
    await wait_for(lambda: len(ingest.frames) >= 6)
    stopped_at_ns = time.time_ns()
    running.stop.set()
    started = time.monotonic()
    await running.finish()
    # Frames built before stop may still land; none may be built after it.
    assert max(f.sent_at.ToNanoseconds() for f in ingest.frames) < stopped_at_ns
    # In-flight requests finish (0.3 s) rather than running into the drain timeout.
    assert time.monotonic() - started < 1.0
    assert running.simulator.stats.failed == 0


async def test_device_keeps_streaming_after_unexpected_error(
    ingest: FakeIngest, start_sim: Callable[..., Running]
) -> None:
    running = start_sim(url=ingest.url, devices=1, rate_hz=20.0)
    device = running.simulator.devices["sim-dev-00001"]
    next_frame = device.next_frame
    calls = 0

    def flaky_next_frame(sent_at_ns: int):  # type: ignore[no-untyped-def]
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("boom")
        return next_frame(sent_at_ns)

    device.next_frame = flaky_next_frame  # type: ignore[method-assign]
    await wait_for(lambda: len(ingest.frames) >= 4)
    await running.finish()
    assert calls >= 5


async def test_persistent_errors_log_one_traceback_until_recovery(
    ingest: FakeIngest, start_sim: Callable[..., Running], caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.ERROR, logger="pulsesync_sim")
    running = start_sim(url=ingest.url, devices=1, rate_hz=20.0)
    record = running.frame_log.record
    failing = True

    def maybe_record(*args: object, **kwargs: object) -> None:
        if failing:
            raise OSError("disk full")
        record(*args, **kwargs)  # type: ignore[arg-type]

    running.frame_log.record = maybe_record  # type: ignore[method-assign]
    await wait_for(lambda: len(ingest.frames) >= 6)
    assert len(caplog.records) == 1
    failing = False
    sent = len(ingest.frames)
    await wait_for(lambda: len(ingest.frames) >= sent + 2)
    failing = True
    sent = len(ingest.frames)
    await wait_for(lambda: len(ingest.frames) >= sent + 2)
    await running.finish()
    # One traceback per run of failures: the first, and the first after recovering.
    assert len(caplog.records) == 2
    assert all(r.exc_info for r in caplog.records)


async def test_log_failure_does_not_block_cancellation(
    ingest: FakeIngest, start_sim: Callable[..., Running]
) -> None:
    # Slow responses keep requests in flight, so the cancel lands inside _send.
    ingest.delay = 0.2
    running = start_sim(url=ingest.url, devices=3, rate_hz=20.0)

    def broken_record(*args: object, **kwargs: object) -> None:
        raise OSError("disk full")

    running.frame_log.record = broken_record  # type: ignore[method-assign]
    await wait_for(lambda: len(ingest.frames) >= 3)
    await asyncio.sleep(0.05)
    running.task.cancel()
    # asyncio.wait, unlike wait_for, doesn't wait out a stuck cancellation.
    done, _ = await asyncio.wait({running.task}, timeout=2)
    if not done:
        running.stop.set()  # let the device loops exit so teardown finishes
        pytest.fail("simulator ignored the cancel")
    assert running.task.cancelled()
    running.frame_log.close()


async def test_redirects_are_not_followed(ingest: FakeIngest, start_sim: Callable[..., Running]) -> None:
    elsewhere: list[dict[str, str]] = []

    async def other_host(request: web.Request) -> web.Response:
        elsewhere.append(dict(request.headers))
        return web.Response(status=202)

    app = web.Application()
    app.router.add_post("/", other_host)
    other = TestServer(app)
    await other.start_server()
    try:
        ingest.redirect_to = str(other.make_url("/"))
        running = start_sim(url=ingest.url, devices=1, rate_hz=20.0, api_key="secret")
        await wait_for(lambda: running.simulator.stats.sent >= 2)
        await running.finish()
    finally:
        await other.close()
    assert elsewhere == []
    assert running.simulator.stats.accepted == 0
    assert all(e["status"] == 307 for e in read_log(running))


async def test_duplicate_device_ids_are_counted_once(
    ingest: FakeIngest, start_sim: Callable[..., Running]
) -> None:
    running = start_sim(url=ingest.url, devices=2)
    assert running.simulator.inject(["sim-dev-00001", "sim-dev-00001"]) == ["sim-dev-00001"]
    assert running.simulator.devices["sim-dev-00001"].pending_critical == 1


async def test_command_limits(ingest: FakeIngest, start_sim: Callable[..., Running]) -> None:
    sim = start_sim(url=ingest.url, devices=2).simulator
    for bad in (0, MAX_CRITICAL_COUNT + 1):
        with pytest.raises(ValueError):
            sim.inject(count=bad)
        with pytest.raises(ValueError):
            sim.start_burst(bad, 1.0)
    for bad_interval in (float("nan"), float("inf"), -1.0, MAX_BURST_INTERVAL_S + 1):
        with pytest.raises(ValueError):
            sim.start_burst(1, bad_interval)
    for _ in range(MAX_CONCURRENT_BURSTS):
        sim.start_burst(2, 60.0)
    with pytest.raises(BurstLimitError):
        sim.start_burst(2, 60.0)
    assert sim.cancel_bursts() == MAX_CONCURRENT_BURSTS
    sim.start_burst(2, 60.0)


async def test_pending_critical_is_capped_per_device(
    ingest: FakeIngest, start_sim: Callable[..., Running]
) -> None:
    sim = start_sim(url=ingest.url, devices=2).simulator
    sim.inject(["sim-dev-00001"], count=MAX_PENDING_CRITICAL)
    with pytest.raises(ValueError, match="sim-dev-00001"):
        sim.inject(["sim-dev-00001", "sim-dev-00002"], count=1)
    # Nothing is queued when any target is full.
    assert sim.devices["sim-dev-00002"].pending_critical == 0


@pytest.mark.parametrize(
    "kwargs",
    [{"devices": 0}, {"rate_hz": 0}, {"rate_hz": -1}, {"rate_hz": float("nan")},
     {"rate_hz": float("inf")}, {"timeout_s": 0}, {"timeout_s": float("nan")}],
)
def test_config_rejects_invalid_values(kwargs: dict[str, float]) -> None:
    with pytest.raises(ValueError):
        SimulatorConfig(url="http://x", **kwargs)  # type: ignore[arg-type]
