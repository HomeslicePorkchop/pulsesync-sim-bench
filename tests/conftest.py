from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from pathlib import Path

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from pulsesync.v1.telemetry_pb2 import TelemetryFrame

from pulsesync_sim.framelog import FrameLog
from pulsesync_sim.simulator import Simulator, SimulatorConfig


@dataclass
class FakeIngest:
    """Stands in for the ingest service: decodes and records every frame."""

    url: str
    frames: list[TelemetryFrame] = field(default_factory=list)
    headers: list[dict[str, str]] = field(default_factory=list)
    status: int = 202
    # Seconds to wait before responding, to simulate a slow ingest.
    delay: float = 0.0
    # When set, respond with a 307 redirect to this URL instead.
    redirect_to: str | None = None

    def by_device(self) -> dict[str, list[TelemetryFrame]]:
        out: dict[str, list[TelemetryFrame]] = {}
        for f in self.frames:
            out.setdefault(f.device_id, []).append(f)
        return out


@pytest.fixture
async def ingest() -> AsyncIterator[FakeIngest]:
    fake = FakeIngest(url="")

    async def handle(request: web.Request) -> web.Response:
        fake.frames.append(TelemetryFrame.FromString(await request.read()))
        fake.headers.append(dict(request.headers))
        if fake.delay:
            await asyncio.sleep(fake.delay)
        if fake.redirect_to:
            raise web.HTTPTemporaryRedirect(fake.redirect_to)
        return web.Response(status=fake.status)

    app = web.Application()
    app.router.add_post("/v1/telemetry", handle)
    server = TestServer(app)
    await server.start_server()
    fake.url = str(server.make_url("/v1/telemetry"))
    try:
        yield fake
    finally:
        await server.close()


@dataclass
class Running:
    simulator: Simulator
    stop: asyncio.Event
    task: asyncio.Task[None]
    frame_log: FrameLog

    async def finish(self) -> None:
        self.stop.set()
        await asyncio.wait_for(self.task, timeout=10)
        self.frame_log.close()


@pytest.fixture
async def start_sim(tmp_path: Path) -> AsyncIterator[Callable[..., Running]]:
    started: list[Running] = []

    def start(**kwargs: object) -> Running:
        config = SimulatorConfig(seed=1, **kwargs)  # type: ignore[arg-type]
        frame_log = FrameLog(tmp_path / f"frames-{len(started)}.jsonl")
        sim = Simulator(config, frame_log)
        stop = asyncio.Event()
        running = Running(sim, stop, asyncio.create_task(sim.run(stop)), frame_log)
        started.append(running)
        return running

    yield start
    for running in started:
        if not running.task.done():
            await running.finish()
