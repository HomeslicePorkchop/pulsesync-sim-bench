import asyncio
from collections.abc import AsyncIterator, Callable

import pytest
from aiohttp.test_utils import TestClient, TestServer

from conftest import FakeIngest, Running
from pulsesync_sim.control import create_app, is_loopback_host
from pulsesync_sim.simulator import MAX_CONCURRENT_BURSTS


@pytest.fixture
async def control(
    ingest: FakeIngest, start_sim: Callable[..., Running]
) -> AsyncIterator[tuple[TestClient, Running]]:
    running = start_sim(url=ingest.url, devices=3, rate_hz=20.0)
    client = TestClient(TestServer(create_app(running.simulator)))
    await client.start_server()
    try:
        yield client, running
    finally:
        await client.close()


async def test_status(control: tuple[TestClient, Running]) -> None:
    client, _ = control
    resp = await client.get("/status")
    assert resp.status == 200
    body = await resp.json()
    assert body["devices"] == 3
    assert body["silent"] == []


async def test_inject_command_produces_critical_frame(
    control: tuple[TestClient, Running], ingest: FakeIngest
) -> None:
    client, running = control
    resp = await client.post("/inject", json={"devices": ["sim-dev-00003"]})
    assert resp.status == 200
    assert await resp.json() == {"injected": ["sim-dev-00003"], "count": 1}
    for _ in range(100):
        if running.simulator.stats.critical_sent:
            break
        await asyncio.sleep(0.02)
    critical = [f for f in ingest.frames if f.spo2_percent < 90]
    assert [f.device_id for f in critical] == ["sim-dev-00003"]


async def test_inject_with_empty_body_picks_a_device(control: tuple[TestClient, Running]) -> None:
    client, _ = control
    resp = await client.post("/inject", headers={"Content-Type": "application/json"})
    assert resp.status == 200
    assert len((await resp.json())["injected"]) == 1


async def test_burst_command(control: tuple[TestClient, Running]) -> None:
    client, running = control
    resp = await client.post("/burst", json={"count": 3, "interval_s": 0})
    assert resp.status == 202
    for _ in range(100):
        if running.simulator.stats.critical_sent == 3:
            break
        await asyncio.sleep(0.02)
    assert running.simulator.stats.critical_sent == 3


async def test_silence_and_resume_commands(control: tuple[TestClient, Running]) -> None:
    client, running = control
    resp = await client.post("/silence", json={"devices": ["sim-dev-00001", "sim-dev-00002"]})
    assert await resp.json() == {"silenced": ["sim-dev-00001", "sim-dev-00002"]}
    assert (await (await client.get("/status")).json())["silent"] == ["sim-dev-00001", "sim-dev-00002"]
    resp = await client.post("/resume", json={"devices": ["sim-dev-00001"]})
    assert await resp.json() == {"resumed": ["sim-dev-00001"]}
    assert running.simulator.devices["sim-dev-00002"].silent
    assert not running.simulator.devices["sim-dev-00001"].silent


@pytest.mark.parametrize(
    ("path", "body", "status"),
    [
        ("/inject", {"devices": ["nope"]}, 404),
        ("/inject", {"devices": "sim-dev-00001"}, 400),
        ("/inject", {"devices": []}, 400),
        ("/inject", {"count": 0}, 400),
        ("/inject", {"count": True}, 400),
        ("/inject", [1, 2], 400),
        ("/burst", {}, 400),
        ("/burst", {"count": 2, "interval_s": -1}, 400),
        ("/burst", {"count": 2, "interval_s": "1"}, 400),
        ("/burst", {"count": 2, "devices": ["nope"]}, 404),
        ("/burst", {"count": 10**9}, 400),
        ("/burst", {"count": 2, "interval_s": 3601}, 400),
        ("/burst", {"count": 2, "interval_s": 1e300}, 400),
        ("/inject", {"count": 10**9}, 400),
        ("/silence", {}, 400),
        ("/silence", {"devices": ["nope"]}, 404),
        ("/resume", {"devices": [1]}, 400),
    ],
)
async def test_rejects_bad_requests(
    control: tuple[TestClient, Running], path: str, body: object, status: int
) -> None:
    client, _ = control
    resp = await client.post(path, json=body)
    assert resp.status == status
    assert "error" in await resp.json()


@pytest.mark.parametrize(
    "data",
    [
        b"not json",
        b'{"count": 1}\xff',  # invalid UTF-8
        b'{"count": ' + b"9" * 5000 + b"}",  # integer too long to parse
        b'{"count": 1, "interval_s": NaN}',
        b'{"count": 1, "interval_s": Infinity}',
        b'{"count": 1, "interval_s": ' + b"1" * 400 + b"}",  # integer too large for a float
        b"[" * 200_000,  # nesting deep enough to overflow the parser
    ],
)
async def test_rejects_malformed_bodies(control: tuple[TestClient, Running], data: bytes) -> None:
    client, _ = control
    resp = await client.post("/burst", data=data, headers={"Content-Type": "application/json"})
    assert resp.status == 400
    assert "error" in await resp.json()


async def test_rejects_unknown_charset(control: tuple[TestClient, Running]) -> None:
    client, _ = control
    resp = await client.post("/inject", data=b"{}", headers={"Content-Type": "application/json; charset=foo"})
    assert resp.status == 400
    assert "error" in await resp.json()


@pytest.mark.parametrize("content_type", [None, "text/plain", "application/x-www-form-urlencoded"])
async def test_requires_json_content_type(
    control: tuple[TestClient, Running], content_type: str | None
) -> None:
    # Browsers send these cross-origin without a CORS preflight.
    client, running = control
    headers = {"Content-Type": content_type} if content_type else {}
    resp = await client.post("/silence", data='{"devices": ["sim-dev-00001"]}', headers=headers)
    assert resp.status == 415
    assert not running.simulator.devices["sim-dev-00001"].silent


@pytest.mark.parametrize("host", ["evil.example:8090", "evil.example", "192.168.1.5:8090"])
async def test_rejects_non_loopback_host(control: tuple[TestClient, Running], host: str) -> None:
    # A DNS-rebinding page reaches the API with its own name in Host.
    client, _ = control
    resp = await client.get("/status", headers={"Host": host})
    assert resp.status == 403


@pytest.mark.parametrize(
    "host", ["localhost:8090", "LOCALHOST", "127.0.0.1:8090", "127.0.0.2:8090", "[::1]:8090"]
)
async def test_accepts_loopback_host(control: tuple[TestClient, Running], host: str) -> None:
    client, _ = control
    resp = await client.get("/status", headers={"Host": host})
    assert resp.status == 200


async def test_allowed_hosts(ingest: FakeIngest, start_sim: Callable[..., Running]) -> None:
    running = start_sim(url=ingest.url, devices=1)
    app = create_app(running.simulator, allowed_hosts=["Sim-Box.lan", "192.168.1.5", "[fd00::5]"])
    client = TestClient(TestServer(app))
    await client.start_server()
    try:
        for host in ("sim-box.lan:8090", "192.168.1.5:8090", "[fd00::5]:8090", "127.0.0.1"):
            assert (await client.get("/status", headers={"Host": host})).status == 200, host
        assert (await client.get("/status", headers={"Host": "evil.example"})).status == 403
    finally:
        await client.close()


@pytest.mark.parametrize(
    ("host", "loopback"),
    [("127.0.0.1", True), ("localhost", True), ("::1", True), ("[::1]", True), ("127.0.0.2", True),
     ("0.0.0.0", False), ("192.168.1.5", False), ("sim-box.lan", False)],
)
def test_is_loopback_host(host: str, loopback: bool) -> None:
    assert is_loopback_host(host) is loopback


async def test_cancel_bursts(control: tuple[TestClient, Running]) -> None:
    client, running = control
    for _ in range(MAX_CONCURRENT_BURSTS):
        await client.post("/burst", json={"count": 2, "interval_s": 60})
    resp = await client.post("/burst/cancel", headers={"Content-Type": "application/json"})
    assert await resp.json() == {"cancelled": MAX_CONCURRENT_BURSTS}
    assert running.simulator.status()["bursts_running"] == 0
    resp = await client.post("/burst", json={"count": 2, "interval_s": 60})
    assert resp.status == 202
    # Like every POST, cancel requires the JSON content type.
    resp = await client.post("/burst/cancel", headers={"Content-Type": "text/plain"})
    assert resp.status == 415


async def test_too_many_bursts(control: tuple[TestClient, Running]) -> None:
    client, _ = control
    for _ in range(MAX_CONCURRENT_BURSTS):
        resp = await client.post("/burst", json={"count": 2, "interval_s": 60})
        assert resp.status == 202
    resp = await client.post("/burst", json={"count": 2, "interval_s": 60})
    assert resp.status == 429
