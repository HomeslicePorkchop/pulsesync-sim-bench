"""Local HTTP control API for a running simulator.

Endpoints (JSON bodies):

- ``GET  /status``
- ``POST /inject``   ``{"devices": [...]?, "count": 1?}``: next frame(s) critical;
  with no ``devices``, one random non-silent device
- ``POST /burst``    ``{"count": N, "interval_s": S, "devices": [...]?}``
- ``POST /burst/cancel``: stop every running burst
- ``POST /silence``  ``{"devices": [...]}``
- ``POST /resume``   ``{"devices": [...]}``

POST bodies must be sent as ``Content-Type: application/json`` (an empty
body counts as ``{}``). That, plus rejecting ``Host`` headers that aren't
loopback or explicitly allowed, stops web pages in a local browser from
driving the API through cross-site requests or DNS rebinding. The API has no
authentication, so it binds to localhost by default.
"""

from __future__ import annotations

import ipaddress
import json
import math
from collections.abc import Awaitable, Callable, Iterable
from typing import Any

from aiohttp import web

from pulsesync_sim.simulator import MAX_BURST_INTERVAL_S, BurstLimitError, Simulator

SIMULATOR_KEY = web.AppKey("simulator", Simulator)
ALLOWED_HOSTS_KEY = web.AppKey("allowed_hosts", frozenset)


def is_loopback_host(host: str) -> bool:
    """True for ``localhost`` and any loopback IP address (127.0.0.0/8, ::1)."""
    host = normalize_host(host)
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def normalize_host(host: str) -> str:
    """Lower-case a host name and drop IPv6 brackets, as ``request.url.host`` does."""
    return host.strip().lower().removeprefix("[").removesuffix("]")


def create_app(simulator: Simulator, *, allowed_hosts: Iterable[str] = ()) -> web.Application:
    """Build the control app. Requests are accepted only when their ``Host``
    is a loopback address or one of ``allowed_hosts`` (for a non-loopback
    bind, the names and addresses clients use to reach it)."""
    app = web.Application(client_max_size=1024 * 1024, middlewares=[_check_host])
    app[SIMULATOR_KEY] = simulator
    app[ALLOWED_HOSTS_KEY] = frozenset(normalize_host(h) for h in allowed_hosts)
    app.add_routes(
        [
            web.get("/status", _status),
            web.post("/inject", _inject),
            web.post("/burst", _burst),
            web.post("/burst/cancel", _cancel_bursts),
            web.post("/silence", _silence),
            web.post("/resume", _resume),
        ]
    )
    return app


@web.middleware
async def _check_host(
    request: web.Request, handler: Callable[[web.Request], Awaitable[web.StreamResponse]]
) -> web.StreamResponse:
    host = request.url.host or ""
    if not (is_loopback_host(host) or normalize_host(host) in request.app[ALLOWED_HOSTS_KEY]):
        raise web.HTTPForbidden(
            text=json.dumps({"error": "Host must be a loopback address or an allowed host"}),
            content_type="application/json",
        )
    return await handler(request)


async def _status(request: web.Request) -> web.Response:
    return web.json_response(request.app[SIMULATOR_KEY].status())


async def _inject(request: web.Request) -> web.Response:
    body = await _json_body(request)
    devices = _device_list(body, required=False)
    count = _positive_int(body, "count", default=1)
    injected = _call(request.app[SIMULATOR_KEY].inject, devices, count)
    return web.json_response({"injected": injected, "count": count})


async def _burst(request: web.Request) -> web.Response:
    body = await _json_body(request)
    count = _positive_int(body, "count")
    interval_s = _interval(body.get("interval_s", 1.0))
    devices = _device_list(body, required=False)
    _call(request.app[SIMULATOR_KEY].start_burst, count, interval_s, devices)
    return web.json_response({"count": count, "interval_s": interval_s}, status=202)


async def _cancel_bursts(request: web.Request) -> web.Response:
    await _json_body(request)  # enforces the JSON content type
    return web.json_response({"cancelled": request.app[SIMULATOR_KEY].cancel_bursts()})


async def _silence(request: web.Request) -> web.Response:
    devices = _device_list(await _json_body(request), required=True)
    return web.json_response({"silenced": _call(request.app[SIMULATOR_KEY].silence, devices)})


async def _resume(request: web.Request) -> web.Response:
    devices = _device_list(await _json_body(request), required=True)
    return web.json_response({"resumed": _call(request.app[SIMULATOR_KEY].resume, devices)})


# --- Helpers ----------------------------------------------------------------


async def _json_body(request: web.Request) -> dict[str, Any]:
    # Requiring the JSON content type even for an empty body means a browser
    # must send a CORS preflight first, which this API never answers.
    if request.content_type != "application/json":
        raise web.HTTPUnsupportedMediaType(
            text=json.dumps({"error": "Content-Type must be application/json"}),
            content_type="application/json",
        )
    if not request.can_read_body:
        return {}
    try:
        body = await request.json()
    # ValueError: bad JSON, bad UTF-8, or an integer too long to parse.
    # RecursionError: deeply nested arrays. LookupError: unknown charset.
    except (ValueError, RecursionError, LookupError):
        raise _bad_request("body must be valid JSON") from None
    if not isinstance(body, dict):
        raise _bad_request("body must be a JSON object")
    return body


def _device_list(body: dict[str, Any], *, required: bool) -> list[str] | None:
    devices = body.get("devices")
    if devices is None:
        if required:
            raise _bad_request("devices is required")
        return None
    if not isinstance(devices, list) or not devices or not all(isinstance(d, str) for d in devices):
        raise _bad_request("devices must be a non-empty list of device ids")
    return devices


def _interval(value: Any) -> float:
    error = f"interval_s must be a number between 0 and {MAX_BURST_INTERVAL_S:g}"
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise _bad_request(error)
    try:
        interval = float(value)
    except OverflowError:  # an integer too large for a float
        raise _bad_request(error) from None
    if not (math.isfinite(interval) and 0 <= interval <= MAX_BURST_INTERVAL_S):
        raise _bad_request(error)
    return interval


def _positive_int(body: dict[str, Any], key: str, default: int | None = None) -> int:
    value = body.get(key, default)
    if value is None:
        raise _bad_request(f"{key} is required")
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise _bad_request(f"{key} must be a positive integer")
    return value


def _call(fn: Any, *args: Any) -> Any:
    try:
        return fn(*args)
    except BurstLimitError as exc:
        raise web.HTTPTooManyRequests(
            text=json.dumps({"error": str(exc)}), content_type="application/json"
        ) from None
    except KeyError as exc:
        raise web.HTTPNotFound(
            text=json.dumps({"error": exc.args[0]}), content_type="application/json"
        ) from None
    except ValueError as exc:
        raise _bad_request(str(exc)) from None


def _bad_request(message: str) -> web.HTTPBadRequest:
    return web.HTTPBadRequest(text=json.dumps({"error": message}), content_type="application/json")
