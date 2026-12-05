# pulsesync-sim-bench
PulseSync device simulator, Locust load tests and experiment harness (latency, scalability, fault tolerance)

## Setup

Requires [uv](https://docs.astral.sh/uv/getting-started/installation/) 0.13.x (0.13.13 or later) and SSH access to the private `pulsesync-backend` repo, which provides the `pulsesync-schemas` Protobuf package (pinned to a commit in `pyproject.toml`).

```sh
uv sync --locked --extra dev
.venv/bin/pytest
```

`uv sync --locked` creates `.venv` with uv's own build of the Python version in `.python-version` (3.15.2), downloading it once if needed, so every experiment runs on the same interpreter build. A system or Homebrew Python isn't used (`python-preference = "only-managed"`). It installs the exact versions in `uv.lock` and checks every package downloaded from PyPI against its hash in the lockfile. A package whose hash doesn't match fails the install, and so does a `uv.lock` that's out of date with `pyproject.toml`.

Building is covered too (`require-build-hashes` in `pyproject.toml`). This package is built by the `uv_build` backend bundled in uv. `pulsesync-schemas` comes from git and is built without build isolation, using the setuptools installed from `uv.lock` (the `build` dependency group). uv prints a warning that `require-build-hashes` is experimental; that's expected. Some things aren't hash-checked:

- `pulsesync-schemas` itself is pinned by git commit instead.
- Packages already in `.venv` aren't re-checked. If you have a `.venv` from the older `pip install -e` setup, delete it before the first `uv sync`.
- uv caches the built `pulsesync-schemas` by commit and reuses it however it was built. If you built it before this setup (with pip, `uv pip`, or another project), run `uv cache clean pulsesync-schemas` once before the first `uv sync`.

Install only with `uv sync --locked`. `uv pip install` and pip ignore `uv.lock`, so they skip these checks.

Experiment results should record the repo commit they ran at, which identifies the `uv.lock` and Python version they used.

### Updating dependencies

`uv.lock` is generated from `pyproject.toml`. After changing dependencies in `pyproject.toml`, regenerate the lockfile and commit both files together:

```sh
uv lock                               # re-resolve only what changed in pyproject.toml
uv lock --upgrade-package aiohttp     # or move one package to its newest allowed version
uv sync --locked --extra dev && .venv/bin/pytest
```

`uv lock --check` exits non-zero if `uv.lock` is out of date with `pyproject.toml`.

When you move `pulsesync-schemas` to a new backend commit, check the `[build-system]` in its `gen/python/pyproject.toml`. If it needs something other than setuptools, add that to the `build` dependency group. When you upgrade uv to a new minor version, update `required-version` and the `uv_build` range in `pyproject.toml` together.

## Device simulator

`pulsesync-sim` streams synthetic telemetry from N devices, each posting one `pulsesync.v1.TelemetryFrame` (Protobuf, `Content-Type: application/x-protobuf`) per period to `POST /v1/telemetry`.

```sh
PULSESYNC_API_KEY=<fleet key> .venv/bin/pulsesync-sim --devices 100 --rate 1
```

- **Vitals**: every patient gets a random baseline (heart rate, SpO2, temperature) that drifts with mean-reverting noise and stays in healthy resting ranges. A **critical** frame has SpO2 between 82 and 86 %, below the rules engine's SpO2 < 90 threshold, with the other vitals normal.
- **Frames**: each one carries a per-device `seq` starting at 1 and `sent_at` from the simulator's wall clock. `sent_at` is stamped just before the request is made, so it includes any wait for a pooled connection. A frame that fails to send still uses up its `seq`, so it shows up downstream as a gap. Redirects aren't followed; a 3xx counts as a failure.
- **Frame log**: every frame sent is written to a JSON Lines file (default `logs/frames-<UTC time>.jsonl`), with ids, `seq`, `sent_at` (RFC 3339 and nanoseconds), vitals, `critical`, the HTTP status (or `null` plus `error` if the request never completed) and the round-trip time. Each run restarts `seq` at 1, so the simulator refuses to write to an existing file.
- **API key**: read from `$PULSESYNC_API_KEY` and sent in the `apikey` header (Kong key-auth). It isn't accepted as a flag, so it stays out of shell history and `ps`.

Useful flags (see `--help` for all of them):

| Flag | Default | |
| --- | --- | --- |
| `--url` | `http://localhost:8000/v1/telemetry` | Ingest endpoint (Kong's proxy port) |
| `--devices` | `100` | Number of devices |
| `--rate` | `1.0` | Frames per second per device |
| `--duration` | until Ctrl-C | Stop after this many seconds |
| `--burst N`, `--burst-interval S` | | Inject N critical frames at startup, one every S seconds, rotating through the devices |
| `--seed` | | Reproducible vitals |
| `--control-port` | `8090` | Control API port, `0` to disable |
| `--control-host`, `--allowed-host` | `127.0.0.1` | Control API bind address, and extra `Host` names it accepts (repeatable) |

### Control API

While running, the simulator listens on `127.0.0.1:8090`. The API has no authentication, so only bind it elsewhere with `--control-host` on a trusted network.

POST requests must send `Content-Type: application/json` (an empty body counts as `{}`). Requests are accepted only when their `Host` is a loopback address (`localhost`, `127.0.0.0/8`, `[::1]`), the bind address, or a name given with `--allowed-host`. Together these stop web pages open in a local browser from sending commands. To reach the API from another machine, bind it with `--control-host` and pass every name or address clients will use as `--allowed-host`; binding to `0.0.0.0` alone accepts loopback only.

Limits: `count` is at most 1,000,000 per command and per device queue, `interval_s` at most 3600, and at most 16 bursts run at once (`/burst/cancel` stops them all).

```sh
curl localhost:8090/status
# Next frame of a device is critical (omit "devices" for one random device; "count" for several)
curl -XPOST localhost:8090/inject  -H 'Content-Type: application/json' -d '{"devices": ["sim-dev-00042"]}'
# Scripted burst: N critical frames spaced S seconds apart, rotating through devices
curl -XPOST localhost:8090/burst   -H 'Content-Type: application/json' -d '{"count": 1000, "interval_s": 2}'
curl -XPOST localhost:8090/burst/cancel -H 'Content-Type: application/json'
# Go silent (no frames at all, for heartbeat detection) and come back
curl -XPOST localhost:8090/silence -H 'Content-Type: application/json' -d '{"devices": ["sim-dev-00001"]}'
curl -XPOST localhost:8090/resume  -H 'Content-Type: application/json' -d '{"devices": ["sim-dev-00001"]}'
```

Device ids are `<prefix>-dev-NNNNN` and patient ids `<prefix>-pat-NNNNN`, numbered from 1 (`--device-prefix`, default `sim`). An injected critical frame goes out on the device's next tick, and its `sent_at` is stamped at send time. Injecting into a silenced device queues the critical frame until the device resumes; bursts skip silenced devices.
