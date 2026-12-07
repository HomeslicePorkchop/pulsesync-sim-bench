import json
from pathlib import Path

import pytest

from conftest import FakeIngest
from pulsesync_sim.cli import API_KEY_ENV, control_allowed_hosts, main, parse_args, run


def test_defaults() -> None:
    args = parse_args([])
    assert args.devices == 100
    assert args.rate == 1.0
    assert args.control_host == "127.0.0.1"
    assert args.ramp == 0.0


@pytest.mark.parametrize(
    "argv",
    [["--devices", "0"], ["--rate", "0"], ["--rate", "nan"], ["--rate", "inf"], ["--timeout", "0"],
     ["--timeout", "nan"], ["--duration", "0"], ["--duration", "nan"], ["--burst", "0"],
     ["--burst", "1000001"], ["--burst-interval", "-1"], ["--burst-interval", "nan"],
     ["--ramp", "-1"], ["--ramp", "nan"], ["--ramp", "inf"]],
)
def test_rejects_invalid_args(argv: list[str]) -> None:
    with pytest.raises(SystemExit):
        parse_args(argv)


async def test_run_streams_bursts_and_logs(
    ingest: FakeIngest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(API_KEY_ENV, "fleet-key")
    log_path = tmp_path / "frames.jsonl"
    args = parse_args([
        "--url", ingest.url, "--devices", "5", "--rate", "20", "--duration", "0.6",
        "--burst", "3", "--burst-interval", "0", "--control-port", "0",
        "--frame-log", str(log_path), "--seed", "1",
    ])
    await run(args)

    entries = [json.loads(line) for line in log_path.read_text().splitlines()]
    assert len(entries) == len(ingest.frames) > 0
    assert sum(e["critical"] for e in entries) == 3
    assert all(h["apikey"] == "fleet-key" for h in ingest.headers)


@pytest.mark.parametrize(
    ("bind", "extra", "expected"),
    [("127.0.0.1", [], ["127.0.0.1"]),
     ("192.168.1.5", [], ["192.168.1.5"]),
     ("0.0.0.0", [], []),
     ("::", ["sim-box.lan"], ["sim-box.lan"]),
     ("192.168.1.5", ["sim-box.lan"], ["sim-box.lan", "192.168.1.5"])],
)
def test_control_allowed_hosts(bind: str, extra: list[str], expected: list[str]) -> None:
    assert control_allowed_hosts(bind, extra) == expected


def test_reports_unusable_frame_log_directory(tmp_path: Path) -> None:
    (tmp_path / "logs").write_text("")  # a file where the log directory should be
    with pytest.raises(SystemExit, match="cannot create frame log") as exc:
        main(["--url", "http://127.0.0.1:9/v1/telemetry", "--duration", "0.1",
              "--control-port", "0", "--frame-log", str(tmp_path / "logs" / "frames.jsonl")])
    assert "already exists; pick" not in str(exc.value)


def test_refuses_to_reuse_a_frame_log(tmp_path: Path) -> None:
    log_path = tmp_path / "frames.jsonl"
    log_path.write_text("")
    with pytest.raises(SystemExit, match="already exists"):
        main(["--url", "http://127.0.0.1:9/v1/telemetry", "--duration", "0.1",
              "--control-port", "0", "--frame-log", str(log_path)])
