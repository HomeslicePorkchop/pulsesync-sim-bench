"""JSON Lines log of every frame the simulator sends."""

from __future__ import annotations

import json
from pathlib import Path
from typing import IO

from pulsesync.v1.telemetry_pb2 import TelemetryFrame


class FrameLog:
    """Appends one JSON object per frame, so experiments can match frames by
    ``(device_id, seq)`` or by ``sent_at`` against what was stored or alerted.

    Lines are flushed as they are written, so a crashed run still leaves a
    complete record of what was sent before the crash. Every run restarts
    ``seq`` at 1, so the log refuses to reuse an existing file rather than mix
    two runs' frames together.
    """

    def __init__(self, path: Path) -> None:
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        self._file: IO[str] = path.open("x", encoding="utf-8", buffering=1)

    def record(
        self,
        frame: TelemetryFrame,
        *,
        critical: bool,
        status: int | None,
        error: str | None,
        rtt_ms: float,
    ) -> None:
        entry = {
            "device_id": frame.device_id,
            "patient_id": frame.patient_id,
            "seq": frame.seq,
            "sent_at": frame.sent_at.ToJsonString(),
            "sent_at_ns": frame.sent_at.ToNanoseconds(),
            "critical": critical,
            "heart_rate_bpm": frame.heart_rate_bpm,
            "spo2_percent": frame.spo2_percent,
            "temperature_celsius": frame.temperature_celsius,
            # HTTP status from ingest, or null if the request never completed.
            "status": status,
            "error": error,
            "rtt_ms": round(rtt_ms, 3),
        }
        self._file.write(json.dumps(entry, separators=(",", ":")) + "\n")

    def close(self) -> None:
        self._file.close()
