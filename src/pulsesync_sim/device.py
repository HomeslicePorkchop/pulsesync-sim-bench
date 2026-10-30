"""A single simulated patient-worn device."""

from __future__ import annotations

import random
from dataclasses import dataclass

from google.protobuf.timestamp_pb2 import Timestamp
from pulsesync.v1.telemetry_pb2 import TelemetryFrame

from pulsesync_sim.vitals import VitalsModel


@dataclass
class Device:
    device_id: str
    patient_id: str
    vitals: VitalsModel
    # Sequence number of the last frame built; the first frame is 1.
    seq: int = 0
    # A silent device builds no frames, so the heartbeat detector sees it go quiet.
    silent: bool = False
    # Number of upcoming frames to make critical.
    pending_critical: int = 0

    @classmethod
    def create(cls, index: int, rng: random.Random, prefix: str = "sim") -> Device:
        return cls(
            device_id=f"{prefix}-dev-{index:05d}",
            patient_id=f"{prefix}-pat-{index:05d}",
            vitals=VitalsModel(random.Random(rng.getrandbits(64))),
        )

    def next_frame(self, sent_at_ns: int) -> tuple[TelemetryFrame, bool]:
        """Build the next frame stamped with ``sent_at_ns``.

        Returns the frame and whether it is critical. Every call consumes a
        sequence number, so a frame that later fails to send shows up as a gap.
        """
        critical = self.pending_critical > 0
        if critical:
            self.pending_critical -= 1
            vitals = self.vitals.critical()
        else:
            vitals = self.vitals.next()
        self.seq += 1
        frame = TelemetryFrame(
            device_id=self.device_id,
            patient_id=self.patient_id,
            seq=self.seq,
            heart_rate_bpm=vitals.heart_rate_bpm,
            spo2_percent=vitals.spo2_percent,
            temperature_celsius=vitals.temperature_celsius,
            sent_at=_timestamp(sent_at_ns),
        )
        return frame, critical


def _timestamp(ns: int) -> Timestamp:
    ts = Timestamp()
    ts.FromNanoseconds(ns)
    return ts
