import random

from pulsesync.v1.telemetry_pb2 import TelemetryFrame

from pulsesync_sim.device import Device


def make_device() -> Device:
    return Device.create(7, random.Random(1))


def test_ids_are_derived_from_index_and_prefix() -> None:
    d = Device.create(7, random.Random(1), prefix="ward3")
    assert d.device_id == "ward3-dev-00007"
    assert d.patient_id == "ward3-pat-00007"


def test_frames_carry_ids_seq_sent_at_and_all_vitals() -> None:
    d = make_device()
    frame, critical = d.next_frame(1_761_840_000_123_456_789)
    assert not critical
    assert frame.device_id == d.device_id
    assert frame.patient_id == d.patient_id
    assert frame.seq == 1
    assert frame.sent_at.ToNanoseconds() == 1_761_840_000_123_456_789
    assert frame.HasField("heart_rate_bpm")
    assert frame.HasField("spo2_percent")
    assert frame.HasField("temperature_celsius")
    assert not frame.HasField("ingested_at")
    # Round-trips through the wire format.
    assert TelemetryFrame.FromString(frame.SerializeToString()) == frame


def test_seq_increases_by_one_per_frame() -> None:
    d = make_device()
    assert [d.next_frame(i)[0].seq for i in range(1, 6)] == [1, 2, 3, 4, 5]


def test_pending_critical_frames_are_consumed_in_order() -> None:
    d = make_device()
    d.pending_critical = 2
    results = [d.next_frame(i) for i in range(4)]
    assert [critical for _, critical in results] == [True, True, False, False]
    assert all(f.spo2_percent < 90 for f, _ in results[:2])
    assert all(f.spo2_percent >= 94 for f, _ in results[2:])
    assert d.pending_critical == 0
