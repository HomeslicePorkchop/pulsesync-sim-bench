import random
import statistics

from pulsesync_sim.vitals import CRITICAL_SPO2_RANGE, VitalsModel


def test_normal_readings_stay_in_realistic_ranges() -> None:
    model = VitalsModel(random.Random(7))
    readings = [model.next() for _ in range(5000)]
    assert all(55 <= r.heart_rate_bpm <= 100 for r in readings)
    assert all(94 <= r.spo2_percent <= 100 for r in readings)
    assert all(36.1 <= r.temperature_celsius <= 37.5 for r in readings)


def test_readings_are_noisy_not_constant() -> None:
    model = VitalsModel(random.Random(7))
    hr = [model.next().heart_rate_bpm for _ in range(200)]
    assert statistics.pstdev(hr) > 0.5


def test_patients_get_different_baselines() -> None:
    rng = random.Random(3)
    means = {
        round(statistics.mean(m.next().heart_rate_bpm for _ in range(100)))
        for m in (VitalsModel(random.Random(rng.getrandbits(64))) for _ in range(20))
    }
    assert len(means) > 5


def test_critical_reading_has_low_spo2_and_normal_other_vitals() -> None:
    model = VitalsModel(random.Random(7))
    for _ in range(100):
        r = model.critical()
        assert CRITICAL_SPO2_RANGE[0] <= r.spo2_percent <= CRITICAL_SPO2_RANGE[1]
        assert r.spo2_percent < 90
        assert 55 <= r.heart_rate_bpm <= 100
        assert 36.1 <= r.temperature_celsius <= 37.5


def test_same_seed_gives_same_readings() -> None:
    a, b = VitalsModel(random.Random(42)), VitalsModel(random.Random(42))
    assert [a.next() for _ in range(50)] == [b.next() for _ in range(50)]
