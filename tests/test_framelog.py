from pathlib import Path

import pytest

from pulsesync_sim.framelog import FrameLog


def test_refuses_existing_file(tmp_path: Path) -> None:
    path = tmp_path / "frames.jsonl"
    FrameLog(path).close()
    with pytest.raises(FileExistsError):
        FrameLog(path)


def test_creates_parent_directories(tmp_path: Path) -> None:
    path = tmp_path / "a" / "b" / "frames.jsonl"
    FrameLog(path).close()
    assert path.exists()
