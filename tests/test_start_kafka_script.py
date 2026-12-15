"""start_kafka.sh must fail fast instead of hanging CI when the broker never comes up.

Uses stub Kafka binaries, so no Java or download is needed.
"""

import os
import shutil
import stat
import subprocess
import time
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "start_kafka.sh"

pytestmark = pytest.mark.skipif(
    shutil.which("bash") is None or shutil.which("timeout") is None,
    reason="needs bash and coreutils timeout",
)


def _stub_kafka(root: Path, server_body: str, topics_body: str) -> None:
    bin_dir = root / "kafka_2.13-3.7.1" / "bin"
    bin_dir.mkdir(parents=True)
    bodies = {
        "kafka-storage.sh": "echo stub-uuid",
        "kafka-server-start.sh": server_body,
        "kafka-topics.sh": topics_body,
    }
    for name, body in bodies.items():
        path = bin_dir / name
        path.write_text("#!/usr/bin/env bash\n" + body + "\n")
        path.chmod(path.stat().st_mode | stat.S_IEXEC)


def _run(root: Path, wait: str) -> tuple[subprocess.CompletedProcess, float]:
    env = {**os.environ, "KAFKA_START_TIMEOUT": wait}
    start = time.monotonic()
    result = subprocess.run(
        ["bash", str(SCRIPT), str(root)],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
    )
    return result, time.monotonic() - start


def _stop(root: Path) -> None:
    pid_file = root / "kafka.pid"
    if pid_file.exists():
        subprocess.run(["kill", pid_file.read_text().strip()], check=False)


def test_exits_when_broker_process_dies(tmp_path):
    _stub_kafka(tmp_path, "echo boom >&2; exit 1", "sleep 300")
    result, elapsed = _run(tmp_path, "120")
    assert result.returncode == 1
    assert "exited early" in result.stderr
    assert elapsed < 30


def test_deadline_stops_a_hanging_probe(tmp_path):
    _stub_kafka(tmp_path, "sleep 300", "sleep 300")
    try:
        result, elapsed = _run(tmp_path, "5")
    finally:
        _stop(tmp_path)
    assert result.returncode == 1
    assert "did not start within 5 s" in result.stderr
    assert elapsed < 40


def test_succeeds_when_probe_works(tmp_path):
    _stub_kafka(tmp_path, "sleep 300", "exit 0")
    try:
        result, _ = _run(tmp_path, "30")
    finally:
        _stop(tmp_path)
    assert result.returncode == 0
    assert "Kafka is up" in result.stdout
