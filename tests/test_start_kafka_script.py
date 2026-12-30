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


def _mirror(root: Path, payload: bytes) -> str:
    """A local mirror laid out like archive.apache.org/dist/kafka."""
    target = root / "3.7.1" / "kafka_2.13-3.7.1.tgz"
    target.parent.mkdir(parents=True)
    target.write_bytes(payload)
    return root.as_uri()


def test_rejects_a_download_with_the_wrong_checksum(tmp_path):
    first = _mirror(tmp_path / "m1", b"not the kafka release")
    second = _mirror(tmp_path / "m2", b"also not the kafka release")
    install = tmp_path / "install"
    env = {**os.environ, "KAFKA_MIRRORS": f"{first} {second}"}
    result = subprocess.run(
        ["bash", str(SCRIPT), str(install)],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
    )
    assert result.returncode == 1
    # Both mirrors are tried, neither file is unpacked, and nothing is left behind.
    assert result.stderr.count("Checksum mismatch") == 2
    assert "Could not download Kafka 3.7.1" in result.stderr
    assert not (install / "kafka_2.13-3.7.1").exists()
    assert not (install / "kafka.tgz").exists()


def test_download_retries_connection_resets():
    # curl skips exit 35 (connection reset) unless --retry-all-errors is set.
    text = SCRIPT.read_text()
    assert "--retry-all-errors" in text
    assert "SHA512=78e985235d245ba9" in text
