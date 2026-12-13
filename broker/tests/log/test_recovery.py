import subprocess
import sys

from pylogstream_broker.config import LogConfig
from pylogstream_broker.log.log_manager import LogManager
from pylogstream_protocol.parser import parse_records


def config(path):
    return LogConfig(str(path), 60_000, 60_000, 24, 64, 64)


def test_reopen_segments_after_abrupt_process_exit(tmp_path):
    code = """
import os
import sys
from pylogstream_broker.config import LogConfig
from pylogstream_broker.log.log_manager import LogManager

log = LogManager(LogConfig(sys.argv[1], 60000, 60000, 24, 64, 64))
for payload in (b"first", b"second", b"third", b""):
    log.append("events", payload)
print("written", flush=True)
os._exit(0)
"""
    child = subprocess.run(
        [sys.executable, "-c", code, str(tmp_path)],
        capture_output=True, check=True, timeout=5,
    )
    assert child.stdout == b"written\n"

    assert len(list((tmp_path / "events").glob("*.log"))) == 2
    reopened = LogManager(config(tmp_path))
    assert reopened.get_latest_offset("events") == 32
    first = reopened.read_bytes("events", 0, 128)
    assert first.next_offset == 19
    second = reopened.read_bytes("events", first.next_offset, 128)
    assert [message for message, _ in parse_records(first.data + second.data)] == [
        b"first", b"second", b"third", b"",
    ]
    assert reopened.append("events", b"next") == 32
    assert LogManager(config(tmp_path)).get_latest_offset("events") == 40
