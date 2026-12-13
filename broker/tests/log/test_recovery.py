import subprocess
import sys

import pytest

from pylogstream_broker.log.error import LogStateError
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


@pytest.mark.parametrize("tail", [b"\x00\x00", b"\x00\x00\x00\x08partial"])
def test_interrupted_append_is_overwritten_from_saved_boundary(tmp_path, tail):
    log = LogManager(config(tmp_path))
    assert log.append("events", b"first") == 0
    segment = next((tmp_path / "events").glob("*.log"))
    with segment.open("r+b") as stream:
        stream.seek(9)
        stream.write(tail)
    reopened = LogManager(config(tmp_path))
    assert reopened.get_latest_offset("events") == 9
    assert reopened.append("events", b"retry") == 9
    recovered = reopened.read_bytes("events", 0, 24)
    assert list(parse_records(recovered.data)) == [(b"first", 9), (b"retry", 18)]


@pytest.mark.parametrize("saved_end", [2, 7, 65])
def test_recovery_rejects_invalid_saved_boundary(tmp_path, saved_end):
    LogManager(config(tmp_path)).append("events", b"first")
    segment = next((tmp_path / "events").glob("*.log"))
    segment.with_suffix(".end").write_bytes(saved_end.to_bytes(8, "big"))
    with pytest.raises(LogStateError, match="saved boundary|exceeds file capacity"):
        LogManager(config(tmp_path))


def test_recovery_rejects_legacy_segments_without_a_checkpoint(tmp_path):
    LogManager(config(tmp_path)).append("events", b"first")
    segment = next((tmp_path / "events").glob("*.log"))
    segment.with_suffix(".end").unlink()
    with pytest.raises(LogStateError, match="Missing logical end checkpoint"):
        LogManager(config(tmp_path))


def test_durable_append_syncs_data_before_publishing_checkpoint(tmp_path, monkeypatch):
    from dataclasses import replace
    from pylogstream_broker.log import log_writer, segment_memory

    log_config = replace(config(tmp_path), sync_on_append=True)
    log = LogManager(log_config)
    actions = []
    sync = segment_memory.SegmentHandle.sync
    checkpoint = log_writer.write_checkpoint

    def record_sync(handle):
        sync(handle)
        actions.append("data")

    def record_checkpoint(path, size, *, sync):
        assert sync
        checkpoint(path, size, sync=sync)
        actions.append(("checkpoint", size))

    monkeypatch.setattr(segment_memory.SegmentHandle, "sync", record_sync)
    monkeypatch.setattr(log_writer, "write_checkpoint", record_checkpoint)
    assert log.append("events", b"first") == 0
    assert actions == [("checkpoint", 0), "data", ("checkpoint", 9)]
    assert LogManager(log_config).get_latest_offset("events") == 9


def test_failed_data_sync_does_not_advance_readable_end(tmp_path, monkeypatch):
    from dataclasses import replace
    from pylogstream_broker.log.segment_memory import SegmentHandle

    log_config = replace(config(tmp_path), sync_on_append=True)
    log = LogManager(log_config)
    log.append("events", b"first")

    def fail_sync(handle):
        raise OSError("injected data sync failure")

    with monkeypatch.context() as patch:
        patch.setattr(SegmentHandle, "sync", fail_sync)
        with pytest.raises(OSError, match="injected data sync failure"):
            log.append("events", b"failed")
        assert log.get_latest_offset("events") == 9
        with pytest.raises(LogStateError, match="reopening"):
            log.append("events", b"retry")
    reopened = LogManager(log_config)
    assert reopened.get_latest_offset("events") == 9
    assert reopened.append("events", b"retry") == 9


def test_failed_directory_sync_blocks_writes_until_recovery(tmp_path, monkeypatch):
    from dataclasses import replace
    from pylogstream_broker.log import segment_checkpoint

    log_config = replace(config(tmp_path), sync_on_append=True)
    log = LogManager(log_config)
    log.append("events", b"first")

    def fail_sync(path):
        raise OSError("injected directory sync failure")

    with monkeypatch.context() as patch:
        patch.setattr(segment_checkpoint, "sync_directory", fail_sync)
        with pytest.raises(OSError, match="injected directory sync failure"):
            log.append("events", b"next")
        assert log.get_latest_offset("events") == 9
        with pytest.raises(LogStateError, match="reopening"):
            log.append("events", b"retry")

    reopened = LogManager(log_config)
    assert reopened.get_latest_offset("events") == 17
    assert reopened.append("events", b"retry") == 17


def test_batch_preserves_offsets_across_rollover_and_recovery(tmp_path):
    log = LogManager(config(tmp_path))
    records = [b"first", b"second", b"third", b"", b"oversized" * 4, b"last"]
    offsets = log.append_batch("events", records)
    reopened = LogManager(config(tmp_path))
    actual = []
    cursor = 0
    while cursor < reopened.get_latest_offset("events"):
        result = reopened.read_bytes("events", cursor, 128)
        start = cursor
        for record, end in parse_records(result.data):
            actual.append((start, record))
            start = cursor + end
        cursor = result.next_offset
    assert actual == list(zip(offsets, records, strict=True))
    assert len(list((tmp_path / "events").glob("*.end"))) == 4


def test_segment_cache_keeps_ambiguous_topic_and_offset_keys_separate(tmp_path):
    from dataclasses import replace

    log = LogManager(replace(config(tmp_path), max_segment_size=10))
    log.append("events1", b"other")
    log.append("events", b"123456")
    assert log.append("events", b"second") == 10

    assert list(parse_records(log.read_bytes("events1", 0, 64).data)) == [(b"other", 9)]
    assert list(parse_records(log.read_bytes("events", 10, 64).data)) == [(b"second", 10)]


def test_reopen_topic_with_nested_name(tmp_path):
    LogManager(config(tmp_path)).append("events/archive", b"first")
    reopened = LogManager(config(tmp_path))
    assert reopened.get_latest_offset("events/archive") == 9
    assert reopened.append("events/archive", b"next") == 9
