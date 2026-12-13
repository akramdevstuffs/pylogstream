import pytest
from pylogstream_broker.log.log_manager import LogManager, TopicDoesntExistsError
from pylogstream_broker.config import LogConfig
import threading
from dataclasses import replace
from types import SimpleNamespace

from pylogstream_broker.log.segment import SegmentMeta

@pytest.fixture
def log_config(tmp_path):
    return LogConfig(
        log_dir=str(tmp_path),
        segment_cache_size=1024*1024,
        init_segment_size=1024*1024,
        segment_size_inc=1024*1024,
        max_segment_size=10*1024*1024,
        retension_ms=60*60*1000, # 1 hour
        rollover_ms=10*60*1000 # 10 minutes
    )

@pytest.fixture
def log_manager(log_config):
    return LogManager(log_config)

def test_log_manager_create_topic(log_manager):
    topic = "test-topic-create"
    log_manager.create_topic(topic)
    # Check if topic is created by trying to read from it
    # Must not raise TopicDoesntExistsError
    try:
        log_manager.read_bytes(topic, 0, 10)
    except TopicDoesntExistsError:
        pytest.fail("Topic was not created successfully")
    except Exception:
        pass
    
    # Creating the same topic
    log_manager.create_topic(topic)

def test_log_manager_read_nonexistent_topic(log_manager):
    with pytest.raises(TopicDoesntExistsError):
        log_manager.read_bytes("nonexistent-topic", 0, 10)

def test_log_manager_read(log_manager):
    topic = "test-topic-read"
    log_manager.create_topic(topic)
    data = b"Hello, World!"
    len_bytes = len(data).to_bytes(4, byteorder='big')
    offset = log_manager.append(topic, data)
    assert offset == 0
    read_data = log_manager.read_bytes(topic, offset, 4+len(data))
    print(read_data.data)
    assert read_data.data == len_bytes + data
    assert read_data.next_offset == offset + 4 +len(data)

def test_log_manager_concurent_writes(log_manager):
    topic = 'test-topic'
    log_manager.create_topic(topic)
    data = b"Concurrent Data"
    def write_data():
        for _ in range(100):
            log_manager.append(topic, data)
    threads = [threading.Thread(target=write_data) for _ in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert log_manager.get_latest_offset(topic) == 5 * 100 * (4 + len(data))
    new_data = log_manager.read_bytes(topic, 0, 5*100*(4+len(data)))
    assert new_data.data == (len(data).to_bytes(4, 'big') + data) * 5 * 100
    assert new_data.next_offset == 5 * 100 * (4 + len(data))

def test_log_manager_rollover(log_manager):
    topic = "test-topic-rollover"
    log_manager.create_topic(topic)
    data = b"A" * (1024 * 1024) # 1 MB of data
    for i in range(11): # Write 11 MB of data to trigger rollover
        log_manager.append(topic, data)
    assert log_manager.get_latest_offset(topic) == 11 * (4 + len(data))
    # Now even asking for 12 MB should only return 9 MB of data because of rollover
    read_data = log_manager.read_bytes(topic, 0, 12 * (4 + len(data)))
    assert read_data.data == (len(data).to_bytes(4, 'big') + data) * 9
    assert read_data.next_offset == 9 * (4 + len(data))

def test_log_manager_rollover_concurrent(log_manager):
    topic = "test-topic-rollover-concurrent"
    log_manager.create_topic(topic)
    data = b"B" * (1024 * 1024) # 1 MB of data
    def write_data():
        for _ in range(11): # Write 11 MB of data to trigger rollover
            log_manager.append(topic, data)
    threads = [threading.Thread(target=write_data) for _ in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert log_manager.get_latest_offset(topic) == 5 * 11 * (4 + len(data))
    read_data = b''
    offset = 0
    while offset < log_manager.get_latest_offset(topic):
        result = log_manager.read_bytes(topic, offset, 12 * (4 + len(data)))
        read_data += result.data
        offset = result.next_offset
    assert read_data == (len(data).to_bytes(4, 'big') + data) * 5 * 11

def test_log_manager_rollover_ms(log_config, monkeypatch):
    log = LogManager(replace(log_config, rollover_ms=1000))
    topic = "events"
    assert log.append(topic, b"first") == 0
    created_at = log._registry.get_segment(topic).created_at
    clock = SimpleNamespace(time=lambda: created_at + 1.01)
    monkeypatch.setattr("pylogstream_broker.log.segment_policy.time", clock)

    assert log.append(topic, b"next") == 9
    assert log.read_bytes(topic, 0, 64).data == b"\x00\x00\x00\x05first"
    assert log.read_bytes(topic, 9, 64).data == b"\x00\x00\x00\x04next"


def test_log_retention_policy_uses_milliseconds(log_config):
    log = LogManager(replace(log_config, retension_ms=1000))
    segment = SegmentMeta("events", 0, "unused", created_at=100.0)
    assert not log.policy.is_expired(segment, 101.0)
    assert log.policy.is_expired(segment, 101.01)
