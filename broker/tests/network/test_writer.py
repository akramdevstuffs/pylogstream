import pytest
import asyncio
import time
from pylogstream_broker.config import WriterConfig, LogConfig
from pylogstream_broker.network.writer import Writer, WriteRequest
from pylogstream_broker.log.log_manager import LogManager

@pytest.fixture
def log_manager(tmp_path):
    log_config = LogConfig(
        log_dir=str(tmp_path),
        retension_ms=1000,  # 1 second retention for testing
        rollover_ms=500,  # 0.5 second rollover for testing
        max_segment_size=1024 * 1024,  # 1 MB segment size for testing
        init_segment_size=1024 * 1024,  # 1 MB initial segment size for testing
        segment_size_inc=1024 * 1024,  # 1 MB segment size increment for testing
    )
    return LogManager(log_config)

@pytest.fixture
def writer(log_manager):
    config = WriterConfig()
    writer = Writer(log_manager, config)
    return writer

@pytest.mark.asyncio
async def test_writer_submit(writer: Writer):
    fut = asyncio.get_running_loop().create_future()
    data = b'test data'
    req = WriteRequest(
        producer_id="producer1",
        topic="test-topic",
        data=data,
        created_at=time.time(),
        callback=fut
    )
    writer.submit(req)
    result = await asyncio.wait_for(fut, timeout=2)
    assert result == 0
    fut = asyncio.get_running_loop().create_future()
    req2 = WriteRequest(
        producer_id="producer1",
        topic="test-topic",
        data=data,
        created_at=time.time(),
        callback=fut
    )
    writer.submit(req2)
    result = await asyncio.wait_for(fut, timeout=2)
    assert result == 0 + len(data) + 4
    await writer.close()

@pytest.mark.asyncio
async def test_writer_batching(writer: Writer):
    data1 = b'message 1'
    data2 = b'message 2'
    fut1 = asyncio.get_running_loop().create_future()
    fut2 = asyncio.get_running_loop().create_future()
    req1 = WriteRequest(
        producer_id="producer1",
        topic="test-topic",
        data=data1,
        created_at=time.time(),
        callback=fut1
    )
    req2 = WriteRequest(
        producer_id="producer1",
        topic="test-topic",
        data=data2,
        created_at=time.time(),
        callback=fut2
    )
    writer.submit(req1)
    writer.submit(req2)
    # Both will stay at queue 
    assert not fut1.done()
    assert not fut2.done()
    # Wait for batch to be processed
    await asyncio.wait_for(fut1, timeout=2*writer.config.max_batch_wait+2)
    await asyncio.wait_for(fut2, timeout=2*writer.config.max_batch_wait+2)
    assert fut1.done()
    assert fut2.done()
    assert fut1.result() == 0
    assert fut2.result() == len(data1) + 4
    await writer.close()

@pytest.mark.asyncio
async def test_writer_close(writer: Writer):
    data = b'test data'
    fut = asyncio.get_running_loop().create_future()
    req = WriteRequest(
        producer_id="producer1",
        topic="test-topic",
        data=data,
        created_at=time.time(),
        callback=fut
    )
    writer.submit(req)
    await writer.close()
    assert fut.done()
    with pytest.raises(Exception):
        fut.result()

@pytest.mark.asyncio
async def test_writer_reports_storage_failure_and_continues(writer, log_manager, monkeypatch):
    from unittest.mock import Mock

    from pylogstream_broker.log.error import LogError

    append = log_manager.append_batch
    failed = Mock(side_effect=OSError("simulated disk write failure"))
    monkeypatch.setattr(log_manager, "append_batch", failed)
    loop = asyncio.get_running_loop()
    try:
        callback = loop.create_future()
        writer.submit(WriteRequest("producer", "events", b"failed", time.time(), callback))
        with pytest.raises(LogError, match="Storage append failed"):
            await asyncio.wait_for(callback, timeout=1)

        monkeypatch.setattr(log_manager, "append_batch", append)
        callback = loop.create_future()
        writer.submit(WriteRequest("producer", "events", b"retry", time.time(), callback))
        assert await asyncio.wait_for(callback, timeout=1) == 0
    finally:
        await writer.close()


@pytest.mark.asyncio
async def test_writer_keeps_one_flush_per_topic_in_flight(log_manager, monkeypatch):
    import threading

    started = threading.Event()
    release = threading.Event()
    append = log_manager.append_batch

    def pause_first(topic, records):
        if records == [b"first"]:
            started.set()
            assert release.wait(5)
        return append(topic, records)

    monkeypatch.setattr(log_manager, "append_batch", pause_first)
    writer = Writer(log_manager, WriterConfig(max_batch_size=1))
    loop = asyncio.get_running_loop()
    first, second = loop.create_future(), loop.create_future()
    try:
        writer.submit(WriteRequest("producer", "events", b"first", time.time(), first))
        assert await asyncio.to_thread(started.wait, 2)
        writer.submit(WriteRequest("producer", "events", b"second", time.time(), second))
        try:
            await asyncio.wait_for(asyncio.shield(second), timeout=0.05)
            pytest.fail("The second append overtook the first")
        except TimeoutError:
            pass
        release.set()
        assert await asyncio.wait_for(asyncio.gather(first, second), timeout=2) == [0, 9]
    finally:
        release.set()
        await writer.close()


@pytest.mark.asyncio
async def test_writer_close_rejects_batch_waiting_to_flush(log_manager):
    from pylogstream_broker.log.error import LogError

    writer = Writer(log_manager, WriterConfig(max_batch_wait=60))
    pending = asyncio.get_running_loop().create_future()
    writer.submit(WriteRequest("producer", "events", b"pending", time.time(), pending))
    await asyncio.sleep(0)
    await asyncio.wait_for(writer.close(), timeout=2)
    with pytest.raises(LogError, match="Writer is closing"):
        pending.result()


@pytest.mark.asyncio
async def test_writer_batches_ready_requests_after_deadline(log_manager, monkeypatch):
    from unittest.mock import Mock

    append = Mock(wraps=log_manager.append_batch)
    monkeypatch.setattr(log_manager, "append_batch", append)
    writer = Writer(log_manager, WriterConfig())
    loop = asyncio.get_running_loop()
    callbacks = [loop.create_future() for _ in range(3)]
    submitted_at = time.time() - 1
    try:
        for data, callback in zip([b"one", b"two", b"three"], callbacks, strict=True):
            writer.submit(WriteRequest("producer", "events", data, submitted_at, callback))
        assert await asyncio.wait_for(asyncio.gather(*callbacks), timeout=2) == [0, 7, 14]
        append.assert_called_once_with("events", [b"one", b"two", b"three"])
    finally:
        await writer.close()
