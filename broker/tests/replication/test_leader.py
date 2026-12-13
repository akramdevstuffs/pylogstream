import asyncio
from unittest.mock import Mock

import pytest

from pylogstream_broker.replication.leader import ReplicaLeader
from pylogstream_protocol.commands import ReplicaFetchCommand


@pytest.mark.asyncio
async def test_high_watermark_waiters_share_targets_and_clean_up():
    log = Mock()
    log.get_latest_offset.return_value = 0
    leader = ReplicaLeader("events", "leader", ["leader"], log, min_isr_count=1)
    first = asyncio.create_task(leader.wait_for_hw(10))
    second = asyncio.create_task(leader.wait_for_hw(10))
    cancelled = asyncio.create_task(leader.wait_for_hw(10))
    try:
        await asyncio.sleep(0)
        cancelled.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled
        assert not await leader.wait_for_hw(10, timeout=0.001)
        assert not first.done() and not second.done()
        log.get_latest_offset.return_value = 10
        leader.refresh_high_watermark()
        assert await asyncio.wait_for(asyncio.gather(first, second), 1) == [True, True]
    finally:
        await leader.close()
        await asyncio.gather(first, second, return_exceptions=True)


@pytest.mark.asyncio
async def test_isr_requires_catchup_and_expires_using_milliseconds(monkeypatch):
    log = Mock()
    log.get_start_offset.return_value = 0
    log.get_latest_offset.return_value = 0
    clock = Mock(return_value=100.0)
    monkeypatch.setattr("pylogstream_broker.replication.leader.time", Mock(monotonic=clock))
    leader = ReplicaLeader("events", "leader", ["leader", "follower"], log, max_isr_lag_ms=500)
    try:
        leader._update_isr()
        assert leader.in_sync_replica == ["leader"]
        result = leader.handle(ReplicaFetchCommand("events", 0, 1024, "follower"))
        assert result.payload == b""
        leader._update_isr()
        assert leader.can_acknowledge()
        clock.return_value += 0.501
        leader._update_isr()
        assert not leader.can_acknowledge()
    finally:
        await leader.close()
