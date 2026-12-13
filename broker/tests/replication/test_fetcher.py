import asyncio

import pytest

from pylogstream_broker.config import BrokerConfig, Config, LogConfig, ReplicaConfig, WriterConfig
from pylogstream_broker.log.log_manager import LogManager
from pylogstream_broker.network.broker import Broker
from pylogstream_broker.replication.error import ReplicaError
from pylogstream_protocol.parser import parse_records
from pylogstream_protocol.response import TopicMetaDataResponse


def log_config(path):
    return LogConfig(str(path), 60_000, 60_000, 4096, 1024, 1024)


@pytest.mark.parametrize("bad_batch", [b"\x00", b"\x00\x00\x00\x03ab"])
def test_replica_append_rejects_partial_records_without_advancing(tmp_path, bad_batch):
    log = LogManager(log_config(tmp_path))
    log.create_topic("events")
    log.append("events", b"existing")
    offset = log.get_latest_offset("events")

    with pytest.raises(ValueError, match="Incomplete replica record"):
        log.append_replica_batch("events", offset, b"\x00\x00\x00\x01a" + bad_batch)
    with pytest.raises(ValueError, match="local log end"):
        log.append_replica_batch("events", 0, b"\x00\x00\x00\x01a")

    assert log.get_latest_offset("events") == offset
    assert list(parse_records(log.read_bytes("events", 0, offset).data)) == [(b"existing", offset)]


@pytest.mark.asyncio
@pytest.mark.parametrize("fetch_size", [16, 2048], ids=["bytes", "sendfile"])
async def test_replicated_writes_follow_exclusive_offsets(tmp_path, fetch_size):
    def broker(broker_id):
        return Broker(Config(
            BrokerConfig("127.0.0.1", 0, [], True, WriterConfig()),
            log_config(tmp_path / broker_id),
            ReplicaConfig(broker_id, fetch_size=fetch_size, pool_wait=0.01),
        ))

    leader = broker("leader")
    follower = broker("follower")
    server_task = asyncio.create_task(leader.start_server())
    try:
        await asyncio.wait_for(leader.wait_ready(), 2)
        port = leader.server.sockets[0].getsockname()[1]
        meta = TopicMetaDataResponse("events", "leader", "127.0.0.1", port, ["leader", "follower"], 1)
        await leader._replica_manager.apply_metadata(meta)
        with pytest.raises(ReplicaError, match="Insufficient in-sync replicas"):
            await leader._handle_write("producer", "events", b"rejected", -1)
        assert leader.log_manager.get_latest_offset("events") == 0
        await follower._replica_manager.apply_metadata(meta)

        state = leader._replica_manager.get_leader("events")
        async with asyncio.timeout(2):
            while not state.can_acknowledge():
                await asyncio.sleep(0.01)

        end = await asyncio.wait_for(
            leader._handle_write("producer", "events", b"first", -1), 2
        ) + 4 + len(b"first")
        expected = [(b"first", end)]
        # Reapply the assignment after stopping the follower, reusing its local log.
        await follower._replica_manager.close_all()
        await follower._replica_manager.apply_metadata(meta)

        for payload in [b"second", b"third"]:
            offset = await asyncio.wait_for(
                leader._handle_write("producer", "events", payload, -1), 2
            )
            assert offset == end
            end += 4 + len(payload)
            expected.append((payload, end))
            assert follower.log_manager.get_latest_offset("events") == end
            assert state.get_high_watermark() == end

        result = follower.log_manager.read_bytes("events", 0, end)
        assert list(parse_records(result.data)) == expected
    finally:
        await follower._replica_manager.close_all()
        if leader.ready:
            await leader.close()
        server_task.cancel()
        await asyncio.gather(server_task, return_exceptions=True)
