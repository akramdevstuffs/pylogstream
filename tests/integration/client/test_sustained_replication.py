import asyncio
from uuid import uuid4

import pytest

from pylogstream_client import Consumer, Producer
from pylogstream_client.connection import BrokerConnection
from pylogstream_protocol.parser import decode_record, parse_records


async def wait_for_ready_leader(controller, brokers, topic, *, previous_leader=None):
    async with asyncio.timeout(10):
        while True:
            metadata = await controller.manager.get_topic_metadata(topic)
            if metadata and metadata.leader_id != previous_leader:
                for broker in brokers:
                    if broker.config.replica.id != metadata.leader_id:
                        continue
                    state = broker._replica_manager.topics.get(topic)
                    if state and state.leader and len(state.leader.in_sync_replica) == len(brokers):
                        return broker
            await asyncio.sleep(0.05)


async def publish(producer, records, *, start_index=0):
    for index, text in enumerate(records, start=start_index):
        try:
            await asyncio.wait_for(producer.produce(text.encode()), timeout=5)
        except TimeoutError:
            pytest.fail(f"Publish {index} did not receive its replication acknowledgement")


async def consume(stream, records, *, start_index=0):
    for index, text in enumerate(records, start=start_index):
        try:
            actual = await asyncio.wait_for(anext(stream), timeout=5)
        except TimeoutError:
            pytest.fail(f"Consumer stopped before record {index}")
        assert actual == text, f"Consumer returned the wrong record at index {index}"


def assert_replica_records(broker, topic, expected):
    log = broker.log_manager
    end = log.get_latest_offset(topic)
    actual = []
    offset = 0
    slices = 0
    while offset < end:
        result = log.read_bytes(topic, offset, end - offset)
        assert result.next_offset > offset, f"Read stopped advancing at byte {offset}"
        actual.extend(decode_record(record)[1] for record, _ in parse_records(result.data))
        offset = result.next_offset
        slices += 1
    assert slices > 1, "The workload must cross a segment boundary"
    assert actual == expected, f"Replica {broker.config.replica.id} has different records"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("fetch_size", "pull_size"),
    [(128, 1), (4096, 4096)],
    ids=["copy-and-single-record-pulls", "sendfile-and-batched-pulls"],
)
async def test_sustained_replicated_stream_survives_leader_loss(
    broker_factory, controller, make_config, fetch_size, pull_size
):
    async with asyncio.timeout(60):
        brokers = await broker_factory(3, fetch_size=fetch_size, segment_size=2048)
        config = make_config(
            broker_list=[(b.config.replica.id, b.config.broker.host, b.config.broker.port) for b in brokers],
            max_size=pull_size,
            max_wait=500,
        )
        config.acks = -1
        topic = f"sustained-{uuid4().hex}"
        records = [f"{index:02d} " + "x" * (1300 if index % 3 == 0 else 80) for index in range(20)]
        before, after = records[:12], records[12:]
        assert await BrokerConnection.register_topic(topic, config.broker_list)

        leader = await wait_for_ready_leader(controller, brokers, topic)
        async with Producer(topic, config) as producer, Consumer(topic, config) as consumer:
            await publish(producer, before)
            stream = consumer.consume()
            await consume(stream, before[:2])

            surviving_brokers = [broker for broker in brokers if broker is not leader]
            for broker in surviving_brokers:
                assert_replica_records(broker, topic, before)
            await leader.close()
            await wait_for_ready_leader(
                controller, surviving_brokers, topic, previous_leader=leader.config.replica.id
            )

            # The same consumer and producer must resume against the elected leader.
            await consume(stream, before[2:], start_index=2)
            await publish(producer, after, start_index=len(before))
            await consume(stream, after, start_index=len(before))
            for broker in surviving_brokers:
                assert_replica_records(broker, topic, records)
