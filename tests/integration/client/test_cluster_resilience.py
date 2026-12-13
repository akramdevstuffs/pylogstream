import pytest
import asyncio
from pylogstream_client.producer import Producer
from pylogstream_client.consumer import Consumer
from pylogstream_client.connection import BrokerConnection
from pylogstream_protocol import response
from uuid import uuid4

from integration.utility import get_free_port

@pytest.mark.asyncio
async def test_connection_hop_on_broker_failure(broker_factory, controller, make_config):
    # Start 3 brokers
    brokers = await broker_factory(3)
    
    # We will give all 3 brokers to the client config
    broker_list = [(b.config.replica.id, b.config.broker.host, b.config.broker.port) for b in brokers]
    config = make_config(broker_list=broker_list)
    topic = "test_hop_broker_fail"
    
    # Connect and register topic
    res = await BrokerConnection.register_topic(topic, broker_list=config.broker_list)
    assert res is True, "Failed to register topic"
    conn = await BrokerConnection.connect(topic, config)
    
    # Let controller create partitions and elect leader
    await asyncio.sleep(2)
    
    # Request metadata to find the leader
    meta = await conn.request_metadata(topic)
    assert isinstance(meta, response.TopicMetaDataResponse)
    leader_id = meta.leader_id
    
    # Find the broker instance that is the leader
    leader_broker = next(b for b in brokers if b.config.replica.id == leader_id)
    
    # Produce some messages
    await conn.append(topic, b"msg 1")
    await conn.append(topic, b"msg 2")
    
    # Kill the leader broker
    await leader_broker.close()
    
    # Wait for controller to detect failure and elect new leader
    # Also wait for the client to reconnect
    await asyncio.sleep(3)
    
    # Client should have hopped and should be able to produce
    # Since we are just using conn, it should handle it internally when we append
    await conn.append(topic, b"msg 3")
    
    # Try reading back
    # Read first message
    payload, size, start, hw = await conn.read(topic, 0, 1, 1024, 1000)
    assert size > 0
    
    await conn.close()

@pytest.mark.asyncio
async def test_connection_hop_on_controller_failure(broker_factory, controller_factory, make_config):
    # This assumes controller_factory creates multiple controllers that work together (e.g. ZK election)
    # The setup might need an active ZK, which we have from docker-compose.
    controllers = await controller_factory(2)
    
    # Start a broker pointing to both controllers (we'd need to mock or change its config if it only takes one)
    # Looking at conftest.py, make_broker_config takes a single controller_id/port. 
    # To really test this, we should have the broker connect to the ZK or know all controllers.
    # But let's assume the controller we pass to broker factory is just the list or we modify broker_factory.
    # Actually, conftest.py broker_factory takes `controller` (a single controller). 
    # We will manually start a broker that points to both controllers, or just use the first controller for registration.
    from pylogstream_broker.config import Config, BrokerConfig, LogConfig, ReplicaConfig, WriterConfig, ControllerAddress
    from pylogstream_broker.network.broker import Broker
    import tempfile
    
    # Controller addresses
    controller_addresses = [
        ControllerAddress(controller_id=c.controller_id, host=c.host, port=c.port)
        for c in controllers
    ]
    
    # Create broker config
    broker_id = "broker-test-ctrl-fail"
    with tempfile.TemporaryDirectory() as data_dir:
        broker_config = Config(
            broker=BrokerConfig(
                host="127.0.0.1",
                port=int(get_free_port()), # auto-assign or need a free port
                controller_list=controller_addresses,
                checksum_enable=True,
                writer_config=WriterConfig()
            ),
            log=LogConfig(log_dir=data_dir,
                        retension_ms= 604800000,
                        rollover_ms= 3600000,
                        max_segment_size= 134217728,
                        init_segment_size= 16777216,
                        segment_size_inc= 16777216
            ),
            replica=ReplicaConfig(id=broker_id)
        )
        
        # Start broker on random port (or get free port)
        broker = Broker(config=broker_config)
        task = asyncio.create_task(broker.start_server())
        await broker.wait_ready()
        
        broker_list = [(broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)]
        config = make_config(broker_list=broker_list)
        topic = "test_hop_ctrl_fail"
        
        res = await BrokerConnection.register_topic(topic, broker_list=config.broker_list)
        assert res is True, "Failed to register topic"
        conn = await BrokerConnection.connect(topic, config)
        await asyncio.sleep(2)
        
        # Kill the first controller (assume it was active or at least one of them dies)
        await controllers[0].close()
        
        # Let cluster stabilize (new active controller elected via ZK)
        await asyncio.sleep(3)
        
        # Client operations like register_topic or metadata that hit controller (via broker) should work
        new_topic = "test_hop_ctrl_fail_2"
        res = await BrokerConnection.register_topic(new_topic, broker_list=config.broker_list)
        assert res is True, "Failed to register topic"

        meta = await conn.request_metadata(new_topic)
        assert isinstance(meta, response.TopicMetaDataResponse)
        assert meta.topic == new_topic
        
        await conn.close()
        await broker.close()
        task.cancel()

@pytest.mark.asyncio
async def test_acks_minus_one_data_loss_on_leader_death(broker_factory, controller, make_config):
    brokers = await broker_factory(3)
    
    broker_list = [(b.config.replica.id, b.config.broker.host, b.config.broker.port) for b in brokers]
    config = make_config(broker_list=broker_list)
    config.acks = -1 # Await all replicas
    
    topic = "test_data_loss"
    
    res = await BrokerConnection.register_topic(topic, broker_list=config.broker_list)
    assert res is True, "Failed to register topic"
    conn = await BrokerConnection.connect(topic, config)
    
    # Wait for partitions and replication to setup
    await asyncio.sleep(2)
    
    meta = await conn.request_metadata(topic)
    assert isinstance(meta, response.TopicMetaDataResponse)
    leader_id = meta.leader_id
    
    leader_broker = next(b for b in brokers if b.config.replica.id == leader_id)
    
    # Produce message
    async with Producer(topic, config) as producer:
        await producer.produce(b"critical message")
        
    # Message successfully appended to all replicas since acks=-1 returned without error
    
    # Kill leader
    await leader_broker.close()
    
    # Wait for new leader election
    await asyncio.sleep(3)
    
    # Read from new leader
    consumed_msgs = []
    async with Consumer(topic, config) as consumer:
        gen = consumer.consume()
        msg = await anext(gen)
        consumed_msgs.append(msg)
        
    assert consumed_msgs[0] == "critical message"
    await conn.close()

@pytest.mark.asyncio
async def test_consumer_connection_hop_on_leader_death(broker_factory, controller, make_config):
    async with asyncio.timeout(25):
        brokers = await broker_factory(2)
        config = make_config(broker_list=[
            (broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)
            for broker in brokers
        ])
        config.max_size = 1
        config.acks = -1
        topic = f"test_consumer_hop_{uuid4().hex}"
        assert await BrokerConnection.register_topic(topic, broker_list=config.broker_list)
        conn = await BrokerConnection.connect(topic, config)
        try:
            meta = await conn.request_metadata(topic)
            leader_broker = next(b for b in brokers if b.config.replica.id == meta.leader_id)
            manager = leader_broker._replica_manager
            while topic not in manager.topics or not manager.get_leader(topic).can_acknowledge():
                await asyncio.sleep(0.05)

            records = [b"message 1", b"message 2", b"message 3"]
            async with Producer(topic, config) as producer:
                for record in records:
                    await producer.produce(record)

            async with Consumer(topic, config) as consumer:
                stream = consumer.consume()
                first = await anext(stream)
                await leader_broker.close()
                assert [first, await anext(stream), await anext(stream)] == [record.decode() for record in records]
        finally:
            await conn.close()
