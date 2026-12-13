import pytest
import pytest_asyncio
import asyncio
from pylogstream_client.producer import Producer
from pylogstream_client.connection import BrokerConnection

@pytest.mark.asyncio
async def test_producer_connect_and_close(broker, controller, make_config):
    config = make_config(broker_list=[(broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)])
    topic = "test_prod_connect"
    
    res = await BrokerConnection.register_topic(topic, broker_list=config.broker_list)
    assert res is True, "Failed to register topic"
    # Pre-register topic
    conn = await BrokerConnection.connect(topic, config)
    await conn.close()
    await asyncio.sleep(1)
    
    producer = await Producer.connect(topic, config)
    assert producer._connection is not None
    assert producer._connection.connected
    
    await producer.close()
    assert producer._connection is None

@pytest.mark.asyncio
async def test_producer_context_manager(broker, controller, make_config):
    broker_list = [(broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)]
    config = make_config(broker_list=broker_list)
    topic = "test_prod_ctx"
    
    res = await BrokerConnection.register_topic(topic, config.broker_list)
    assert res, "Failed to register topic"
    conn = await BrokerConnection.connect(topic, config)
    await conn.close()
    await asyncio.sleep(1)
    
    async with Producer(topic, config) as producer:
        assert producer._connection is not None
        assert producer._connection.connected
    
    assert producer._connection is None

@pytest.mark.asyncio
async def test_producer_produce_single_message(broker, controller, make_config):
    config = make_config(broker_list=[(broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)])
    topic = "test_prod_single"
    
    res = await BrokerConnection.register_topic(topic, broker_list=config.broker_list)
    assert res is True, "Failed to register topic"
    conn = await BrokerConnection.connect(topic, config)
    await conn.close()
    await asyncio.sleep(1)
    
    async with Producer(topic, config) as producer:
        await producer.produce(b"message 1")
        # If it doesn't raise, it's successful

@pytest.mark.asyncio
async def test_producer_produce_multiple_messages(broker, controller, make_config):
    config = make_config(broker_list=[(broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)])
    topic = "test_prod_multi"
    
    res = await BrokerConnection.register_topic(topic, broker_list=config.broker_list)
    assert res is True, "Failed to register topic"
    conn = await BrokerConnection.connect(topic, config)
    await conn.close()
    await asyncio.sleep(1)
    
    async with Producer(topic, config) as producer:
        for i in range(5):
            await producer.produce(f"message {i}".encode())

@pytest.mark.asyncio
async def test_producer_not_connected_error(make_config):
    config = make_config(broker_list=[("broker-1", "127.0.0.1", 9092)])
    producer = Producer("test_topic", config)
    
    with pytest.raises(RuntimeError, match="Producer is not connected"):
        await producer.produce(b"test")

@pytest.mark.asyncio
async def test_producer_acks_configuration(broker, controller, make_config):
    topic = "test_prod_acks"
    # Pre-register
    config_default = make_config(broker_list=[(broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)])
    res = await BrokerConnection.register_topic(topic, broker_list=config_default.broker_list)
    assert res is True, "Failed to register topic"
    conn = await BrokerConnection.connect(topic, config_default)
    await conn.close()
    await asyncio.sleep(1)
    
    # Test acks=0
    config_acks_0 = make_config(broker_list=[(broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)])
    config_acks_0.acks = 0
    async with Producer(topic, config_acks_0) as p0:
        await p0.produce(b"msg ack 0") # fire and forget
        
    # Test acks=1
    config_acks_1 = make_config(broker_list=[(broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)])
    config_acks_1.acks = 1
    async with Producer(topic, config_acks_1) as p1:
        await p1.produce(b"msg ack 1")
        
    # Test acks=-1
    config_acks_all = make_config(broker_list=[(broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)])
    config_acks_all.acks = -1
    async with Producer(topic, config_acks_all) as p_all:
        await p_all.produce(b"msg ack all")
