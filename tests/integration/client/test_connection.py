import pytest
import pytest_asyncio
import asyncio
from pylogstream_client.connection import BrokerConnection
from pylogstream_protocol import commands
from pylogstream_protocol import response

@pytest.mark.asyncio
async def test_connection_connect_and_close(broker, controller, make_config):
    config = make_config(broker_list=[(broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)])
    topic = "test_topic_conn"
    
    conn = await BrokerConnection.connect(topic, config)
    assert conn.connected
    
    await conn.close()
    assert not conn.connected

@pytest.mark.asyncio
async def test_connection_append_and_read(broker, controller, make_config):
    config = make_config(broker_list=[(broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)])
    topic = "test_topic_append"
    
    # Register topic first
    res = await BrokerConnection.register_topic(topic, broker_list=config.broker_list)
    assert res is True, "Failed to register topic"

    conn = await BrokerConnection.connect(topic, config)
    
    # Need to wait briefly for controller to propagate metadata
    await asyncio.sleep(1)
    
    # Append
    test_data = b"test message"
    await conn.append(topic, test_data)
    
    # Read
    # Initial offset 0
    payload, size, start_offset, high_watermark = await conn.read(topic, 0, 1, 1024, 1000)
    
    assert size > 0
    assert test_data in payload
    
    await conn.close()

@pytest.mark.asyncio
async def test_connection_fetch_offset(broker, controller, make_config):
    config = make_config(broker_list=[(broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)])
    topic = "test_topic_offset"

    res = await BrokerConnection.register_topic(topic, broker_list=config.broker_list)
    assert res is True, "Failed to register topic"
    
    conn = await BrokerConnection.connect(topic, config)
    
    await asyncio.sleep(1)
    
    offset = await conn.fetch_offset(topic)
    assert offset >= 0
    
    await conn.close()
