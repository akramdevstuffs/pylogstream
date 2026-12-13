import pytest
import pytest_asyncio
import asyncio
from pylogstream_client.consumer import Consumer
from pylogstream_client.producer import Producer
from pylogstream_client.connection import BrokerConnection
import time

@pytest.mark.asyncio
async def test_consumer_connect_and_close(broker, controller, make_config):
    config = make_config(broker_list=[(broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)])
    topic = "test_cons_connect"
    
    # Pre-register topic
    res = await BrokerConnection.register_topic(topic, broker_list=config.broker_list)
    assert res is True
    conn = await BrokerConnection.connect(topic, config)
    await conn.close()
    await asyncio.sleep(1)
    
    consumer = await Consumer.connect(topic, config)
    assert consumer._connection is not None
    assert consumer._connection.connected
    
    await consumer.close()
    assert consumer._connection is None

@pytest.mark.asyncio
async def test_consumer_context_manager(broker, controller, make_config):
    config = make_config(broker_list=[(broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)])
    topic = "test_cons_ctx"
    
    res = await BrokerConnection.register_topic(topic, broker_list=config.broker_list)
    assert res is True
    conn = await BrokerConnection.connect(topic, config)
    await conn.close()
    await asyncio.sleep(1)
    
    async with Consumer(topic, config) as consumer:
        assert consumer._connection is not None
        assert consumer._connection.connected
    
    assert consumer._connection is None

@pytest.mark.asyncio
async def test_consumer_consume_messages(broker, controller, make_config):
    config = make_config(broker_list=[(broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)])
    topic = "test_cons_consume"
    
    res = await BrokerConnection.register_topic(topic, broker_list=config.broker_list)
    assert res is True
    conn = await BrokerConnection.connect(topic, config)
    await conn.close()
    await asyncio.sleep(1)
    
    # Produce some messages
    messages = [b"msg 1", b"msg 2", b"msg 3"]
    async with Producer(topic, config) as producer:
        for msg in messages:
            await producer.produce(msg)
            
    # Consume messages
    consumed_messages = []
    async with Consumer(topic, config) as consumer:
        async_gen = consumer.consume()
        for _ in range(3):
            msg = await anext(async_gen)
            consumed_messages.append(msg.encode())
            
    assert consumed_messages == messages

@pytest.mark.asyncio
async def test_consumer_not_connected_error(make_config):
    config = make_config(broker_list=[("broker-1", "127.0.0.1", 9092)])
    consumer = Consumer("test_topic", config)
    
    with pytest.raises(RuntimeError, match="Consumer is not connected"):
        async for _ in consumer.consume():
            pass

@pytest.mark.asyncio
async def test_consumer_offset_progression(broker, controller, make_config):
    config = make_config(broker_list=[(broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)])
    topic = "test_cons_offset"
    
    res = await BrokerConnection.register_topic(topic, broker_list=config.broker_list)
    assert res is True
    conn = await BrokerConnection.connect(topic, config)
    await conn.close()
    await asyncio.sleep(1)
    
    async with Producer(topic, config) as producer:
        for i in range(5):
            await producer.produce(f"offset msg {i}".encode())
            
    async with Consumer(topic, config) as consumer:
        initial_offset = consumer._offset
        assert initial_offset == 0
        
        gen = consumer.consume()
        await anext(gen)
        
        # After reading one batch (which might be all 5 messages depending on size, but offset should progress)
        assert consumer._offset > initial_offset
        
        # Drain the rest to ensure it works
        for _ in range(4):
            await anext(gen)

@pytest.mark.asyncio
async def test_consumer_max_wait_and_min_size(broker, controller, make_config):
    # Set high min_size and a max_wait
    config = make_config(
        broker_list=[(broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)],
        min_size=1024, # Require 1KB to return immediately
        max_wait=1000  # Or wait 1 second
    )
    topic = "test_cons_wait"
    
    res = await BrokerConnection.register_topic(topic, broker_list=config.broker_list)
    assert res is True
    conn = await BrokerConnection.connect(topic, config)
    await conn.close()
    await asyncio.sleep(1)
    
    # Produce a small message that doesn't meet min_size
    async with Producer(topic, config) as producer:
        await producer.produce(b"small message")
        
    async with Consumer(topic, config) as consumer:
        start_time = time.time()
        # Should wait for max_wait (approx 1s) because min_size isn't met
        gen = consumer.consume()
        msg = await anext(gen)
        end_time = time.time()
        
        assert msg == "small message"
        # Check if it waited around 1 second (give some tolerance)
        assert end_time - start_time > 0.8

@pytest.mark.asyncio
async def test_consumer_max_size(broker, controller, make_config):
    # Set a small max_size
    config = make_config(
        broker_list=[(broker.config.replica.id, broker.config.broker.host, broker.config.broker.port)],
        max_size=30  # Very small max size
    )
    topic = "test_cons_max_size"
    
    res = await BrokerConnection.register_topic(topic, broker_list=config.broker_list)
    assert res is True
    conn = await BrokerConnection.connect(topic, config)
    await conn.close()
    await asyncio.sleep(1)
    
    msg1 = b"1234567890" # 10 bytes
    msg2 = b"abcdefghijklmnopqrstuvwxyz" # 26 bytes -> total 36 bytes (exceeds 30)
    msg3 = b"this message alone is much larger than max size to test the exception case"
    
    async with Producer(topic, config) as producer:
        await producer.produce(msg1)
        await producer.produce(msg2)
        await producer.produce(msg3)
        
    async with Consumer(topic, config) as consumer:
        # First read should ideally only get msg1 if max_size is strictly enforced on boundaries, 
        # but depending on implementation, it might get msg1 and msg2 if the check is post-batch.
        # Assuming our implementation enforces max_size in Broker:
        # It should at least be able to read msg3 even though it's > max_size.
        gen = consumer.consume()
        
        m1 = await anext(gen)
        assert m1 == msg1.decode()
        
        m2 = await anext(gen)
        assert m2 == msg2.decode()
        
        m3 = await anext(gen)
        assert m3 == msg3.decode()
