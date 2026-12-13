from pylogstream_protocol.encoder import encode_command
import pytest_asyncio
import asyncio
from dataclasses import replace
from pylogstream_broker.config import Config, BrokerConfig, LogConfig, ReplicaConfig, WriterConfig
from pylogstream_broker.network.broker import Broker
from pylogstream_controller.server import ControllerServer
from pylogstream_protocol import commands, framer, parser, response
from typing import AsyncGenerator
from .utility import get_free_port


import pytest
import socket
import time
from uuid import uuid4

from kazoo.client import KazooClient


@pytest.fixture(scope="session", autouse=True)
def zookeeper_ready():
    """Give the caller's ZooKeeper service time to accept connections."""
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", 2181), timeout=0.5):
                return
        except OSError:
            time.sleep(0.25)
    pytest.fail("ZooKeeper is unavailable on 127.0.0.1:2181. Run docker compose up -d zookeeper.")


@pytest.fixture
def zookeeper_hosts(zookeeper_ready):
    hosts = "127.0.0.1:2181"
    namespace = f"/pylogstream-test-{uuid4().hex}"
    client = KazooClient(hosts=hosts)
    client.start(timeout=5)
    try:
        client.ensure_path(namespace)
        yield hosts + namespace
    finally:
        try:
            client.delete(namespace, recursive=True)
        finally:
            client.stop()
            client.close()


from pylogstream_broker.config import ControllerAddress
from pylogstream_controller.config import ControllerConfig

def make_broker_config(
        *,
        broker_id: str,
        broker_port: int,
        controller_id: str = "test-controller",
        controller_port: int,
        data_dir: str,
        min_isr_count: int = 2,
) -> Config:
    """Create an isolated broker config for testing."""

    return Config(
        broker=BrokerConfig(
            host="127.0.0.1",
            port=broker_port,
            controller_list=[
                ControllerAddress(
                    controller_id="test-controller",
                    host="127.0.0.1",
                    port=controller_port,
                )
            ],
            checksum_enable=True,
            writer_config=WriterConfig()
        ),
        log=LogConfig(log_dir=data_dir,
                    retension_ms= 604800000,        # 7 days
                    rollover_ms= 3600000,           # 1 hour
                    max_segment_size= 134217728,    # 128MB
                    init_segment_size= 16777216,    # 16MB
                    segment_size_inc= 16777216     # 16MB growth
        ),
        replica=ReplicaConfig(id=broker_id, min_isr_count=min_isr_count)
    )

def make_controller_config(
        *,
        host="127.0.0.1",
        port: int
) -> ControllerConfig:
    return ControllerConfig(
            controller_id="test-controller",
            host=host,
            port=port,
            zk_hosts='127.0.0.1:2181'
        )

@pytest_asyncio.fixture
async def controller_factory(zookeeper_hosts) -> AsyncGenerator:
    """
    Factory fixture to create multiple controllers with unique ports.
    """
    controllers = []

    async def _create_controller(count:int) -> list[ControllerServer]:
        for i in range(count):
            free_port = get_free_port()
            controller = ControllerServer(
                host="127.0.0.1", 
                port=free_port, 
                replicas_per_topic=3, 
                heartbeat_timeout=15.0, 
                zk_hosts=zookeeper_hosts,
                controller_id=f"test-controller-{free_port}"
                )
            await controller.start()
            controllers.append(controller)
        return controllers

    yield _create_controller

    for controller in controllers:
        await controller.close()

@pytest_asyncio.fixture
async def controller(controller_factory) -> AsyncGenerator[ControllerServer, None]:
    """
    Start a fresh controller
    """
    controller = (await controller_factory(1))[0]
    yield controller
    await controller.close()


@pytest_asyncio.fixture
async def broker(tmp_path, controller:ControllerServer) -> AsyncGenerator[Broker, None]:
    """
    Start a fresh broker with a unique ID and port.
    """
    free_port = get_free_port()
    broker_id = f"broker-{free_port}"
    broker_port = free_port
    data_dir = tmp_path / f"broker_data_{broker_id}"
    data_dir.mkdir(parents=True, exist_ok=True)

    config = make_broker_config(
        broker_id=broker_id,
        broker_port=broker_port,
        controller_id=controller.controller_id,
        controller_port=controller.port,
        data_dir=str(data_dir),
        min_isr_count=1,
    )

    broker = Broker(config=config)

    task = asyncio.create_task(broker.start_server())

    await broker.wait_ready()

    yield broker

    await broker.close()
    task.cancel()

    try:
        await task
    except asyncio.CancelledError:
        pass

@pytest_asyncio.fixture
async def broker_factory(tmp_path, controller) -> AsyncGenerator:
    """
    Factory fixture to create multiple brokers with unique IDs and ports.
    """
    brokers = []
    tasks = []

    async def _create_broker(
        count: int, *, fetch_size: int | None = None, segment_size: int | None = None
    ) -> list[Broker]:
        for i in range(count):
            free_port = get_free_port()
            broker_id = f"broker-{free_port}"
            broker_port = free_port
            data_dir = tmp_path / f"broker_data_{broker_id}"
            data_dir.mkdir(parents=True, exist_ok=True)

            config = make_broker_config(
                broker_id=broker_id,
                broker_port=broker_port,
                controller_id=controller.controller_id,
                controller_port=controller.port,
                data_dir=str(data_dir)
            )

            if fetch_size is not None:
                config = replace(config, replica=replace(config.replica, fetch_size=fetch_size))
            if segment_size is not None:
                config = replace(config, log=replace(
                    config.log, max_segment_size=segment_size, init_segment_size=segment_size,
                    segment_size_inc=segment_size,
                ))

            broker = Broker(config=config)
            task = asyncio.create_task(broker.start_server())
            brokers.append(broker)
            tasks.append(task)
        # Make sure that all brokers are connected to the controller
        for broker in brokers:
            await broker.wait_ready()
        return brokers

    yield _create_broker

    for broker in brokers:
        await broker.close()
    
    for task in tasks:
        task.cancel()
    
    await asyncio.gather(*tasks, return_exceptions=True)

@pytest_asyncio.fixture
async def client_controller_connection(controller) -> AsyncGenerator[tuple[asyncio.StreamReader, asyncio.StreamWriter], None]:
    """
    Fixture to provide a function that creates a new client connection to the controller.
    """

    reader, writer = await asyncio.open_connection(controller.host, controller.port)
    yield reader, writer
    writer.close()
    await writer.wait_closed()

@pytest_asyncio.fixture
async def client_broker_connection(broker) -> AsyncGenerator[tuple[asyncio.StreamReader, asyncio.StreamWriter, str], None]:
    """
    Fixture to provide a function that creates a new client connection to the broker.
    """

    reader, writer = await asyncio.open_connection(broker.config.broker.host, broker.config.broker.port)
    register_cmd = commands.RegisterCommand()
    encoded_cmd = encode_command(register_cmd, checksum_enable=True)
    writer.write(encoded_cmd.header)
    writer.write(encoded_cmd.payload or b"")
    await writer.drain()
    
    data = await reader.readexactly(framer.PREFIX_SIZE)  # Read the response header
    length = framer.decode_length(data)  # Decode the length from the header
    response_data = await reader.readexactly(length)  # Read the response payload
    resp = parser.parse_response(response_data)
    assert isinstance(resp, response.ClientIDResponse), "Expected a ClientIDResponse from the broker"
    assert resp.client_id is not None, "Client ID should not be None"

    yield reader, writer, resp.client_id

    writer.close()
    await writer.wait_closed()

@pytest_asyncio.fixture
async def client_broker_connection_factory() -> AsyncGenerator:
    """
    Fixture to provide a function that creates a new client connection to a broker.
    """

    async def _create_connection(host: str, port: int) -> tuple[asyncio.StreamReader, asyncio.StreamWriter, str]:
        reader, writer = await asyncio.open_connection(host, port)
        register_cmd = commands.RegisterCommand()
        encoded_cmd = encode_command(register_cmd, checksum_enable=True)
        writer.write(encoded_cmd.header)
        writer.write(encoded_cmd.payload or b"")
        await writer.drain()
        
        data = await reader.readexactly(framer.PREFIX_SIZE)  # Read the response header
        length = framer.decode_length(data)  # Decode the length from the header
        response_data = await reader.readexactly(length)  # Read the response payload
        resp = parser.parse_response(response_data)
        assert isinstance(resp, response.ClientIDResponse), "Expected a ClientIDResponse from the broker"
        assert resp.client_id is not None, "Client ID should not be None"

        return reader, writer, resp.client_id

    yield _create_connection