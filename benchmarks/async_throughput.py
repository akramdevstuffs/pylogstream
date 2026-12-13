"""Measure acknowledged publishes and verify the complete stream with the async client."""

import argparse
import asyncio
import contextlib
import json
from pathlib import Path
import tempfile
from time import perf_counter_ns
from uuid import uuid4

from pylogstream_client import Config, Consumer, Producer
from pylogstream_client.config import BrokerAddress
from pylogstream_client.connection import BrokerConnection


@contextlib.asynccontextmanager
async def local_broker():
    from pylogstream_broker.config import (
        BrokerConfig, Config as ServerConfig, ControllerAddress, LogConfig, ReplicaConfig, WriterConfig,
    )
    from pylogstream_broker.network.broker import Broker
    from pylogstream_controller.server import ControllerServer

    with tempfile.TemporaryDirectory(prefix="pylogstream-bench-") as directory:
        host = "127.0.0.1"
        controller = ControllerServer(host, 0)
        await controller.start()
        port = controller.server.sockets[0].getsockname()[1]
        broker = Broker(ServerConfig(
            BrokerConfig(host, 0, [], True, WriterConfig()),
            LogConfig(directory, 604800000, 3600000, 134217728, 16777216, 16777216),
            ReplicaConfig("benchmark", min_isr_count=1),
        ))
        server_task = asyncio.create_task(broker.start_server())
        try:
            await broker.wait_ready()
            # Register the actual ephemeral port after the broker has bound its socket.
            broker_port = broker.server.sockets[0].getsockname()[1]
            from pylogstream_broker.network.controller import ControllerConnection

            broker.controller = await ControllerConnection.connect(
                BrokerConfig(host, broker_port, [ControllerAddress(controller.controller_id, host, port)],
                             True, WriterConfig()),
                broker._replica_manager,
            )
            yield BrokerAddress("benchmark", host, broker_port)
        finally:
            if broker.ready:
                await broker.close()
            server_task.cancel()
            await asyncio.gather(server_task, return_exceptions=True)
            await controller.close()


async def measure(address, count, size, warmup, acks):
    topic = f"benchmark-{uuid4().hex}"
    config = Config(uuid4().hex, [address], acks=acks, max_wait=250)
    assert await BrokerConnection.register_topic(topic, config.broker_list)
    count_with_warmup = count + warmup
    payloads = [f"{index:08d}:" + "x" * (size - 9) for index in range(count_with_warmup)]
    sent_at = [0] * count_with_warmup
    ack_ns = []
    receive_ns = []
    finished_at = 0

    async with Producer(topic, config) as producer, Consumer(topic, config) as consumer:
        async def produce():
            for index, payload in enumerate(payloads):
                sent_at[index] = perf_counter_ns()
                await producer.produce(payload.encode())
                ack_ns.append(perf_counter_ns() - sent_at[index])

        async def consume():
            nonlocal finished_at
            messages = consumer.consume()
            for index, expected in enumerate(payloads):
                actual = await anext(messages)
                received_at = perf_counter_ns()
                if actual != expected:
                    raise ValueError(f"Missing, duplicated, or corrupted record at index {index}")
                receive_ns.append(received_at - sent_at[index])
            finished_at = received_at

        async with asyncio.TaskGroup() as group:
            group.create_task(produce())
            group.create_task(consume())

    elapsed = (max(finished_at, sent_at[-1] + ack_ns[-1]) - sent_at[warmup]) / 1e9
    return dict(payload_bytes=size, records=count, warmup=warmup, acks=acks,
                elapsed_seconds=elapsed, ack_ns=ack_ns[warmup:], receive_ns=receive_ns[warmup:])


async def run(args):
    async with asyncio.timeout(args.timeout):
        if args.broker:
            broker_id, host, port = args.broker
            address_context = contextlib.nullcontext(BrokerAddress(broker_id, host, int(port)))
        else:
            address_context = local_broker()
        async with address_context as address:
            results = [
                await measure(address, args.count, size, args.warmup, args.acks)
                for size in args.sizes for _ in range(args.repetitions)
            ]
    args.output.write_text(json.dumps({"local": not args.broker, "runs": results}) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", nargs=3, metavar=("ID", "HOST", "PORT"))
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--warmup", type=int, default=100)
    parser.add_argument("--sizes", type=int, nargs="+", default=[128, 1024, 65536])
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--acks", type=int, choices=[1, -1], default=1)
    parser.add_argument("--timeout", type=float, default=120)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if min(args.count, args.repetitions, args.timeout) <= 0 or args.warmup < 0 or min(args.sizes) < 9:
        parser.error("use positive counts, repetitions and timeout, nonnegative warmup, and sizes >= 9")
    asyncio.run(run(args))
