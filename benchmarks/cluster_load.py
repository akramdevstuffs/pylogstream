"""Exercise a replicated cluster with independent broker processes over loopback."""

import argparse
import asyncio
from collections import Counter, defaultdict
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass
import json
import math
from pathlib import Path
import random
import socket
import sys
import tempfile
from time import perf_counter

from pylogstream_client.config import BrokerAddress, Config
from pylogstream_client.connection import BrokerConnection
from pylogstream_controller.server import ControllerServer
from pylogstream_protocol.parser import decode_record, parse_records


@dataclass
class Node:
    address: BrokerAddress
    directory: Path
    process: asyncio.subprocess.Process | None = None


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


async def wait_until(check, seconds=15):
    async with asyncio.timeout(seconds):
        while not await check():
            await asyncio.sleep(0.05)


async def start_node(node, controller):
    with (node.directory / "broker.log").open("ab") as log:
        node.process = await asyncio.create_subprocess_exec(
            sys.executable, __file__, "--child", node.address.broker_id, str(node.address.port),
            str(controller.server.sockets[0].getsockname()[1]), str(node.directory / "data"),
            stdout=log, stderr=log,
        )

    async def ready():
        if node.process.returncode is not None:
            raise RuntimeError(f"{node.address.broker_id} exited: {(node.directory / 'broker.log').read_text()[-2000:]}")
        if node.address.broker_id not in controller.active_brokers:
            return False
        try:
            _, writer = await asyncio.open_connection(node.address.host, node.address.port)
        except OSError:
            return False
        writer.close()
        await writer.wait_closed()
        return True

    await wait_until(ready)


async def kill_node(node):
    if node.process is not None and node.process.returncode is None:
        node.process.kill()
        await node.process.wait()


@asynccontextmanager
async def cluster(count):
    with tempfile.TemporaryDirectory(prefix="pylog-cluster-") as directory:
        controller = ControllerServer("127.0.0.1", 0, replicas_per_topic=3)
        await controller.start()
        nodes = []
        try:
            for index in range(count):
                workdir = Path(directory) / str(index)
                workdir.mkdir()
                node = Node(BrokerAddress(f"broker-{index}", "127.0.0.1", free_port()), workdir)
                nodes.append(node)
                await start_node(node, controller)
            yield controller, nodes
        finally:
            await asyncio.gather(*(kill_node(node) for node in nodes))
            await controller.close()


async def create_topics(controller, nodes, topics_per_broker):
    addresses = [node.address for node in nodes]
    counts = Counter()
    topics = {}
    candidate = 0
    while len(topics) < len(nodes) * topics_per_broker:
        topic = f"load-{candidate}"
        candidate += 1
        leader = controller.manager.ring.get_node(topic)
        if counts[leader] >= topics_per_broker:
            continue
        if not await BrokerConnection.register_topic(topic, addresses):
            raise RuntimeError(f"Could not register {topic}")
        topics[topic] = leader
        counts[leader] += 1
    return topics


async def wait_for_isr(controller, topics):
    async def ready():
        for topic in topics:
            meta = await controller.manager.get_topic_metadata(topic)
            if len(set(meta.isr_list) & set(meta.replica_list) & controller.active_brokers.keys()) < 3:
                return False
        return True

    await wait_until(ready)


def emit(result):
    print("RESULT " + json.dumps(result), flush=True)


async def load(topics, nodes, publishers, seconds, phase, fault_runner=None, *, shared_bootstrap=False):
    addresses = [node.address for node in nodes]
    acks = defaultdict(set)
    latencies = []
    failures = Counter()
    warm = asyncio.Queue()
    begin = asyncio.Event()
    deadline = 0.0
    bootstrapping = {address.broker_id: asyncio.Semaphore(16) for address in addresses}
    per_topic_addresses = {
        topic: sorted(addresses, key=lambda address: address.broker_id != leader)
        for topic, leader in topics.items()
    }

    async def worker(topic, index):
        candidates = addresses if shared_bootstrap else per_topic_addresses[topic]
        config = Config(f"{phase}-{index}", candidates, acks=-1)
        connection = None
        try:
            async with (nullcontext() if shared_bootstrap else bootstrapping[candidates[0].broker_id]):
                connection = await BrokerConnection.connect(topic, config, client_id=config.client_id)
            warm.put_nowait(None)
            await begin.wait()
            sequence = 0
            while (started := perf_counter()) < deadline:
                tag = f"{phase}:{index}:{sequence}"
                sequence += 1
                try:
                    await asyncio.wait_for(connection.append(topic, tag.encode().ljust(1024, b"x")), 4)
                except (TimeoutError, OSError, RuntimeError) as exc:
                    failures[type(exc).__name__ + ": " + str(exc)] += 1
                    await asyncio.sleep(0.05)
                else:
                    acks[topic].add(tag)
                    latencies.append((perf_counter() - started) * 1000)
        finally:
            if connection is not None:
                await connection.close()

    async with asyncio.TaskGroup() as group:
        for topic in topics:
            for index in range(publishers):
                group.create_task(worker(topic, index))
        async with asyncio.timeout(60):
            for _ in range(len(topics) * publishers):
                await warm.get()
        started_at = perf_counter()
        deadline = started_at + seconds
        begin.set()
        fault_task = group.create_task(fault_runner()) if fault_runner else None
    elapsed = perf_counter() - started_at
    ordered = sorted(latencies)
    result = {
        "phase": phase, "publishers": publishers * len(topics), "topics": len(topics),
        "acks": len(ordered), "seconds_including_drain": round(elapsed, 3),
        "acks_per_second": round(len(ordered) / elapsed, 1),
        "p99_ms": round(ordered[math.ceil(.99 * len(ordered)) - 1], 2) if ordered else None,
        "failures": sum(failures.values()), "failure_types": dict(failures),
    }
    if fault_task:
        result["events"] = fault_task.result()
    return result, acks


async def audit(topics, nodes, acknowledged):
    addresses = [node.address for node in nodes]

    async def scan(topic):
        seen = set()
        duplicates = offset = gaps = out_of_order = malformed = 0
        last_sequence = {}
        config = Config("audit", addresses)
        async with asyncio.timeout(20):
            connection = await BrokerConnection.connect(topic, config, client_id=f"audit-{topic}")
            try:
                while True:
                    payload, length, start, _ = await connection.read(topic, offset, 1, 1048576, 250)
                    if not length:
                        if start > offset:
                            offset = start
                            gaps += 1
                            continue
                        break
                    for record, _ in parse_records(payload):
                        text = decode_record(record)[1]
                        tag = text.rstrip("x")
                        producer, sequence = tag.rsplit(":", 1)
                        if len(text) != 1024 or not sequence.isdecimal():
                            malformed += 1
                            continue
                        if tag in seen:
                            duplicates += 1
                        else:
                            number = int(sequence)
                            out_of_order += number <= last_sequence.get(producer, -1)
                            last_sequence[producer] = max(number, last_sequence.get(producer, -1))
                        seen.add(tag)
                    offset += length
            finally:
                await connection.close()
        return len(acknowledged[topic] - seen), duplicates, len(seen), gaps, out_of_order, malformed

    results = await asyncio.gather(*(scan(topic) for topic in topics), return_exceptions=True)
    missing = duplicates = observed = read_gaps = reordered = malformed = 0
    scan_errors = []
    for topic, result in zip(topics, results, strict=True):
        if isinstance(result, BaseException):
            scan_errors.append({"topic": topic, "error": type(result).__name__, "acks_unverified": len(acknowledged[topic])})
        else:
            lost, duplicate, seen, gaps, out_of_order, bad = result
            missing += lost
            duplicates += duplicate
            observed += seen
            read_gaps += gaps
            reordered += out_of_order
            malformed += bad
    return dict(missing_acknowledged=missing, duplicates=duplicates, unique_records_observed=observed,
                read_gaps=read_gaps, reordered=reordered, malformed=malformed, scan_errors=scan_errors)


async def fault_cycle(controller, nodes, topics, seed, cycles):
    rng = random.Random(seed)
    events = []
    for _ in range(cycles):
        await asyncio.sleep(2)
        metadata = [await controller.manager.get_topic_metadata(topic) for topic in topics]
        leaders = sorted({meta.leader_id for meta in metadata})
        node_id = rng.choice(leaders)
        node = next(node for node in nodes if node.address.broker_id == node_id)
        affected = [meta.topic for meta in metadata if meta.leader_id == node_id]
        placements = [meta.topic for meta in metadata if node_id in meta.replica_list]
        started = perf_counter()
        await kill_node(node)

        async def elected():
            for topic in affected:
                meta = await controller.manager.get_topic_metadata(topic)
                if not meta.leader_id or meta.leader_id == node_id:
                    return False
            return True

        await wait_until(elected)
        election_time = perf_counter() - started
        await asyncio.sleep(2)
        await start_node(node, controller)
        rejoin_time = perf_counter() - started
        full_isr = True
        try:
            await wait_for_isr(controller, topics)
        except TimeoutError:
            full_isr = False
        reassigned = 0
        for topic in placements:
            meta = await controller.manager.get_topic_metadata(topic)
            reassigned += node_id in meta.isr_list
        events.append(dict(killed=node_id, affected_leaders=len(affected), old_assignments=len(placements),
                           prior_isr_assignments_restored=reassigned, election_seconds=round(election_time, 3),
                           registered_again_seconds=round(rejoin_time, 3), full_isr=full_isr))
    return events


async def run(args):
    emitted = []
    try:
        async with asyncio.timeout(360), cluster(args.brokers) as (controller, nodes):
            topics = await create_topics(controller, nodes, args.topics_per_broker)
            distribution = dict(Counter(topics.values()))
            emit({"phase": "topology", "leaders": distribution, "replication_factor": 3, "min_isr": 2})
            await wait_for_isr(controller, topics)
            all_acks = defaultdict(set)
            for publishers in args.publishers:
                result, acks = await load(
                    topics, nodes, publishers, args.seconds, f"load-{publishers}",
                    shared_bootstrap=args.shared_bootstrap,
                )
                for topic, ids in acks.items():
                    all_acks[topic].update(ids)
                emit(result)
                emitted.append(result)
            result = {"phase": "pre_fault_audit", **await audit(topics, nodes, all_acks)}
            emit(result)
            emitted.append(result)
            if args.cycles:
                result, acks = await load(
                    topics, nodes, 1, 12 * args.cycles, "fault",
                    lambda: fault_cycle(controller, nodes, topics, args.seed, args.cycles),
                    shared_bootstrap=args.shared_bootstrap,
                )
                emit(result)
                emitted.append(result)
                for topic, ids in acks.items():
                    all_acks[topic].update(ids)
                result = {"phase": "post_fault_audit", **await audit(topics, nodes, all_acks)}
                emit(result)
                emitted.append(result)
    finally:
        args.output.write_text(json.dumps(emitted, indent=2) + "\n")


async def child(identifier, port, controller_port, directory):
    from pylogstream_broker.config import (
        BrokerConfig, Config, ControllerAddress, LogConfig, ReplicaConfig, WriterConfig,
    )
    from pylogstream_broker.network.broker import Broker

    host = "127.0.0.1"
    broker = Broker(Config(
        BrokerConfig(host, int(port), [ControllerAddress("benchmark", host, int(controller_port))],
                     True, WriterConfig()),
        LogConfig(directory, 604800000, 3600000, 8 << 20, 1 << 20, 1 << 20),
        ReplicaConfig(identifier, pool_wait=0.05, min_isr_count=2),
    ))
    await broker.start_server()


if __name__ == "__main__":
    if sys.argv[1:2] == ["--child"]:
        asyncio.run(child(*sys.argv[2:]))
        sys.exit()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--brokers", type=int, default=10)
    parser.add_argument("--topics-per-broker", type=int, default=2)
    parser.add_argument("--publishers", nargs="+", type=int, default=[1, 4, 12, 24])
    parser.add_argument("--seconds", type=int, default=8)
    parser.add_argument("--cycles", type=int, default=3)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--shared-bootstrap", action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.brokers < 4 or min(args.topics_per_broker, args.seconds, *args.publishers) < 1 or args.cycles < 0:
        parser.error("use at least four brokers, positive topics, duration and publishers, and nonnegative cycles")
    asyncio.run(run(args))
