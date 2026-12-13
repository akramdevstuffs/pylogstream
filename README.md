# PyLogStream

PyLogStream is a pre-release distributed pub/sub log with segmented storage, broker replication, ZooKeeper-backed controllers, and an async Python client.

## 1. Install from the repository

Use Python 3.12 to match CI. Docker with Compose is needed for the ZooKeeper-backed example.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e protocol -e broker -e controller -e client
```

## 2. Start a local cluster

Start ZooKeeper from the repository root:

```bash
docker compose up -d zookeeper
```

Open two more terminals in the repository root and activate `.venv` in each. Start the controller first, then the broker.

```bash
# Terminal 1
pylogstream-controller
```

```bash
# Terminal 2
pylogstream-broker
```

The bundled configuration uses ZooKeeper on port 2181, the controller on 9093, and broker `replica1` on 9092. Wait for the broker to print its listening address before running the client.

## 3. Publish and consume your first messages

Save this as `quickstart.py` and run it with `python quickstart.py` in the activated environment. Each run uses a new topic so the consumer reads only this run's messages.

```python
import asyncio
from uuid import uuid4

from pylogstream_client import Config, Consumer, Producer
from pylogstream_client.config import BrokerAddress
from pylogstream_client.connection import BrokerConnection


async def main():
    topic = f"quickstart-{uuid4().hex}"
    config = Config(
        client_id=f"demo-{uuid4().hex}",
        broker_list=[BrokerAddress("replica1", "127.0.0.1", 9092)],
        acks=1,
        checksum_enable=True,
        max_wait=1000,
    )

    async with asyncio.timeout(15):
        if not await BrokerConnection.register_topic(topic, config.broker_list):
            raise RuntimeError(f"Could not register {topic}")

        async with Producer(topic, config) as producer:
            await producer.produce("hello".encode("utf-8"))
            await producer.produce("from PyLogStream".encode("utf-8"))

        async with Consumer(topic, config) as consumer:
            messages = consumer.consume()
            for _ in range(2):
                print(await anext(messages))


if __name__ == "__main__":
    asyncio.run(main())
```

The two received lines are `hello` and `from PyLogStream`. The producer accepts UTF-8 bytes and the consumer yields strings. A new consumer starts at byte offset zero and keeps its progress in memory for that consumer instance. The context managers close their connections when the block ends.

## 4. Configure the broker and client

Both service commands read `config.yaml` from the working directory by default. The controller also accepts `--config PATH` and CLI overrides for its host, port, ID, and ZooKeeper hosts. To run another broker on the same machine, run `pylogstream-broker` from its own working directory containing its own `config.yaml`.

| Server setting | Sample value | Purpose |
| --- | --- | --- |
| `controller.zk_hosts` | `127.0.0.1:2181` | ZooKeeper ensemble address |
| `controller.controller_id` | `controller-1` | Unique controller ID |
| `broker.host`, `broker.port` | `127.0.0.1`, `9092` | Broker listener and address advertised to peers and clients |
| `broker.controllers` | Ports 9093–9095 | Seed controller addresses. The local example starts the first entry. |
| `broker.checksum_enable` | `true` | Validate checksums on publish. Match this setting in each client. |
| `broker.writer_config.max_batch_wait` | `0.002` | Writer batch collection window in seconds. Batch record and byte limits live in the same section. |
| `log.log_dir` | `./data/logs` | Local segment directory. Give each broker its own directory. |
| `log.max_segment_size`, `log.rollover_ms` | 128 MiB, 1 hour | Size and age used to decide when to roll to a new segment |
| `log.sync_on_append` | `false` | Enable data and checkpoint sync before acknowledging a local append on Linux |
| `replica.id` | `replica1` | Unique broker ID. Use the same value in the client's `BrokerAddress`. |
| `replica.fetch_size`, `replica.pool_wait` | 1 MiB, 1 second | Follower fetch byte target and wait after an empty fetch |
| `replica.min_isr_count` | `1` | Minimum in-sync replicas required for `acks=-1`, including the leader |
| `replica.max_isr_lag_ms` | `10000` | ISR catch-up age threshold in milliseconds |
| `replica.replication_ack_timeout` | `10` by default | Replication acknowledgement timeout in seconds |

Client settings are Python fields on `Config`. Provide multiple `BrokerAddress` entries to give the client bootstrap and fallback addresses. Use the host and port reachable from the client. The read settings `min_size` and `max_size` are byte targets, and `max_wait` is in milliseconds. A read can exceed `max_size` to return one complete record.

| `acks` | What a successful call means |
| --- | --- |
| `0` | The client sent the request without waiting for an acknowledgement. |
| `1` | The leader appended the record to its log. |
| `-1` | The broker required the configured minimum ISR and waited for the complete record to reach the high watermark. |

For a three-broker local experiment, use distinct IDs, ports, and data directories, point all brokers at the same controller, and set `min_isr_count: 2` on each. Start all three before registering a new topic. Use `acks=-1` after the followers have caught up. An insufficient ISR fails the publish, and a timeout after local append can leave a record behind. See the [storage guarantees](docs/storage-guarantees.md) for process restart, synced appends, and the checkpoint format.

## 5. Run the tests

```bash
python -m pip install -r requirements-dev.txt
python -m pytest broker/tests protocol/tests controller/tests client/tests tests/unit

# Start ZooKeeper before the integration suite.
docker compose up -d zookeeper
python -m pytest tests/integration
```

Stop the broker and controller with Ctrl+C. Use `docker compose stop zookeeper` to stop the ZooKeeper service from the example.

See the [architecture, stabilization roadmap, and benchmark plan](docs/architecture.md) and the [changelog](CHANGELOG.md).

## Benchmark highlights

### Azure publish throughput and tail latency

- **Best median throughput — 3,907 acknowledgements/s at 32 concurrent publishers**, with **21 ms p99** publish round-trip latency.
- **Low-latency point — 2,092 acknowledgements/s at 8 publishers**, with **5 ms p99**.
- **317,739 publish acknowledgements** across the Azure sweep with **zero Locust request failures**.

Locust sent 1 KiB messages with `acks=1`. Each load level ran three times. The Azure broker and load generator shared one container.

![Locust comparison of Azure and local throughput and p99 publish latency across 1 to 256 concurrent publishers](docs/benchmarks/locust-azure-local.png)

### Ten-broker Azure cluster

**1,942.7 aggregate acknowledgements/s** at **480 concurrent publishers**, with **864.57 ms publish p99**. The sweep used 20 topics, three replicas per topic, and `acks=-1` on a shared two-vCPU Azure container.

![Ten-broker Azure cluster throughput and publish p99 by publisher count](docs/benchmarks/azure-cluster.png)

The three broker kill-and-rejoin cycles produced **21 failed or timed-out publish attempts**. The final audit found all **41,332 acknowledged IDs**, plus **3 duplicate records**. See the [cluster benchmark and fault report](docs/benchmarks/2026-12-13-azure-cluster.md).

### Verified end-to-end delivery

The local async-client baseline verified **9,000 measured messages in order**. At 1 KiB it delivered a median **303 verified messages/s** with **52.15 ms producer-to-consumer p95**. A separate Azure run verified **3,000 measured 1 KiB messages in order**, with **50.64–51.01 ms producer-to-consumer p95** across three runs. Both checks used one producer and one consumer.

![Local verified throughput and p95 publish and delivery latency for 128-byte, 1-KiB, and 64-KiB payloads](docs/benchmarks/local-performance.png)

Reproduction commands, raw results, and CPU profiles are in the [end-to-end baseline](docs/benchmarks/2026-12-13-local-baseline.md) and the [Locust saturation report](docs/benchmarks/2026-12-13-locust-saturation.md).
