# PyLogStream

PyLogStream is a pre-release distributed pub/sub log with segmented local storage, topic leaders and followers, ZooKeeper-backed controller coordination, and an async Python client.

## Development

Use Python 3.12 to match CI. From the repository root:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt
python -m pip install -e protocol -e 'broker[dev]' -e controller -e client
python -m pytest broker/tests protocol/tests controller/tests tests/unit
```

To run the cluster integration suite, start ZooKeeper first:

```bash
docker compose up -d zookeeper
python -m pytest tests/integration
```

To start the example cluster with one broker, run `pylogstream-controller` in one terminal and `pylogstream-broker` in another. Both read the root `config.yaml` by default. The sample uses `min_isr_count: 1` for a single broker.

See the [architecture and stabilization roadmap](docs/architecture.md) for component responsibilities, replication decisions, and the benchmark plan. Behavioral changes are recorded in the [changelog](CHANGELOG.md).
