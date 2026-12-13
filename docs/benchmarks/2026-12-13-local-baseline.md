# Local benchmark and CPU profile

Completed on 2026-12-13. Nine measurement runs verified **9,000 measured messages** and 900 warm-up messages in order, with zero mismatches or timeouts. The separate instrumented run verified another 1,100 messages. Both ZooKeeper-backed sustained replication tests passed in 49.26 seconds. They checked 20 messages per case across segment rollover and leader failover, including exact contents on both surviving replicas.

![Local verified throughput and p95 latency by payload size](local-performance.png)

| Payload | Median messages/s | Min–max messages/s | Publish ack p95 | Producer to consumer p95 |
| --- | ---: | ---: | ---: | ---: |
| 128 B | 306.2 | 301.5–307.2 | 4.17 ms | 51.77 ms |
| 1 KiB | 303.2 | 205.1–304.2 | 4.32 ms | 52.15 ms |
| 64 KiB | 245.9 | 182.5–259.4 | 6.37 ms | 56.21 ms |

The latency columns show the median of the three per-run p95s. Throughput includes the time until both the final acknowledgement and the final receipt complete. The driver compares the entire numbered payload stream. The integration tests cover replication correctness separately from throughput.

## Reproduce

The application revision was `f9e0ba7f5d0bad15b72662b0b0853638378200e3` with the new benchmark driver in the working tree. The local machine used Linux 7.0.0-44-generic, Python 3.12.3, an AMD Ryzen 3 3200U, four logical CPUs, and an ext4 temporary directory. One in-process controller, broker, producer, and consumer shared an event loop over loopback TCP. The producer published sequentially with `acks=1`. The broker used default writer settings and enabled checksums. Each repetition used a new topic, warmed up for 100 messages, and measured 1,000 messages. The rate is specific to this workload. It does not establish cluster capacity.

```sh
python benchmarks/async_throughput.py --output /tmp/pylogstream-local.json
python -m cProfile -o /tmp/pylogstream-local.prof benchmarks/async_throughput.py \
  --sizes 1024 --count 1000 --repetitions 1 --output /tmp/pylogstream-profile-run.json
python -m pytest -q tests/integration/client/test_sustained_replication.py
```

Start ZooKeeper before the integration test command. It was stopped and its temporary test resources removed before the reported benchmark repeats.

## Profile observations

The separate 1 KiB `cProfile` pass captured 963,800 calls. Event-loop polling and dispatch, socket operations, and stream framing appeared near the top of the self-time table. Polling includes waiting time. These data do not establish where the CPU saturates, and the main-thread profile leaves out executor worker internals. The uninstrumented receive p95 stayed near 52–56 ms across payload sizes. A follow-up can measure how much of that latency comes from the broker's periodic watermark refresh by recording append, watermark, and response timestamps in the same run.

The [raw latency and throughput samples](local-samples.json.gz) and [CPU profile summary](local-profile.txt) are included. Timing variation was largest for the 1 KiB and 64 KiB throughput runs.

## Azure execution status

Azure CLI authentication succeeded. Both visible enabled subscriptions listed zero VMs, and the selected execution path was an existing approved VM. The measurements above are from this local workspace. No Azure compute was created or benchmarked.
