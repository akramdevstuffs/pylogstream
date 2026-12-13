# Storage checkpoint benchmark

The first checkpoint implementation exposed a batching regression. The writer stopped collecting as soon as the oldest request's batching window expired, even when requests were already queued. That led to more checkpoint replacements under backlog. The follow-up lets a batch drain ready requests while keeping the wait for new arrivals bounded.

| Revision | Verified messages/s, one producer | End-to-end p99, one producer | Locust acknowledgements/s, 32 publishers | Locust publish p99 |
| --- | ---: | ---: | ---: | ---: |
| Before storage changes, `0ddf2fd` | 297 | 54.35 ms | 2,568 | 23 ms |
| Checkpoints before ready-queue fix, `947b830` | 253 | 54.61 ms | 673 | 79 ms |
| Checkpoints after ready-queue fix, `8145a7f` | 235 | 54.87 ms | 2,714 | 21 ms |

![Local throughput and publish p99 under 32 Locust publishers before checkpoints, after initial checkpoints, and after the queue fix](storage-checkpoints.png)

The ready-queue fix recovered concurrent throughput in these short runs. The high-load ranges for the old and final code overlapped, so this does not establish a throughput improvement over the old code. Single-producer throughput was about 21% lower after the storage changes. Replacing a checkpoint for each unbatched write is a candidate to measure, alongside scheduling overhead. The results do not isolate each cost.

Each row is the median of three runs on the local loopback setup used for the [earlier baseline](2026-12-13-local-baseline.md). The workload used 1 KiB records, `acks=1`, and the default `sync_on_append: false`. The async client verified 1,000 measured records plus 100 warm-up records per run. The Locust test ran for eight seconds per repetition with one in-flight publish per client. It checks publish acknowledgements. All nine Locust runs recorded zero request failures. These measurements do not quantify the cost of enabling sync.

## Reproduce

Use an isolated checkout at each listed revision and install that revision's local packages. Run these commands with the same host, settings, and benchmark drivers:

```sh
python benchmarks/async_throughput.py --sizes 1024 --count 1000 \
  --repetitions 3 --output /tmp/pylog-integrity.json
python benchmarks/locust_sweep.py --users 32 --seconds 8 \
  --repetitions 3 --output /tmp/pylog-locust
```

See [per-run metrics](storage-checkpoint-samples.csv). The broker TCP restart test, storage fault-injection tests, and both final ZooKeeper-backed sustained failover cases passed. The ZooKeeper test container was removed before performance measurement and the final verification container was removed afterward.
