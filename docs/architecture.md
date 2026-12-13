# PyLogStream architecture and stabilization roadmap

## Project stage

PyLogStream is a pre-release distributed log prototype. All four packages declare version 0.1.0. Local append and pull, controller registration and placement, broker replication, and async client routing have working implementations. Cluster recovery and the on-disk durability contract still need release gates.

| Component | Owns | Current gap |
| --- | --- | --- |
| Protocol | Request and response framing, correlation IDs, wire codecs | Binary publish, input bounds, and golden compatibility fixtures |
| Broker network and writer | Client sessions, command dispatch, per-topic write batching | Ordered batch completion, bounded queues, shutdown, and propagation of storage failures |
| Broker log | Record framing, segment offsets, mmap access, and rollover | Restart recovery, corruption detection, flush guarantees, and explicit handle lifetime |
| Broker replication | Leader and follower roles, replica fetch progress, ISR, and watermark | Leader epochs, validated resume, truncation, and recovery after restart |
| Controller | Broker membership, topic assignments, ZooKeeper-backed metadata, and elections | Safe election when the ISR is unavailable, session fencing, and isolated ZooKeeper fixtures |
| Client | Async produce and consume, correlated responses, and connection recovery | Explicit retry and duplicate-write semantics, persisted consumer offsets, and a stable payload API |

A publish request flows through the protocol decoder, broker writer, and log. Followers fetch already framed records from the leader and report their new log end in the next fetch. The controller distributes role assignments. Clients query metadata to find the leader and track consume offsets in byte positions.

## Decisions

### Accepted and implemented locally — minimum in-sync replicas

The existing record format is a four-byte big-endian payload length followed by the stored payload. Publish responses return the starting byte offset. A replicated acknowledgement waits for the exclusive end offset of that record. The follower appends complete, already framed records only at its expected local end, then reports the new end to the leader.

With `acks=-1`, the leader checks `min_isr_count` before submitting a write, waits for the record to reach the high watermark, and checks the current ISR before acknowledging. A follower must report catch-up to enter the ISR. Lag expiry uses a monotonic clock and interprets `max_isr_lag_ms` in milliseconds. A replication wait defaults to 10 seconds and is configurable through `replica.replication_ack_timeout` in seconds. A timeout after append can leave a record in the log. This acknowledgement covers replication to broker logs. A power-loss durability guarantee requires the flush and recovery work below.

### Accepted for the next recovery milestone — wait for a safe replica

When no in-sync replica is available, keep the topic unavailable until a safe replica can lead. The current controller still has a fallback election path that can select an out-of-sync replica. Enforcing this policy requires a recoverable record of the last safe replicas and committed offset, plus epoch fencing for older leaders. A returning broker must prove it has the required log before it can become leader. The milestone must cover the transition to unavailable and safe recovery in the same test.

## Roadmap

1. **Make failures reproducible.** Run the broker, protocol, controller, and root unit suites independently of the ZooKeeper integration suite. Add bounded waits, ephemeral ports, and case-local cluster state. Gate on repeated publish, ISR loss, reconnect, and exact ordered payloads before and after failover. Use the changelog to record behavioral and compatibility changes.
2. **Make log storage independently testable.** Centralize record encoding and committed-range validation. Test offsets at segment boundaries, truncated prefixes, oversized records, I/O failures, concurrent rollover, and shutdown. Add process-restart and crash recovery with a documented flush contract. Gate on replay producing the same offsets and complete records from existing segment data.
3. **Make replication recovery enforceable.** Separate deterministic ISR and watermark decisions from async scheduling and transport. Add leader epochs, checks for stale metadata and divergent suffixes, and a persisted commit boundary. Implement the safe-election decision with controller and broker contract tests. Gate on partitions, all-ISR loss, stale leader writes, and recovery with zero loss of acknowledged records.
4. **Harden broker and client contract boundaries.** Separate request dispatch from socket lifecycle, and route log writes through explicit completion results. Test storage exceptions, canceled requests, reconnect under delivery uncertainty, and checksum behavior end to end. Specify publish retry semantics, then build consumer offset persistence around the agreed contract.
5. **Measure the baseline and package a release.** Replace benchmark clients that reference the removed synchronous client or legacy wire format. Run the matrix below on the first correctness-passing baseline. Finish installation, upgrade, and recovery documentation before tagging a release.

## Benchmark and profiling plan

See the [measured local baseline](benchmarks/2026-12-13-local-baseline.md) and use the [run write-up template](benchmarks/run-template.md) after each completed or aborted session.

- Use the current async client and pin the Git revision, Python version, machine, filesystem, broker settings, and warm-up duration. Save raw samples with the workload settings. Use the same machine and at least three repetitions per configuration before comparing revisions.
- Measure log append and read independently with 128 B, 1 KiB, and 64 KiB records. Compare single writes and batches, warm and cold caches, and rollover. Capture bytes per second, p50/p95/p99 latency, allocations, and disk activity.
- Compare one broker with `min_isr_count=1` and three brokers with `min_isr_count=2`. Vary producer concurrency, `acks=1/-1`, follower polling intervals, and fetch sizes on both sides of the 1 KiB copy/sendfile branch. Track producer latency, throughput, replica lag, ISR changes, CPU, and RSS.
- Inject a follower slowdown, leader loss with an ISR survivor, and loss of every ISR member. Measure acknowledgement errors, time to recover, and how many acknowledged records survive. Verify exact record order and contents before accepting any performance comparison.
- Use `cProfile` for isolated codec and storage CPU time, `tracemalloc` in a separate allocation run, and process CPU and I/O counters for cluster runs. Profile queue delay, mmap resizing, sendfile, and replica acknowledgement waits before proposing optimizations.

## Next implementation slice

Start with a storage recovery contract. Add a test that writes across two segment files, stops the broker process, reopens the same data directory, and verifies the exact payloads and exclusive offsets. Extend it with a partial final record and injected write or flush failure. Decide how committed offsets are persisted before implementing log reopening. Then add leader epochs and tests that fence stale leaders and keep topics unavailable when there is no provably safe replica. Capture a clean benchmark baseline after the correctness gates pass.
