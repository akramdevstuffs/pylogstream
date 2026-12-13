# Storage guarantees

## Iterations

Each iteration has a regression test and a separate commit.

1. **Recover after a process exits.** Save the logical end of each mmap segment independently from its allocated capacity. Rebuild the registry on open, preserve byte offsets across rollover, and continue appending at the recovered end. Test with a subprocess that exits without running cleanup.
2. **Reject corrupt data and recover from interrupted writes.** Validate committed frame boundaries at open and cover partial prefixes and payloads beyond the recorded end. Define migration of older segments and return storage failures to the caller.
3. **Offer an explicit durable append mode.** Flush record data before publishing the end marker, sync the marker and its directory, and only then acknowledge the local write. Exercise injected flush failures and document acknowledgement semantics.
4. **Order writes and close storage safely.** Complete the batching and shutdown work needed to prevent lost write futures and limit per-record checkpoint overhead. Measure the new path against the existing benchmark before making performance claims.

Replicated commit recovery and leader fencing require a separate controller and broker contract. This work first establishes the local log boundary those features can rely on.

## Recovery format

Each `.log` file is paired with an `.end` file containing its logical length as an unsigned eight-byte big-endian integer. Recovery validates committed record boundaries and adjacency between segments. Bytes past the checkpoint are outside the readable log and may be overwritten by the next append. An older segment directory without checkpoints is rejected at startup. Use a new data directory when upgrading from a version without checkpoints.

## Acknowledgements and sync

With the default `log.sync_on_append: false`, a successful append updates the checkpoint for process restart. It does not promise survival of a host crash or power loss. Set `log.sync_on_append: true` on a supported Linux filesystem to flush the mmap and fsync the segment before atomically replacing and syncing its checkpoint. The broker acknowledges a successful local append after those operations complete. Apply the setting to each broker whose replica you want synced. This setting provides a local durability boundary. Leader election and the replicated commit boundary have separate recovery requirements.

A failed sync returns a storage error and blocks further writes to that topic until the log is reopened. If the directory sync fails after checkpoint replacement, the final outcome of that append is uncertain. Recovery follows the checkpoint found on disk. The tests exercise ordering and injected failures. They do not simulate physical power loss.

## Batching and shutdown

The writer has one in-flight batch per topic. It writes consecutive records into each segment under the topic lock and checkpoints once per segment chunk. A request completed before shutdown retains its result. An in-flight batch finishes, while queued and collected requests receive an explicit shutdown error. A batch that spans segments may have persisted a prefix before a later segment fails. Retrying an unacknowledged batch can therefore duplicate records.

Each data directory belongs to one broker process. Automatic retention, deletion safety, and durable replicated commit recovery remain follow-up work.

The [checkpoint benchmark](benchmarks/2026-12-13-storage-checkpoints.md) preserves the previous baseline, the initial batching regression, and the result after fixing it.
