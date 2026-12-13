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
