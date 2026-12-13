# Changelog

## Unreleased

### Replication

- Enforce the configured minimum ISR for `acks=-1` and wait for the complete record's exclusive end offset. Report insufficient ISR or an expired replication wait to the client.
- Validate follower batches as complete framed records before appending at the expected local log end. Resume follower connections after leader connection loss.
- Track ISR lag with a monotonic clock, admit replicas after catch-up, and handle concurrent high-watermark waits for the same offset.
- Keep metadata request correlation IDs across the broker hop. Let reconnect tasks run after socket loss and advance consumer offsets before yielding records.

### Tests and documentation

- Cover repeated replicated writes, copy and sendfile fetches, invalid replica batches, ISR expiry, and concurrent watermark waits.
- Exercise consumer resume after leader loss through the full test path. Integration tests use a caller-started ZooKeeper service.
- Document the architecture, replication decisions, stabilization roadmap, and benchmark plan.

- Add a client quickstart with a local cluster walkthrough, configuration reference, and acknowledgement examples.
- Make topic registration try other broker addresses after failures and close every opened connection. Reject truncated record batches during protocol decoding.
- Exercise sustained three-broker replication across segment rollover and leader loss. Verify the exact stream and both surviving replica logs with single-record and batched pulls.

### Storage

- Recover logical segment lengths and record offsets after a broker restart. Reject missing checkpoints and malformed records inside a saved boundary.
- Add optional `log.sync_on_append` for synced data and checkpoint publication before local acknowledgement. Surface storage errors to waiting clients.
- Preserve per-topic write order, checkpoint batches once per segment, and resolve pending writer requests during shutdown.
