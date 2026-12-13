from pylogstream_broker.log.segment_registry import SegmentRegistry, SegmentMeta, SegmentState
from pylogstream_broker.log.segment_memory import SegmentMemory
from pylogstream_broker.log.error import LogStateError, TopicDoesntExistsError
from pylogstream_broker.log.segment_checkpoint import write_checkpoint
from pylogstream_broker.log.segment_policy import SegmentPolicy
from collections import defaultdict
import threading

class LogWriter:
    """
    Provides writes methods by hiding WAL complexity
    Internally serializes the writes.
    Uses one writer per topic.
    """
    def __init__(
        self, registry: SegmentRegistry, memory: SegmentMemory, policy: SegmentPolicy,
        *, sync_on_append: bool = False,
    ):
        self.__registry = registry
        self.__memory = memory
        self.__policy = policy
        self._sync_on_append = sync_on_append
        self._failed_topics: set[str] = set()
        self.__writer_lock = defaultdict(threading.Lock)
        self.__lock = threading.Lock()
    
    def get_writer_lock(self, topic) -> threading.Lock:
        with self.__lock:
            return self.__writer_lock[topic]
    
    def write(self, topic: str, data: bytes) -> int:
        """Append a record and return its starting byte offset."""
        record = len(data).to_bytes(4, "big") + data
        with self.get_writer_lock(topic):
            return self._append_framed(topic, record)

    def write_replica_batch(self, topic: str, expected_offset: int, data: bytes) -> int:
        """Append complete, already framed records and return the exclusive end offset."""
        cursor = 0
        while cursor < len(data):
            if len(data) - cursor < 4:
                raise ValueError("Incomplete replica record length")
            size = int.from_bytes(data[cursor:cursor + 4], "big")
            cursor += 4 + size
            if cursor > len(data):
                raise ValueError("Incomplete replica record payload")

        with self.get_writer_lock(topic):
            if self.__registry.get_latest_offset(topic) != expected_offset:
                raise ValueError("Replica append offset differs from local log end")
            if data:
                self._append_framed(topic, data)
            return expected_offset + len(data)

    def _current_segment(self, topic: str) -> SegmentMeta:
        if topic in self._failed_topics:
            raise LogStateError("Storage state requires reopening after a sync failure")
        try:
            return self.__registry.get_segment(topic)
        except TopicDoesntExistsError:
            return self.__registry.create_segment(topic, 0)

    def _append_framed(self, topic: str, data: bytes) -> int:
        meta = self._current_segment(topic)
        if self.__policy.should_rollover(meta, len(data)) and meta.size:
            meta = self._rollover(meta)
        self._commit_framed(meta, data)
        return meta.get_end_offset()

    def _commit_framed(self, meta: SegmentMeta, data: bytes | bytearray) -> None:
        file_offset = meta.get_file_end_offset()
        try:
            if file_offset == 0:
                # Initialize the checkpoint before the mmap can create a segment file.
                write_checkpoint(meta.path, 0, sync=self._sync_on_append)
            with self.__memory.acquire(meta) as handle:
                handle.write(file_offset, data)
                if self._sync_on_append:
                    handle.sync()
            write_checkpoint(meta.path, file_offset + len(data), sync=self._sync_on_append)
        except OSError:
            if self._sync_on_append:
                # A failed directory sync can leave the new marker visible on disk.
                # Block appends until the registry is reconstructed from that marker.
                self._failed_topics.add(meta.topic)
            raise
        self.__registry.advance_offset(meta, len(data))

    def write_batch(self, topic: str, batch: list[bytes]) -> list[int]:
        if not batch:
            return []
        offsets = []
        with self.get_writer_lock(topic):
            meta = self._current_segment(topic)
            framed = bytearray()
            for payload in batch:
                record_size = 4 + len(payload)
                if (meta.size or framed) and self.__policy.should_rollover(
                    meta, len(framed) + record_size
                ):
                    if framed:
                        self._commit_framed(meta, framed)
                        meta = self.__registry.get_segment(topic)
                        framed.clear()
                    meta = self._rollover(meta)
                offsets.append(meta.get_end_offset() + len(framed))
                framed.extend(len(payload).to_bytes(4, "big"))
                framed.extend(payload)
            self._commit_framed(meta, framed)
        return offsets

    def _rollover(self, meta: SegmentMeta) -> SegmentMeta:
        self.__registry.progress_state(meta, SegmentState.SEALED)
        return self.__registry.create_segment(meta.topic, meta.get_end_offset())
