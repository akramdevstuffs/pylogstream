from pylogstream_broker.log.segment_registry import SegmentRegistry, SegmentMeta, SegmentState
from pylogstream_broker.log.segment_memory import SegmentMemory
from pylogstream_broker.log.error import TopicDoesntExistsError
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
    def __init__(self, registry:SegmentRegistry, memory: SegmentMemory, policy: SegmentPolicy):
        self.__registry = registry
        self.__memory = memory
        self.__policy = policy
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

    def _append_framed(self, topic: str, data: bytes) -> int:
        try:
            meta = self.__registry.get_segment(topic)
        except TopicDoesntExistsError:
            meta = self.__registry.create_segment(topic, 0)
        if self.__policy.should_rollover(meta, len(data)) and meta.size:
            meta = self._rollover(topic)
        write_offset = meta.get_end_offset()
        file_offset = meta.get_file_end_offset()
        if file_offset == 0:
            # Initialize the checkpoint before the mmap can create a segment file.
            write_checkpoint(meta.path, 0)
        with self.__memory.acquire(meta) as handle:
            handle.write(file_offset, data)
        write_checkpoint(meta.path, file_offset + len(data))
        self.__registry.advance_offset(meta, len(data))
        return write_offset

    def write_batch(self, topic: str, batch: list[bytes]):
        offsets = []
        # TODO: Impletement batch writes to minimize syscall overhead
        for msg in batch:
            offset = self.write(topic, msg)
            offsets.append(offset)
        return offsets
    
    def _rollover(self, topic: str) -> SegmentMeta:
        """Close the active segment and open a new segment
           Returns the new SegmentMeta
        """
        base_offset: int = 0
        try:
            meta = self.__registry.get_segment(topic)
            self.__registry.progress_state(meta, SegmentState.SEALED)
            base_offset = meta.get_end_offset()
        except TopicDoesntExistsError:
            pass
        meta = self.__registry.create_segment(topic, base_offset)
        return meta