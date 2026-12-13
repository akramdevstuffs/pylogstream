from pathlib import Path

from pylogstream_broker.config import LogConfig
from pylogstream_broker.log.segment_policy import SegmentPolicy
from pylogstream_broker.log.segment_memory import SegmentMemory
from pylogstream_broker.log.segment_registry import SegmentRegistry
from pylogstream_broker.log.segment_checkpoint import ensure_directory
from pylogstream_broker.log.log_reader import LogReader
from pylogstream_broker.log.log_writer import LogWriter
from pylogstream_broker.log.error import TopicDoesntExistsError

class LogManager:
    def __init__(self, config: LogConfig):
        self.config = config
        self.policy = SegmentPolicy(config.retension_ms, config.rollover_ms, config.max_segment_size)
        if config.sync_on_append:
            ensure_directory(Path(config.log_dir).resolve())
        self._registry = SegmentRegistry(config.log_dir)
        self._registry.recover()
        self._memory = SegmentMemory(
            config.segment_cache_size, 
            config.init_segment_size, 
            config.segment_size_inc,
            self.policy
            )
        self._reader = LogReader(self._registry, self._memory)
        self._writer = LogWriter(self._registry, self._memory, self.policy, sync_on_append=config.sync_on_append)
    
    def create_topic(self, topic):
        try:
            # Check if topic already exists
            self._registry.get_segment(topic)
        except TopicDoesntExistsError:
            # Topic doesn't exists, create a new one
            self._registry.create_segment(topic, 0)

    def read(self, topic, offset, size):
        return self._reader.read(topic, offset, size)

    def read_bytes(self, topic, offset,size):
        return self._reader.read_bytes(topic, offset, size)
    
    def append(self, topic, data):
        return self._writer.write(topic, data)

    def append_replica_batch(self, topic: str, expected_offset: int, data: bytes) -> int:
        return self._writer.write_replica_batch(topic, expected_offset, data)

    def append_batch(self, topic, data: list[bytes]):
        return self._writer.write_batch(topic, data)
    
    def get_latest_offset(self, topic):
        return self._registry.get_latest_offset(topic)
    
    def get_start_offset(self, topic):
        return self._registry.get_start_offset(topic)