from dataclasses import dataclass, field
from enum import Enum, auto
from time import time

class SegmentState(Enum):
    ACTIVE = auto()
    SEALED = auto()
    EXPIRED = auto()
    DELETED = auto()

@dataclass(frozen=True)
class SegmentMeta:
    topic: str 
    base_offset: int
    path: str
    state: SegmentState = SegmentState.ACTIVE
    created_at: float = field(default_factory=time)
    size: int = 0

    def get_id(self) -> tuple[str, int]:
        return self.topic, self.base_offset
    
    def get_filepath(self) -> str:
        return self.path
    
    def is_mutable(self) -> bool:
        return self.state == SegmentState.ACTIVE
    
    def get_end_offset(self) -> int:
        """Returns the offset of the next message to be written in this segment"""
        return self.base_offset + self.size
    
    def get_file_end_offset(self) -> int:
        """Returns the file offset of the next message to be written in this segment"""
        return self.size