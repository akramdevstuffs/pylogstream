"""Record the logical end separately from mmap file capacity."""

import os
from pathlib import Path

from pylogstream_broker.log.error import LogStateError


def checkpoint_path(segment_path: str | Path) -> Path:
    return Path(segment_path).with_suffix(".end")


def write_checkpoint(segment_path: str | Path, size: int) -> None:
    path = checkpoint_path(segment_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".end.tmp")
    with temporary.open("wb") as stream:
        stream.write(size.to_bytes(8, "big"))
    os.replace(temporary, path)


def read_checkpoint(segment_path: Path) -> int:
    path = checkpoint_path(segment_path)
    try:
        data = path.read_bytes()
    except FileNotFoundError as exc:
        raise LogStateError(f"Missing logical end checkpoint for {segment_path}") from exc
    if len(data) != 8:
        raise LogStateError(f"Invalid logical end checkpoint for {segment_path}")
    return int.from_bytes(data, "big")


def validate_checkpoint(segment_path: Path, size: int) -> None:
    """Check that the saved boundary contains only complete framed records."""
    with segment_path.open("rb") as stream:
        offset = 0
        while offset < size:
            if size - offset < 4:
                raise LogStateError(f"Incomplete record length inside saved boundary for {segment_path}")
            length = int.from_bytes(stream.read(4), "big")
            offset += 4 + length
            if offset > size:
                raise LogStateError(f"Incomplete record payload inside saved boundary for {segment_path}")
            stream.seek(length, os.SEEK_CUR)
