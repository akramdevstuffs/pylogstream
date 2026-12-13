from pylogstream_protocol.commands import ReplicaCommand, ReplicaFetchCommand
from pylogstream_protocol.response import (
    ReplicaResponse, 
    ReplicaFetchBytesResponse, 
    ReplicaFetchFileResponse,
)
from pylogstream_broker.replication.error import UnauthorisedReplica
from pylogstream_broker.log.log_manager import LogManager

from collections import defaultdict
import time
import asyncio
from contextlib import suppress

class ReplicaLeader:

    def __init__(
            self,
            topic: str,
            id: str,
            replica_list: list[str],
            log_manager: LogManager,
            min_isr_count: int = 2,
            max_isr_lag_ms: int = 10000
            ):
        self.topic = topic
        self.id = id
        self.replica_list = replica_list

        self.min_isr_count = min_isr_count
        self.max_isr_lag_ms = max_isr_lag_ms

        # Initially only leader is part of ISR
        self.in_sync_replica = [id]

        self.replica_offset: dict[str, int] = defaultdict(int)

        self.log_manager = log_manager

        # Init the hw_water queue
        self._hw_waiters: dict[asyncio.Future, int] = {}

        # On init first fetch the current Log End offset of leader
        self.replica_offset[id] = self.log_manager.get_latest_offset(self.topic)
        # Compute the initial HW based on leader LEO
        # Internal HW, may store stale values
        self._high_watermark = self._compute_high_watermark()

        # Stores the last timestamp of a replica when it reached till LEO of leader
        self.replica_last_caught_up: dict[str, float] = defaultdict(float)

        self._refresh_hw_loop_task = asyncio.create_task(self._refresh_high_watermark_loop())
    
    def handle(self, cmd: ReplicaCommand) -> ReplicaResponse:
        # TODO: Proper route handling for normal replicaCommands
        if not isinstance(cmd, ReplicaFetchCommand):
            raise Exception("Not a fetch command")
        if not cmd.replica_id in self.replica_list:
            raise UnauthorisedReplica(cmd.replica_id, self.replica_list)

        # Fetch leo to send with resposne
        log_end_offset = self.get_log_end_offset()

        # Fetch hw to send with response
        high_watermark = self.get_high_watermark()

        # Check if replica is completely replicated the leader
        if not self.log_manager.get_start_offset(self.topic) <= cmd.offset <= log_end_offset:
            raise ValueError("Replica fetch offset is outside the local log")
        if cmd.size <= 0:
            raise ValueError("Replica fetch size must be positive")
        if cmd.offset == log_end_offset:
            self.replica_last_caught_up[cmd.replica_id] = time.monotonic()
        
        # Commit the last fetched offset as processed by the replica
        self.replica_offset[cmd.replica_id] = cmd.offset

        if cmd.offset == log_end_offset:
            return ReplicaFetchBytesResponse(
                cmd.topic,
                log_end_offset,
                high_watermark,
                0,
                b""
            )

        # Limit reads to the log end captured in the response header.
        size = min(cmd.size, log_end_offset - cmd.offset)
        if cmd.size <= 1024:
            res = self.log_manager.read_bytes(cmd.topic, cmd.offset, size)
            return ReplicaFetchBytesResponse(
                cmd.topic, 
                log_end_offset,
                high_watermark,
                len(res.data),
                res.data
                )
        else:
            with self.log_manager.read(cmd.topic, cmd.offset, size) as res:
                return ReplicaFetchFileResponse(
                    cmd.topic, 
                    log_end_offset,
                    high_watermark,
                    res.file_slice.batch_size,
                    res.file_slice.filepath, 
                    res.file_slice.offset, 
                    res.file_slice.batch_size
                )
        
    async def wait_for_hw(self, offset: int, timeout: float | None = None) -> bool:
        if self.get_high_watermark() >= offset:
            return True

        future = asyncio.get_running_loop().create_future()
        self._hw_waiters[future] = offset
        try:
            return await asyncio.wait_for(future, timeout)
        except TimeoutError:
            return False
        finally:
            self._hw_waiters.pop(future, None)

    async def close(self) -> None:
        self._refresh_hw_loop_task.cancel()
        with suppress(asyncio.CancelledError):
            await self._refresh_hw_loop_task
        for future in self._hw_waiters:
            if not future.done():
                future.set_result(False)

    def can_acknowledge(self, offset: int = 0) -> bool:
        return len(self.in_sync_replica) >= self.min_isr_count and all(
            replica == self.id or self.replica_offset[replica] >= offset
            for replica in self.in_sync_replica
        )

    def get_log_end_offset(self):
        return self.log_manager.get_latest_offset(self.topic)
    
    def _compute_high_watermark(self) -> int:
        # An internal function to update highwatermark
        if not self.in_sync_replica:
            return 0
        
        # Updating the leader own log end offset
        self.replica_offset[self.id] = self.get_log_end_offset()

        return min(self.replica_offset[r] for r in self.in_sync_replica)
    
    def refresh_high_watermark(self):
        """ An internal function to refresh the high watermark and notify waiters if it has increased """
        old_hw = self._high_watermark
        new_hw = self._compute_high_watermark()
        if new_hw > old_hw:
            self._high_watermark = new_hw
            self._notify_hw_waiters(new_hw)
            return True
        return False
    
    def get_high_watermark(self) -> int:
        return self._high_watermark
    
    def _notify_hw_waiters(self, high_watermark: int):
        for future, offset in self._hw_waiters.items():
            if offset <= high_watermark and not future.done():
                future.set_result(True)

    async def _refresh_high_watermark_loop(self):
        # An internal function to update highwatermark in a loop
        try:
            while True:
                self.refresh_high_watermark()
                await asyncio.sleep(0.05)
        except asyncio.CancelledError:
            return

    def _update_isr(self):
        now = time.monotonic()
        max_lag = self.max_isr_lag_ms / 1000
        self.in_sync_replica = [self.id]
        for replica in self.replica_list:
            if replica == self.id or replica not in self.replica_last_caught_up:
                continue
            if (
                now - self.replica_last_caught_up[replica] <= max_lag
                and self.replica_offset[replica] >= self._high_watermark
            ):
                self.in_sync_replica.append(replica)
