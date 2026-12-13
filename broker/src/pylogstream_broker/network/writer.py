from dataclasses import dataclass
from typing import Dict
import asyncio
import logging
from pylogstream_broker.log.log_manager import LogManager
import time
from concurrent.futures import ThreadPoolExecutor
from pylogstream_broker.config import WriterConfig
from pylogstream_broker.log.error import LogError

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class WriteRequest:
    producer_id:str
    topic: str
    data: bytes
    created_at: float
    callback: asyncio.Future|None = None

class Writer:
    def __init__(
            self, 
            log_manager: LogManager,
            config: WriterConfig
    ):
        self.__log_manager = log_manager
        self.config = config
        self.topic_queue: Dict[str, asyncio.Queue[WriteRequest]] = dict()
        self.topic_task: Dict[str, asyncio.Task] = dict()

        self.running = True

        self.executor = ThreadPoolExecutor(max_workers=config.max_workers)
    
    def submit(self, req: WriteRequest):
        # Submit the write request
        # Starts the collector coroutine if not active
        if req.topic not in self.topic_task:
            if req.topic not in self.topic_queue:
                self.topic_queue[req.topic] = asyncio.Queue()
            self.topic_task[req.topic] = asyncio.create_task(self._topic_collector(req.topic))

        self.topic_queue[req.topic].put_nowait(req)
    
    async def close(self):
        self.running = False
        for topic, task in self.topic_task.items():
            task.cancel()
        for topic, q in self.topic_queue.items():
            # Drain the queue and set exception for pending requests
            while not q.empty():
                req = await q.get()
                if req.callback:
                    req.callback.set_exception(Exception("Writer is closing"))
        self.executor.shutdown(wait=True)

    async def _topic_collector(self, topic: str):
        q: asyncio.Queue[WriteRequest] = self.topic_queue[topic]

        batch: list[WriteRequest] = []
        batch_bytes = 0
        start_time: float | None = None

        while self.running:

            # wait for first element if batch empty
            if not batch:
                req = await q.get()
                batch.append(req)
                batch_bytes += len(req.data)
                start_time = req.created_at
                continue

            assert(start_time)
            # compute remaining wait time
            elapsed = time.time() - start_time
            remaining = self.config.max_batch_wait - elapsed

            try:
                req = await asyncio.wait_for(q.get(), timeout=max(0, remaining))

                batch.append(req)
                batch_bytes += len(req.data)

                if (
                    len(batch) >= self.config.max_batch_size
                    or batch_bytes >= self.config.max_batch_bytes
                ):
                    self.executor.submit(self._flush_batch, topic, batch, asyncio.get_running_loop())
                    batch = []
                    batch_bytes = 0
                    start_time = None

            except asyncio.TimeoutError:
                # timeout reached -> flush
                if batch:
                    self.executor.submit(self._flush_batch, topic, batch, asyncio.get_running_loop())
                    batch = []
                    batch_bytes = 0
                    start_time = None
    
    def _flush_batch(
        self, topic: str, batch: list[WriteRequest], loop: asyncio.AbstractEventLoop,
    ) -> None:
        try:
            offsets = self.__log_manager.append_batch(topic, [request.data for request in batch])
        except Exception as exc:
            logger.exception("Storage append failed for topic %s", topic)
            loop.call_soon_threadsafe(self._fail_batch, batch, exc)
            return

        for offset, request in zip(offsets, batch, strict=True):
            if request.callback is not None:
                loop.call_soon_threadsafe(self._complete_write, request.callback, offset)

    @staticmethod
    def _complete_write(callback: asyncio.Future, offset: int) -> None:
        if not callback.done():
            callback.set_result(offset)

    @staticmethod
    def _fail_batch(batch: list[WriteRequest], cause: Exception) -> None:
        for request in batch:
            if request.callback is not None and not request.callback.done():
                error = LogError("Storage append failed")
                error.__cause__ = cause
                request.callback.set_exception(error)
