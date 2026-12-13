import asyncio
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

from pylogstream_broker.config import WriterConfig
from pylogstream_broker.log.error import LogError
from pylogstream_broker.log.log_manager import LogManager

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class WriteRequest:
    producer_id: str
    topic: str
    data: bytes
    created_at: float
    callback: asyncio.Future | None = None


class Writer:
    def __init__(self, log_manager: LogManager, config: WriterConfig):
        self.__log_manager = log_manager
        self.config = config
        self.topic_queue: dict[str, asyncio.Queue[WriteRequest | None]] = {}
        self.topic_task: dict[str, asyncio.Task] = {}
        self.running = True
        self.executor = ThreadPoolExecutor(max_workers=config.max_workers)
        self._shutdown: asyncio.Task | None = None

    def submit(self, request: WriteRequest) -> None:
        if not self.running:
            raise LogError("Writer is closing")
        if request.topic not in self.topic_task:
            queue: asyncio.Queue[WriteRequest | None] = asyncio.Queue()
            self.topic_queue[request.topic] = queue
            self.topic_task[request.topic] = asyncio.create_task(
                self._topic_collector(request.topic, queue)
            )
        self.topic_queue[request.topic].put_nowait(request)

    async def close(self) -> None:
        if self._shutdown is None:
            self.running = False
            self._shutdown = asyncio.create_task(self._close())
        await asyncio.shield(self._shutdown)

    async def _close(self) -> None:
        for queue in self.topic_queue.values():
            pending = []
            while not queue.empty():
                pending.append(queue.get_nowait())
            self._fail_batch(pending, "Writer is closing")
            queue.put_nowait(None)
        try:
            await asyncio.gather(*self.topic_task.values())
        finally:
            await asyncio.to_thread(self.executor.shutdown)

    async def _topic_collector(
        self, topic: str, queue: asyncio.Queue[WriteRequest | None]
    ) -> None:
        loop = asyncio.get_running_loop()
        while (first := await queue.get()) is not None:
            batch = [first]
            size = len(first.data)
            deadline = first.created_at + self.config.max_batch_wait
            while len(batch) < self.config.max_batch_size and size < self.config.max_batch_bytes:
                try:
                    # The deadline limits waiting for new work. Requests already
                    # queued can still be included without adding that wait.
                    request = queue.get_nowait()
                except asyncio.QueueEmpty:
                    remaining = deadline - time.time()
                    if remaining <= 0:
                        break
                    try:
                        async with asyncio.timeout(remaining):
                            request = await queue.get()
                    except TimeoutError:
                        break
                if request is None:
                    self._fail_batch(batch, "Writer is closing")
                    return
                batch.append(request)
                size += len(request.data)

            if not self.running:
                self._fail_batch(batch, "Writer is closing")
                return

            # Await each flush to preserve ordering within a topic. Other topics
            # can still use the thread pool while this write is in flight.
            try:
                offsets = await loop.run_in_executor(
                    self.executor, self.__log_manager.append_batch, topic,
                    [request.data for request in batch],
                )
            except Exception as exc:
                logger.exception("Storage append failed for topic %s", topic)
                self._fail_batch(batch, "Storage append failed", exc)
                continue

            for request, offset in zip(batch, offsets, strict=True):
                if request.callback is not None and not request.callback.done():
                    request.callback.set_result(offset)

    @staticmethod
    def _fail_batch(
        batch: list[WriteRequest], message: str, cause: Exception | None = None,
    ) -> None:
        for request in batch:
            if request.callback is not None and not request.callback.done():
                error = LogError(message)
                error.__cause__ = cause
                request.callback.set_exception(error)
