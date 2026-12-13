import asyncio
import logging

from pylogstream_broker.log.error import LogError
from pylogstream_broker.log.log_manager import LogManager
from pylogstream_protocol.commands import ReplicaFetchCommand
from pylogstream_protocol.encoder import encode_command
from pylogstream_protocol.framer import PREFIX_SIZE, decode_length
from pylogstream_protocol.parser import parse_response
from pylogstream_protocol.response import ReplicaFetchHeaderResponse

logger = logging.getLogger(__name__)


class ReplicaFetcher:
    def __init__(
        self,
        topic: str,
        broker_id: str,
        fetch_size: int,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        log_manager: LogManager,
        pool_wait: float,
    ):
        self.topic = topic
        self.log_manager = log_manager
        self.log_end_offset = log_manager.get_latest_offset(topic)
        self.reader = reader
        self.writer = writer
        self.fetch_size = fetch_size
        self.broker_id = broker_id
        self.pool_wait = pool_wait
        self._stop = asyncio.Event()
        self._task = asyncio.create_task(self.run(), name=f"replica-fetch:{topic}")

    @classmethod
    async def create(
        cls,
        topic: str,
        leader_addr: str,
        leader_port: int,
        broker_id: str,
        fetch_size: int,
        log_manager: LogManager,
        pool_wait: float,
    ):
        reader, writer = await asyncio.open_connection(leader_addr, leader_port)
        try:
            return cls(topic, broker_id, fetch_size, reader, writer, log_manager, pool_wait)
        except Exception:
            writer.close()
            await writer.wait_closed()
            raise

    async def close(self):
        self._stop.set()
        self.writer.close()
        # Wait for any in-flight storage write before a role transition.
        await self._task

    async def wait_stopped(self):
        await asyncio.shield(self._task)

    async def run(self):
        try:
            while not self._stop.is_set():
                data = await self.fetch_data()
                if self._stop.is_set():
                    break
                if not data:
                    try:
                        await asyncio.wait_for(self._stop.wait(), self.pool_wait)
                    except TimeoutError:
                        pass
                    continue

                self.log_end_offset = await asyncio.to_thread(
                    self.log_manager.append_replica_batch, self.topic, self.log_end_offset, data
                )
        except (EOFError, OSError, LogError, ValueError):
            if not self._stop.is_set():
                logger.exception("Replica fetch stopped for topic %s", self.topic)
        finally:
            self.writer.close()
            try:
                await self.writer.wait_closed()
            except ConnectionError:
                pass

    async def fetch_data(self) -> bytes:
        cmd = ReplicaFetchCommand(self.topic, self.log_end_offset, self.fetch_size, self.broker_id)
        self.writer.write(encode_command(cmd).header)
        await self.writer.drain()

        prefix = await self.reader.readexactly(PREFIX_SIZE)
        data = await self.reader.readexactly(decode_length(prefix))
        header = parse_response(data)
        if not isinstance(header, ReplicaFetchHeaderResponse) or header.topic != self.topic:
            raise ValueError(f"Unexpected replica response for topic {self.topic}")
        if not 0 <= header.payload_length <= header.log_end_offset - self.log_end_offset:
            raise ValueError(f"Invalid replica payload length for topic {self.topic}")
        return await self.reader.readexactly(header.payload_length)
