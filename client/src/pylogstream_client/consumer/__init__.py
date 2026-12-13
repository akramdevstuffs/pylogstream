from pylogstream_client.connection import BrokerConnection
from pylogstream_client.config import Config
from pylogstream_protocol.parser import parse_records, decode_record

class Consumer:
    def __init__(self, topic: str,config:Config):
        self.config = config
        self.topic = topic
        self._connection: BrokerConnection|None = None
        self._offset = 0

    @classmethod
    async def connect(cls, topic: str, config: Config):
        instance = cls(topic, config)
        await instance._connect()
        return instance
    
    async def close(self):
        if self._connection:
            await self._connection.close()
            self._connection = None
    
    async def _connect(self):
        self._connection = await BrokerConnection.connect(self.topic, self.config, client_id=self.config.client_id)
    
    async def __aenter__(self):
        await self._connect()
        return self
    
    async def __aexit__(self, exc_type, exc_value, traceback):
        await self.close()
    
    async def consume(self):
        if not self._connection:
            raise RuntimeError("Consumer is not connected.")
        while True:
            resp = await self._connection.read(self.topic, self._offset, self.config.min_size, self.config.max_size, self.config.max_wait)
            if isinstance(resp, Exception):
                raise resp
            [payload, payload_size, log_start_offset, high_watermark] = resp
            # Check for out of range reads
            if self._offset < log_start_offset:
                self._offset = log_start_offset
                print(f"Offset {self._offset} is less than log start offset {log_start_offset}. Adjusting to log start offset.")
            elif self._offset > high_watermark:
                print(f"Offset {self._offset} is greater than high watermark {high_watermark}. Waiting for new messages.")
            if payload_size == 0:
                continue
            initial_offset = self._offset
            for message, record_offset in parse_records(payload):

                decoded = decode_record(message)[1] if self.config.checksum_enable else message.decode()
                self._offset = initial_offset + record_offset
                yield decoded