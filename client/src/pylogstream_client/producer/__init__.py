from pylogstream_client.config import Config
from pylogstream_client.connection import BrokerConnection

class Producer:
    def __init__(self, topic: str,config:Config):
        self.config = config
        self.topic = topic
        self._connection: BrokerConnection|None = None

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
    
    async def produce(self, data: bytes):
        if not self._connection:
            raise RuntimeError("Producer is not connected.")
        await self._connection.append(self.topic, data)
