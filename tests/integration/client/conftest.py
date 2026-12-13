import pytest
import pytest_asyncio
from pylogstream_client.config import Config, BrokerAddress
from uuid import uuid4

@pytest.fixture
def make_config():
    def _make_config(
        *,
        broker_list: list[tuple[str,str,int]] = [],
        min_size: int = 1,
        max_size: int = 1024,
        max_wait: int = 1000
    ):
        addres_list = [BrokerAddress(broker_id=id,host=host, port=port) for id, host, port in broker_list]
        client_id = str(uuid4())
        return Config(
            client_id=client_id,
            broker_list=addres_list,
            acks=1,
            checksum_enable=True,
            min_size=min_size,
            max_size=max_size,
            max_wait=max_wait
        )
    return _make_config