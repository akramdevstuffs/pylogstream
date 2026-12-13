from dataclasses import dataclass

@dataclass
class BrokerAddress:
    broker_id: str
    host: str
    port: int

@dataclass
class Config:
    client_id: str
    broker_list: list[BrokerAddress]
    acks: int = 1  # Default to 1, can be -1, 0, or 1
    checksum_enable: bool = True  
    min_size: int = 1  # Minimum size for read operations
    max_size: int = 1024 * 1024  # Maximum size for read
    max_wait: int = 5000  # Maximum wait time in milliseconds for read operations