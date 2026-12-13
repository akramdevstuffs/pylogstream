"""Locust workload for the PyLogStream TCP protocol."""

import os
import socket
from time import perf_counter
from urllib.parse import urlsplit

from locust import User, constant, events, task
from locust.exception import StopUser
from pylogstream_protocol.commands import PublishCommand, RegisterCommand, RegisterTopicCommand
from pylogstream_protocol.encoder import encode_command
from pylogstream_protocol.framer import PREFIX_SIZE, decode_length
from pylogstream_protocol.parser import parse_response
from pylogstream_protocol.response import ClientIDResponse, PubAckResponse, TopicMetaDataResponse


def connect(host):
    address = urlsplit(host)
    return socket.create_connection((address.hostname, address.port), timeout=5)


def read_exact(sock, length):
    data = bytearray()
    while len(data) < length:
        chunk = sock.recv(length - len(data))
        if not chunk:
            raise EOFError("Broker closed the socket")
        data.extend(chunk)
    return bytes(data)


def exchange(sock, command, expected_type):
    frame = encode_command(command)
    sock.sendall(frame.header)
    prefix = read_exact(sock, PREFIX_SIZE)
    result = parse_response(read_exact(sock, decode_length(prefix)))
    if not isinstance(result, expected_type):
        raise RuntimeError(f"Expected {expected_type.__name__}, got {result}")
    return result


@events.test_start.add_listener
def register_topic(environment, **kwargs):
    with connect(environment.host) as sock:
        exchange(sock, RegisterTopicCommand(os.environ["PYLOG_BENCH_TOPIC"]), TopicMetaDataResponse)


class ProducerUser(User):
    wait_time = constant(0)

    def on_start(self):
        self.sock = connect(self.host)
        exchange(self.sock, RegisterCommand(), ClientIDResponse)
        size = int(os.environ.get("PYLOG_BENCH_PAYLOAD_BYTES", "1024"))
        self.publish = PublishCommand(
            os.environ["PYLOG_BENCH_TOPIC"], b"x" * size,
            int(os.environ.get("PYLOG_BENCH_ACKS", "1")), True,
        )

    def on_stop(self):
        self.sock.close()

    @task
    def publish_record(self):
        start = perf_counter()
        error = None
        try:
            exchange(self.sock, self.publish, PubAckResponse)
        except Exception as exc:
            error = exc
        self.environment.events.request.fire(
            request_type="TCP", name="publish", response_time=(perf_counter() - start) * 1000,
            response_length=0, exception=error, context={},
        )
        if error is not None:
            raise StopUser()
