import asyncio
import sys
from contextlib import asynccontextmanager

import pytest

from pylogstream_protocol.commands import PublishCommand, PullCommand, RegisterCommand
from pylogstream_protocol.encoder import encode_command
from pylogstream_protocol.framer import PREFIX_SIZE, decode_length
from pylogstream_protocol.parser import decode_record, parse_records, parse_response
from pylogstream_protocol.response import ClientIDResponse, MessageResponseHeader, PubAckResponse


BROKER_PROCESS = """
import asyncio
import sys
from pylogstream_broker.config import BrokerConfig, Config, LogConfig, ReplicaConfig, WriterConfig
from pylogstream_broker.network.broker import Broker
from pylogstream_protocol.response import TopicMetaDataResponse

async def main():
    broker = Broker(Config(
        BrokerConfig("127.0.0.1", 0, [], True, WriterConfig()),
        LogConfig(sys.argv[1], 60000, 60000, 42, 64, 64, sync_on_append=True),
        ReplicaConfig("leader", min_isr_count=1),
    ))
    server = asyncio.create_task(broker.start_server())
    await broker.wait_ready()
    port = broker.server.sockets[0].getsockname()[1]
    await broker._replica_manager.apply_metadata(
        TopicMetaDataResponse("events", "leader", "127.0.0.1", port, ["leader"], 1)
    )
    print(f"ready {port}", flush=True)
    await server

asyncio.run(main())
"""


async def exchange(reader, writer, command):
    frame = encode_command(command)
    writer.write(frame.header)
    await writer.drain()
    prefix = await reader.readexactly(PREFIX_SIZE)
    return parse_response(await reader.readexactly(decode_length(prefix)))


@asynccontextmanager
async def broker_connection(log_dir):
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-c", BROKER_PROCESS, str(log_dir), stdout=asyncio.subprocess.PIPE
    )
    try:
        while line := await process.stdout.readline():
            if line.startswith(b"ready "):
                port = int(line.split()[1])
                break
        else:
            pytest.fail("Broker exited before becoming ready")
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        try:
            assert isinstance(await exchange(reader, writer, RegisterCommand()), ClientIDResponse)
            yield reader, writer
        finally:
            writer.close()
            await writer.wait_closed()
    finally:
        if process.returncode is None:
            process.kill()
        await process.wait()


@pytest.mark.asyncio
async def test_broker_recovers_acknowledged_records_after_process_kill(tmp_path):
    records = [b"first", b"second", b"third", b"fourth"]
    async with asyncio.timeout(15):
        async with broker_connection(tmp_path) as (reader, writer):
            offsets = []
            for record in records:
                ack = await exchange(reader, writer, PublishCommand("events", record, -1, True))
                assert isinstance(ack, PubAckResponse)
                offsets.append(ack.offset)
        assert len(list((tmp_path / "events").glob("*.log"))) > 1

        async with broker_connection(tmp_path) as (reader, writer):
            ack = await exchange(reader, writer, PublishCommand("events", b"after restart", -1, True))
            assert isinstance(ack, PubAckResponse)
            offsets.append(ack.offset)
            records.append(b"after restart")

            actual = []
            offset = 0
            while len(actual) < len(records):
                header = await exchange(reader, writer, PullCommand("events", offset, 1, 4096, 1000))
                assert isinstance(header, MessageResponseHeader)
                payload = await reader.readexactly(header.payload_size)
                assert payload, f"Recovered stream ended early at offset {offset}"
                start = offset
                for stored_record, end in parse_records(payload):
                    actual.append((start, decode_record(stored_record)[1]))
                    start = offset + end
                offset += len(payload)
            assert actual == list(zip(offsets, (record.decode() for record in records), strict=True))
