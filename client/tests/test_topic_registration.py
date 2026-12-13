import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from pylogstream_client.config import BrokerAddress
from pylogstream_client.connection import BrokerConnection
from pylogstream_protocol.response import ErrorResponse, TopicMetaDataResponse


BROKERS = [BrokerAddress("first", "localhost", 9001), BrokerAddress("second", "localhost", 9002)]


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [ConnectionRefusedError(), EOFError(), ErrorResponse(503, "Unavailable")])
async def test_registration_tries_next_broker_and_closes_opened_connections(monkeypatch, failure):
    rejected = Mock()
    rejected.wait_closed = AsyncMock()
    accepted = Mock()
    accepted.wait_closed = AsyncMock()
    first_connection = failure if isinstance(failure, ConnectionRefusedError) else (Mock(), rejected)
    connect = AsyncMock(side_effect=[first_connection, (Mock(), accepted)])
    metadata = TopicMetaDataResponse("events", "second", "localhost", 9002, ["second"], 1)
    replies = [metadata] if isinstance(failure, ConnectionRefusedError) else [failure, metadata]
    monkeypatch.setattr(asyncio, "open_connection", connect)
    monkeypatch.setattr(BrokerConnection, "_read_response", AsyncMock(side_effect=replies))
    rejected.drain = AsyncMock()
    accepted.drain = AsyncMock()

    assert await BrokerConnection.register_topic("events", BROKERS, timeout=1)
    assert [call.args[1] for call in connect.await_args_list] == [9001, 9002]
    accepted.close.assert_called_once()
    accepted.wait_closed.assert_awaited_once()
    if first_connection is not failure:
        rejected.close.assert_called_once()
        rejected.wait_closed.assert_awaited_once()


@pytest.mark.asyncio
async def test_registration_times_out_and_closes_unresponsive_broker(monkeypatch):
    writer = Mock()
    writer.drain = AsyncMock()
    writer.wait_closed = AsyncMock()
    waiting = asyncio.Event()
    async def read_response(reader):
        await waiting.wait()

    monkeypatch.setattr(asyncio, "open_connection", AsyncMock(return_value=(Mock(), writer)))
    monkeypatch.setattr(BrokerConnection, "_read_response", read_response)

    assert not await BrokerConnection.register_topic("events", BROKERS[:1], timeout=0.02)
    writer.close.assert_called_once()


@pytest.mark.asyncio
async def test_registration_returns_false_with_no_brokers():
    assert not await BrokerConnection.register_topic("events", [])
