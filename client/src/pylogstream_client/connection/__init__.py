from typing import TYPE_CHECKING
from contextlib import suppress
from pylogstream_client.config import BrokerAddress
from pylogstream_protocol import response, commands as command, parser, encoder, framer
import asyncio
from uuid import uuid4

from pylogstream_protocol.common import PacketHeader

if TYPE_CHECKING:
    from pylogstream_client.config import Config

class BrokerConnection:
    """
    Provides connection to the broker handles retries and leader change.
    """
    def __init__(self, topic:str, config: 'Config', client_id:str|None=None):
        self.topic = topic
        self.client_id = client_id or str(uuid4())
        self.config = config
        self._heartbeat_task:asyncio.Task|None = None
        self._connected = False
        self._reconnecting = False

        self._connection_id = 0  

        self._conn_status_event:asyncio.Event = asyncio.Event()

        self._conn_disconnect_event: asyncio.Event = asyncio.Event()

        self._pending_reads: dict[str, asyncio.Future] = {}

        self._lock = asyncio.Lock()
        self._reconnect_lock = asyncio.Lock()


    @classmethod
    async def connect(cls, topic:str, config, client_id:str|None=None):
        """
        Connects to the broker and returns a BrokerConnection instance.
        """
        instance = cls(topic, config, client_id)
        await instance._start()
        print(f"[BROKER CONNECTION] Connected to broker for topic: {topic}, client_id: {instance.client_id}")
        return instance

    async def append(self, topic:str, data:bytes):
        cmd = command.PublishCommand(
            topic=topic, 
            payload=data, 
            acks=self.config.acks, 
            contains_checksum=self.config.checksum_enable)
        resp = await self._send_command_loop(cmd, await_response=self.config.acks != 0)
        if isinstance(resp, response.ErrorResponse):
            raise RuntimeError(f"Publish failed ({resp.code}): {resp.message}")
        if self.config.acks != 0 and not isinstance(resp, response.PubAckResponse):
            raise RuntimeError(f"Unexpected publish response: {type(resp).__name__}")

    async def read(self, topic:str, offset:int, min_size:int, max_size:int, max_wait_ms:int)->tuple[bytes,int,int,int]:
        cmd = command.PullCommand(
            topic=topic,
            offset=offset,
            min_size=min_size,
            max_size=max_size,
            max_wait=max_wait_ms
        )
        resp = await self._send_command_loop(cmd, await_response=True)
        if isinstance(resp, response.MessageResponse):
            return resp.payload, resp.payload_size, resp.log_start_offset, resp.high_watermark
        else:
            raise RuntimeError(f"Unexpected response type: {type(resp)}")
        
    async def commit_offset(self, topic:str, offset:int):
        cmd = command.CommitOffsetCommand(
            topic=topic,
            offset=offset,
            acks=self.config.acks
        )
        resp = await self._send_command_loop(cmd, await_response=self.config.acks != 0)
        if isinstance(resp, response.ErrorResponse):
            raise RuntimeError(f"Offset commit failed ({resp.code}): {resp.message}")

    async def fetch_offset(self, topic:str):
        cmd = command.FetchOffsetCommand(topic=topic)
        resp = await self._send_command_loop(cmd, await_response=True)
        if isinstance(resp, response.FetchOffsetResponse):
            return resp.offset
        else:
            raise RuntimeError(f"Unexpected response type: {type(resp)}")
        
    @staticmethod
    async def register_topic(topic: str, broker_list: list[BrokerAddress], timeout: float = 5) -> bool:
        """Register a topic through any available broker within the timeout in seconds."""
        if not broker_list:
            return False

        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        frame = encoder.encode_command(command.RegisterTopicCommand(topic=topic))
        while loop.time() < deadline:
            for index, broker in enumerate(broker_list):
                remaining = deadline - loop.time()
                if remaining <= 0:
                    return False

                # Leave time to try the other addresses if this broker stalls.
                attempt_timeout = remaining / (len(broker_list) - index)
                writer = None
                try:
                    async with asyncio.timeout(attempt_timeout):
                        reader, writer = await asyncio.open_connection(broker.host, broker.port)
                        writer.write(frame.header)
                        await writer.drain()
                        result = await BrokerConnection._read_response(reader)
                        if isinstance(result, response.TopicMetaDataResponse) and result.topic == topic:
                            return True
                except (TimeoutError, EOFError, OSError):
                    continue
                finally:
                    if writer is not None:
                        writer.close()
                        with suppress(TimeoutError, OSError):
                            async with asyncio.timeout_at(deadline):
                                await writer.wait_closed()

            await asyncio.sleep(min(0.1, max(0, deadline - loop.time())))
        return False

    async def request_metadata(self, topic: str):
        cmd = command.MetadataRequestCommand(topic=topic)
        resp = await self._send_command_loop(cmd, await_response=True)
        return resp

    async def _start(self):
        if self._connected:
            return  
        reader, writer  = await self._connect_loop()
        self._reader = reader
        self._writer = writer


        self._connected = True
        self._conn_status_event.set()  # Signal that the connection is established
        self._conn_disconnect_event.clear()  # Clear the disconnect event since we are now connected

        self._connection_retry_task = asyncio.create_task(self._connection_retry_loop())
        self._heartbeat_loop_task = asyncio.create_task(self._heartbeat_loop())
        self._reader_loop_task = asyncio.create_task(self._reader_loop())
    
    async def __aenter__(self):
        await self._start()
        return self
    
    async def __aexit__(self, exc_type, exc_value, traceback):
        await self.close()

    async def close(self):
        if not self._connected:
            return  
        self._connected = False
        if self._reader_loop_task:
            self._reader_loop_task.cancel()
            try:
                await self._reader_loop_task
            except asyncio.CancelledError:
                pass  # Ignore cancellation errors
        if self._connection_retry_task:
            self._connection_retry_task.cancel()
        if self._heartbeat_loop_task:
            self._heartbeat_loop_task.cancel()
        
        if self._writer:
            self._writer.close()
            await self._writer.wait_closed()

        for fut in self._pending_reads.values():
            if not fut.done():
                fut.cancel()
        self._pending_reads.clear()

        self._conn_status_event.set()
        self._conn_disconnect_event.set()  

    @property
    def connected(self) -> bool:
        return self._connected
    
    @property
    def connection_id(self) -> int:
        return self._connection_id

    @property
    def reconnecting(self) -> bool:
        return self._reconnecting
    
    
    async def _handle_disconnect(self):
        """
        Handle the disconnection await till the connection is re-established.
        """
        if not self._connected:
            return  # Already disconnected, no need to handle again
        curr_id = self._connection_id
        self._conn_status_event.clear()
        self._conn_disconnect_event.set()  # Signal that the connection is lost
        await self._wait_for_connection(stale_id=curr_id)
    
    async def _connection_retry_loop(self):
        """
        Acts as a service continuously trying to maintain a connection to the controller.
        """
        while self.connected:
            await self._conn_disconnect_event.wait()  # Wait until the connection is lost before retrying
            if not self.connected:
                break
            try:
                async with self._reconnect_lock:
                    self._conn_disconnect_event.clear()
                    self._conn_status_event.clear()  # Clear the connection status event before attempting to connect
                    self._reconnecting = True

                    for fut in self._pending_reads.values():
                        if not fut.done():
                            fut.set_exception(ConnectionError("Connection lost during pending read"))
                    self._pending_reads.clear()

                    reader, writer = await self._connect_loop()
                    self._reader = reader
                    self._writer = writer
                    self._connected = True
                    self._reconnecting = False
                    self._conn_status_event.set()  # Signal that the connection is established
                    self._connection_id += 1
            except Exception as e:
                print(f"Failed to connect to Broker: {e}")
                await asyncio.sleep(1)  # Wait before retrying

    
    async def _connect_loop(self) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        broker_list = self.config.broker_list

        leader_hint = None
        while True:
            # Try the first hint
            if leader_hint:
                result = await self._try_broker(leader_hint)
                if isinstance(result, response.NotTopicLeaderResponse):
                    if result.leader_id and result.leader_host!='0.0.0.0' and result.leader_port!=0:
                        # Update the hint to the new leader
                        leader_hint = BrokerAddress(
                            broker_id=result.leader_id,
                            host=result.leader_host,
                            port=result.leader_port
                        )
                        continue
                if result is not None and not isinstance(result, response.NotTopicLeaderResponse):
                    # Successfully connected to the leader broker
                    return result
                
                # Hint didn't work fallback to full recovery
                leader_hint = None
            for broker in broker_list:
                result = await self._try_broker(broker)
                if isinstance(result, response.NotTopicLeaderResponse):
                    if result.leader_id and result.leader_host!='0.0.0.0' and result.leader_port!=0:
                        # Update the hint to the new leader
                        leader_hint = BrokerAddress(
                            broker_id=result.leader_id,
                            host=result.leader_host,
                            port=result.leader_port
                        )
                        break  # Break to try the new leader hint
                if result is not None and not isinstance(result, response.NotTopicLeaderResponse):
                    # Successfully connected to the leader broker
                    return result
            await asyncio.sleep(1)  # Wait before retrying
        
    async def _try_broker(
            self, 
            broker:BrokerAddress, 
            timeout=2
            ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]|response.NotTopicLeaderResponse|None:
        try:
            reader, writer = await asyncio.wait_for(self._connect(broker), timeout=timeout)
            resp  = await asyncio.wait_for(self._read_response(reader), timeout=timeout)
            if isinstance(resp, response.TopicMetaDataResponse):
                if resp.leader_id == broker.broker_id:
                    return reader, writer
                else:
                    writer.close()
                    await writer.wait_closed()
                    return response.NotTopicLeaderResponse(
                        leader_id=resp.leader_id,
                        leader_host=resp.leader_addr, # TODO: Change to leader_host
                        leader_port=resp.leader_port
                    )
            return reader, writer
        except (asyncio.TimeoutError, ConnectionError, OSError):
            return None
    
    async def _wait_for_connection(self, stale_id: int = -1):
        """
        Wait for connection to be established. If a stale_id is provided, it will only return if the connection_id is greater than stale_id.
        
        :param self: Description
        :param stale_id: Optional stale connection ID, only return if the connection_id is greater than stale_id
        :type stale_id: int
        """
        while self._connected:
            await self._conn_status_event.wait()
            if (
                self._connected
                and not self._reconnecting
                and self._connection_id > stale_id
            ):
                return

        raise ConnectionError("Broker connection closed")

    @staticmethod
    async def _read_response(reader: asyncio.StreamReader) -> response.Response|None:
        len_data = await reader.readexactly(framer.PREFIX_SIZE)
        if not len_data:
            return None
        length = framer.decode_length(len_data)
        data = await reader.readexactly(length)
        if not data:
            return None
        try:
            resp = parser.parse_response(data)

            # TODO: This is a temporary solution, implement a more robust way to handle responses that require additional payload reading.
            if isinstance(resp, response.MessageResponseHeader):
                # If the response is a header, we need to read the payload
                payload_length = resp.payload_size
                payload_data = b""
                if payload_length > 0:
                    payload_data = await reader.readexactly(payload_length)
                    if not payload_data:
                        return None
                    # Attach the payload to the response object
                    # records = []
                    # for record in parser.parse_records(payload_data):
                    #     checksum, message = parser.decode_record(record)
                    #     records.append((checksum, message))
                new_resp = response.MessageResponse(
                    topic=resp.topic,
                    payload_size=resp.payload_size,
                    high_watermark=resp.high_watermark,
                    log_start_offset=resp.log_start_offset,
                    payload=payload_data
                )
                # Attach the header to the new response
                new_resp.header = resp.header
                resp = new_resp
        except ValueError as e:
            print(f"Failed to parse response: {e}")
            # Restart the connection if parsing fails, as it may indicate a protocol mismatch or corruption
            return None
        return resp
    
    async def _send_command_loop(self, cmd: command.Command, await_response: bool = True) -> response.Response|None:
        """
        Send the command and wait for the response. If the connection is lost, it will attempt to reconnect and resend the command.
        """
        # It will indefinitely and if instance is not running it will raise RuntimeError
        while True:
            try:
                fut = await self._send_command(cmd, await_response)
                if fut is None:
                    return None

                return await fut

            except (ConnectionError, BrokenPipeError, ConnectionResetError, OSError):
                await self._handle_disconnect()
    
    async def _send_command(self, cmd: command.Command, await_response: bool = True) -> asyncio.Future|None:

        if cmd.header is None and await_response:
            # Generate a unique correlation ID for this command
            correlation_id = str(uuid4())  
            # Insert the correlation ID into the command's header
            cmd.header = PacketHeader(correlation_id=correlation_id)

        await self._wait_for_connection()  
        fut = None
        if await_response and cmd.header is not None:
            fut = asyncio.get_event_loop().create_future()
            self._pending_reads[cmd.header.correlation_id] = fut
        async with self._lock:
            # TODO: Make utility for encoding and sending which can handles file and memoryview payloads
            frame = encoder.encode_command(cmd, checksum_enable=self.config.checksum_enable)
            self._writer.write(frame.header)
            if frame.payload:
                self._writer.write(frame.payload)
            await self._writer.drain()
        if not fut:
            return None
        return fut
    
    async def _connect(self, controller) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        reader, writer = await asyncio.open_connection(controller.host, controller.port)
        meta_cmd = command.MetadataRequestCommand(
            topic=self.topic
        )
        frame = encoder.encode_command(meta_cmd)
        writer.write(frame.header)
        if frame.payload:
            writer.write(frame.payload)
        await writer.drain()

        reg_cmd = command.ClientIdCommand(
            client_id=self.client_id
        )
        frame = encoder.encode_command(reg_cmd)
        writer.write(frame.header)
        if frame.payload:
            writer.write(frame.payload)
        await writer.drain()

        return reader, writer

    async def _heartbeat_loop(self):
        while self._connected:
            try:
                ping_cmd = command.PingCommand()
                await self._send_command_loop(ping_cmd, await_response=False)
                await asyncio.sleep(5)  # Heartbeat interval
            except asyncio.CancelledError:
                break  # Exit the loop if the task is cancelled
            except Exception as e:
                print(f"Unexpected error in heartbeat loop: {e}")
                await asyncio.sleep(1)  # Prevent tight loop on unexpected errors
    
    async def _reader_loop(self):
        while self._connected:
            try:
                resp = await self._read_response(self._reader)
                if resp is None:
                    raise ConnectionError("Disconnected from controller")

                if (correlation_id := resp.header.correlation_id if resp.header else None) and correlation_id in self._pending_reads:
                    future = self._pending_reads.pop(correlation_id)
                    if not future.done():
                        future.set_result(resp)
                else:
                    await self._handle_unsolicited_response(resp)
            except (
                asyncio.IncompleteReadError,
                ConnectionError,
                BrokenPipeError,
                ConnectionResetError,
                OSError
            ) as e:
                # Log the error and continue
                print("Connection to controller is lost or not usable. Attempting to reconnect...", e)
                await self._handle_disconnect()
            except asyncio.CancelledError:
                break  # Exit the loop if the task is cancelled
            except Exception as e:
                # Log unexpected exceptions and continue
                print(f"Unexpected error in reader loop: {e}")
                await asyncio.sleep(1)  # Prevent tight loop on unexpected errors
    
    async def _handle_unsolicited_response(self, resp: response.Response):
        match resp:
            case response.NotTopicLeaderResponse():
                print(f"Received NotLeaderBrokerResponse: {resp}")
                await self._handle_disconnect()
            case response.PingResponse():
                print("Received PingResponse")
            case response.ErrorResponse():
                print(f"Received ErrorResponse: {resp.code} - {resp.message}")
                # TODO: Implement error handling logic based on the error code and message
                # Means the broker is not leader or the topic is not registered, we should disconnect and try to reconnect
                await self._handle_disconnect()
        