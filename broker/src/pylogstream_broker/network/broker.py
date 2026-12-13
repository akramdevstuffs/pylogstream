from pylogstream_protocol.parser import parse_response
from pylogstream_broker.config import load_config, Config, BrokerConfig
from pylogstream_broker.network.writer import Writer, WriteRequest
from pylogstream_protocol.error import (
    ChecksumFailed as ChecksumFailedError, 
    UnknownCommand as UnknownCommandError
)  
from pylogstream_protocol.framer import PREFIX_SIZE, decode_length
from pylogstream_protocol.commands import (
    Command,
    RegisterCommand,
    ClientIdCommand,
    SubscribeCommand,
    PullCommand,
    FetchOffsetCommand,
    CommitOffsetCommand,
    PublishCommand,
    PingCommand,
    ReplicaCommand,
)
from pylogstream_protocol.response import (
    Response,
    ClientIDResponse,
    FetchOffsetResponse,
    OffsetAckResponse,
    PubAckResponse,
    PingResponse,
    MessageResponseHeader,
    MessageResponse,
    FileResponse,
    ErrorResponse,
)
from pylogstream_protocol.encoder import encode_response, encode_command, EncodedFrame
from pylogstream_protocol.parser import parse_command, parse_metadata_list_payload 
from pylogstream_broker.log.error import LogError
from pylogstream_broker.log.log_manager import LogManager
from pylogstream_broker.replication.manager import ReplicaManager
from pylogstream_broker.network.controller import ControllerConnection
from pylogstream_protocol.commands import RegisterTopicCommand, MetadataRequestCommand
from typing import Dict
from collections import defaultdict
import asyncio
import socket
import uuid
import time
import contextlib

from pylogstream_broker.replication.error import ReplicaError

class Broker:

    def __init__(self, config: Config, log_manager: LogManager|None = None, writer: Writer|None = None, replica_manager: ReplicaManager|None = None):
        self.config: Config = config

        self.log_manager = log_manager if log_manager is not None else LogManager(config.log)

        self.writer = writer if writer is not None else Writer(self.log_manager, self.config.broker.writer_config)

        self.__client_heartbeats: Dict[str, float] = defaultdict(float)

        self._replica_manager = replica_manager if replica_manager is not None else ReplicaManager(
            log_manager=self.log_manager,
            config=self.config.replica
        )
        self.__replica_manager = self._replica_manager

        self.controller: ControllerConnection|None = None

        self._client_tasks = set()

        self.running = False
        self._ready: asyncio.Event = asyncio.Event()
    
    @property
    def ready(self) -> bool:
        return self._ready.is_set()
    
    async def wait_ready(self):
        await self._ready.wait()

    @property
    def controller_connected(self) -> bool:
        return self.controller is not None and self.controller.connected


    async def handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):

        self._client_tasks.add((asyncio.current_task(), writer))

        client_id = None
        sock = writer.get_extra_info("socket")
        if sock:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        while self.running:
            try:
                prefix = await asyncio.wait_for(reader.readexactly(PREFIX_SIZE), timeout=30)
                data = await asyncio.wait_for(reader.readexactly(decode_length(prefix)), timeout=5.0)
            except asyncio.exceptions.IncompleteReadError:
                # TODO: Add proper cleanup here for client disconnection
                # check if connection is alive
                if not reader.at_eof():
                    resp = ErrorResponse(code=408, message="Request timeout")
                    await self._send_response(resp, writer)
                break
            except asyncio.exceptions.TimeoutError:
                resp = ErrorResponse(code=408, message="Request timeout")
                await self._send_response(resp, writer)
                break
            except ConnectionResetError:
                break
            except Exception as e:
                print(f"Unexpected error: {e}")
                break
            try:
                command = parse_command(data, self.config.broker.checksum_enable)
            except ChecksumFailedError:
                await self._send_response(ErrorResponse(400, "Checksum failed"), writer)
                break
            except UnknownCommandError:
                await self._send_response(ErrorResponse(400, "Unknown command"), writer)
                break
            except (ValueError, IndexError):
                await self._send_response(ErrorResponse(400, "Invalid command"), writer)
                break

            if isinstance(command, ReplicaCommand):
                try:
                    resp = self.__replica_manager.handle(command)
                except (ReplicaError, LogError, ValueError) as exc:
                    await self._send_response(ErrorResponse(409, str(exc)), writer, command)
                    break
                if resp is not None:
                    await self._send_response(resp, writer, command)
            elif isinstance(command, RegisterTopicCommand):
                if self.controller:
                    resp = await self.controller.register_topic(command.topic)
                    if resp is None:
                        resp = ErrorResponse(code=500, message="Failed to register topic")
                    await self._send_response(resp, writer, command)
                else:
                    resp = ErrorResponse(code=500, message="Controller not connected")
                    await self._send_response(resp, writer, command)
            elif isinstance(command, MetadataRequestCommand):
                if self.controller:
                    resp = await self.controller.request_metadata(command.topic)
                    if resp is None:
                        resp = ErrorResponse(code=500, message="Failed to get metadata")
                    await self._send_response(resp, writer, command)
                else:
                    resp = ErrorResponse(code=500, message="Controller not connected")
                    await self._send_response(resp, writer, command)
            elif isinstance(command, RegisterCommand):
                client_id = str(uuid.uuid4())
                self.__client_heartbeats[client_id] = time.time()
                resp = ClientIDResponse(client_id=client_id)
                await self._send_response(resp,writer,command)
            elif isinstance(command, ClientIdCommand):
                # TODO: Add the cleanup here if user reconnects here
                client_id = command.client_id
                self.__client_heartbeats[client_id] = time.time()
            elif client_id is None:
                # Client must register first
                break
            elif isinstance(command, SubscribeCommand):
                pass
            elif isinstance(command, PullCommand):

                await self._push_message(command,writer)
            elif isinstance(command, FetchOffsetCommand):
                # TODO: Add fetch offset logic
                offset = 0
                resp = FetchOffsetResponse(command.topic, offset)
                await self._send_response(resp,writer,command)
            # For setting offsets from clients side
            elif isinstance(command, CommitOffsetCommand):
                payload = f"{time.time()} {client_id} {command.topic} {command.offset}".encode()
                try:
                    await self._handle_write(client_id, command.topic, payload, command.acks)
                except (ReplicaError, LogError, ValueError) as exc:
                    await self._send_response(ErrorResponse(503, str(exc)), writer, command)
                    continue

                if command.acks == 0:
                    continue
                resp = OffsetAckResponse(topic=command.topic, acks=command.acks, offset=command.offset)
                await self._send_response(resp,writer, command)
            elif isinstance(command, PublishCommand):
                try:
                    offset = await self._handle_write(
                        client_id=client_id,
                        topic=command.topic,
                        payload=command.payload,
                        acks=command.acks
                    )
                except (ReplicaError, LogError) as exc:
                    await self._send_response(ErrorResponse(503, str(exc)), writer, command)
                    continue
                except ValueError:
                    err = ErrorResponse(code=400, message="Topic not found or not leader")
                    await self._send_response(err, writer, command)
                    continue
                if command.acks == 0 or offset is None:
                    continue
                resp = PubAckResponse(topic=command.topic, offset=offset,acks=command.acks)
                await self._send_response(resp,writer, command)
            # Heart beat from client
            elif isinstance(command, PingCommand):
                # TODO: Add heartbeats save logic
                #client_heartbeats[client_id] = time.time()
                self.__client_heartbeats[client_id] = time.time()
                resp = PingResponse()
                await self._send_response(resp,writer, command)
            
            else:
                # TODO: Handle unimplemented command
                err = ErrorResponse(code=403, message="Unimplemented command")
                await self._send_response(err, writer, command)

        self._client_tasks.discard((asyncio.current_task(), writer))
        writer.close()
        await writer.wait_closed()
    
    async def _handle_write(self, 
                            client_id: str,
                            topic:str,
                            payload: bytes,
                            acks: int
                            ):

        try:
            leader = self.__replica_manager.get_leader(topic)
        except Exception as e:
            # TODO: modify the get_leader method to raise specific exception
            raise ValueError(f"Topic doesn't found")

        if acks == -1 and not leader.can_acknowledge():
            raise ReplicaError("Insufficient in-sync replicas")

        fut = None

        # Create future only if we need it
        if acks != 0:
            fut = asyncio.get_running_loop().create_future()
        req = WriteRequest(
            client_id,
            topic,
            payload,
            time.time(),
            fut
        )
        self.writer.submit(req)
        if acks == 0 or fut is None:
            return
        await fut
        offset = fut.result()
        if acks == -1:
            end_offset = offset + 4 + len(payload)
            committed = await leader.wait_for_hw(
                end_offset, timeout=self.config.replica.replication_ack_timeout
            )
            if not committed or not leader.can_acknowledge(end_offset):
                raise ReplicaError("Replication acknowledgement unavailable")
        return offset
        
    async def _push_message(self, cmd: PullCommand, writer: asyncio.StreamWriter):
        # Check if offset is below high watermark
        # TODO: Add proper error handling here
        try:
            leader = self.__replica_manager.get_leader(cmd.topic)
        except Exception:
            # TODO: modify the get_leader method to raise specific exception
            err = ErrorResponse(code=400, message="Topic not found or not leader")
            await self._send_response(err, writer, cmd)
            return
        log_start_offset = self.log_manager.get_start_offset(cmd.topic)
        min_target_offset = cmd.offset + cmd.min_size
        max_target_offset = cmd.offset + cmd.max_size

        if cmd.offset < log_start_offset:
            resp = MessageResponse(cmd.topic, 0, leader.get_high_watermark(), log_start_offset, b'')
            await self._send_response(resp, writer, cmd)
            return

        await leader.wait_for_hw(min_target_offset, timeout=cmd.max_wait/1000)
        high_watermark = leader.get_high_watermark()

        if high_watermark <= cmd.offset:
            resp = MessageResponse(cmd.topic, 0, high_watermark, log_start_offset, b'')
            await self._send_response(resp, writer, cmd)
            return
            
        available_size = min(high_watermark, max_target_offset) - cmd.offset

        # If message size is less than 1KB directly copy bytes to send
        if(available_size <= 1024):
            res = self.log_manager.read_bytes(cmd.topic,cmd.offset,available_size)
            collected_size = len(res.data)

            resp = MessageResponse(
                topic=cmd.topic,
                log_start_offset=log_start_offset,
                high_watermark=high_watermark, 
                payload=res.data, 
                payload_size=collected_size
            )
            await self._send_response(resp,writer, cmd)
        else:
            with self.log_manager.read(cmd.topic, cmd.offset, available_size) as res:
                # Prioritise sendfile method
                resp = FileResponse(
                    topic=cmd.topic,
                    log_start_offset=log_start_offset,
                    high_watermark=high_watermark,
                    offset=res.file_slice.offset,
                    file_path=res.file_slice.filepath, 
                    payload_size=res.file_slice.batch_size
                )
                await self._send_response(resp,writer, cmd)

        
    async def _send_response(self, resp: Response, writer: asyncio.StreamWriter, cmd: Command|None=None):

        if cmd:
            resp.header = cmd.header

        frame = encode_response(resp)

        writer.write(frame.header)

        if(frame.payload is not None):
            writer.write(frame.payload)

        # File send
        if frame.file_path:
            assert frame.offset is not None
            assert frame.length is not None

            with open(frame.file_path, "rb") as f:
                await asyncio.get_running_loop().sendfile(writer.transport, f, frame.offset, frame.length)

        await writer.drain()

    async def _create_controller_connection(self) -> ControllerConnection:
        if not self.config.broker.controller_list:
            raise ValueError("Controller list is empty")
        return await ControllerConnection.connect(self.config.broker, self.__replica_manager)

    async def start_server(self):


        self.running = True
        if self.config.broker.controller_list:
            self.controller = await self._create_controller_connection()
        else:
            print("No controller configured, running in standalone mode")

        self.server = await asyncio.start_server(
            self.handle_client,
            self.config.broker.host,
            self.config.broker.port
        )
        for sock in self.server.sockets:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        addrs = ', '.join(str(sock.getsockname()) for sock in self.server.sockets)
        print(f'Serving on {addrs}')

        self._ready.set()

        try:
            await self.server.serve_forever()
        except asyncio.CancelledError:
            # Excpected during shutdown
            pass
    
    async def close(self) -> None:
        if not self.running:
            return
        self.running = False
        if self.controller:
            await self.controller.close()
            print('Controller connection closed')

        self.server.close()

        clients = list(self._client_tasks)
        for task, writer in clients:
            writer.close()
            task.cancel()
        
        for task, _ in clients:
            with contextlib.suppress(asyncio.CancelledError):
                await task

        await self.server.wait_closed()
        await self.writer.close()
        await self.__replica_manager.close_all()


def main() -> None:
    config = load_config("config.yaml")
    broker = Broker(config=config)
    asyncio.run(broker.start_server())