import pytest

from pylogstream_protocol.parser import parse_command, parse_response, parse_packet_header
from pylogstream_protocol.encoder import encode_command, encode_response, encode_packet_header
from pylogstream_protocol import commands, response


def round_trip_command(cmd, checksum_enable=True):
    frame = encode_command(cmd, checksum_enable=checksum_enable)
    # Extract the framed payload produced by encode_frame
    from pylogstream_protocol.framer import PREFIX_SIZE, decode_length
    data = frame.header[PREFIX_SIZE:PREFIX_SIZE+decode_length(frame.header[:PREFIX_SIZE])]
    return parse_command(data, checksum_enable=checksum_enable)


def round_trip_response(resp) -> tuple[response.Response, bytes|None]:
    frame = encode_response(resp)
    from pylogstream_protocol.framer import PREFIX_SIZE, decode_length
    data = frame.header[PREFIX_SIZE:PREFIX_SIZE+decode_length(frame.header[:PREFIX_SIZE])]
    return parse_response(data), frame.payload

from pylogstream_protocol.common import Packet, PacketHeader

def test_packet_header_roundtrip():
    header = PacketHeader(correlation_id="12345")
    msg = Packet()
    msg.header = header
    encoded_header = encode_packet_header(msg)
    # Now parse the header back
    parsed_header, rem = parse_packet_header(encoded_header + b'extra data')
    assert isinstance(parsed_header, PacketHeader), "Parsed header is not of type PacketHeader"
    assert parsed_header.correlation_id == "12345"
    assert rem == b'extra data', "Remaining data after header parsing is incorrect"

def test_optional_packet_header_roundtrip():
    # Test with no header
    packet = Packet()
    encoded_header = encode_packet_header(packet)
    # Now parse the header back
    parsed_header, rem = parse_packet_header(encoded_header + b'extra data')
    assert parsed_header is None, "Parsed header should be None when no header is present"
    assert rem == b'extra data', "Remaining data after header parsing is incorrect"

def test_positional_arguments_publish_command():
    # Create a PublishCommand with positional arguments
    cmd = commands.PublishCommand('my_topic', b'my_payload', 1, False)
    parsed = round_trip_command(cmd, checksum_enable=False)
    assert isinstance(parsed, commands.PublishCommand)
    assert parsed.topic == 'my_topic'
    assert parsed.payload == b'my_payload'
    assert parsed.acks == 1
    assert parsed.contains_checksum is False

def test_publish_parse_valid_acks():
    # test acks 1
    cmd = commands.PublishCommand(topic='t', payload=b'hello', acks=1, contains_checksum=False)
    parsed = round_trip_command(cmd, checksum_enable=False)
    assert isinstance(parsed, commands.PublishCommand)
    assert parsed.topic == 't'
    assert parsed.acks == 1

    # test acks -1
    cmd = commands.PublishCommand(topic='t', payload=b'hello', acks=-1, contains_checksum=False)
    parsed = round_trip_command(cmd, checksum_enable=False)
    assert isinstance(parsed, commands.PublishCommand)
    assert parsed.acks == -1

    # test acks 0
    cmd = commands.PublishCommand(topic='t', payload=b'hello', acks=0, contains_checksum=False)
    parsed = round_trip_command(cmd, checksum_enable=False)
    assert isinstance(parsed, commands.PublishCommand)
    assert parsed.acks == 0

def test_pull_command_parse_and_response_roundtrip():
    cmd = commands.PullCommand(topic='topic1', offset=10, max_size=1024, min_size=512, max_wait=1000)
    parsed = round_trip_command(cmd, checksum_enable=False)
    assert isinstance(parsed, commands.PullCommand)
    assert parsed.topic == 'topic1'
    assert parsed.offset == 10
    assert parsed.max_size == 1024
    assert parsed.min_size == 512
    assert parsed.max_wait == 1000

def test_message_response_parse_and_roundtrip():
    resp = response.MessageResponse(topic='topic1', payload=b'hello world', payload_size=11, log_start_offset=10, high_watermark=100)
    parsed_resp, payload = round_trip_response(resp)
    assert isinstance(parsed_resp, response.MessageResponseHeader)
    assert parsed_resp.topic == 'topic1'
    assert parsed_resp.payload_size == 11
    assert parsed_resp.log_start_offset == 10
    assert parsed_resp.high_watermark == 100
    assert payload == b'hello world'


def test_commit_offset_parse_and_response_roundtrip():
    cmd = commands.CommitOffsetCommand(topic='topic1', offset=42, acks=1)
    parsed = round_trip_command(cmd, checksum_enable=False)
    assert isinstance(parsed, commands.CommitOffsetCommand)
    assert parsed.topic == 'topic1'
    assert parsed.offset == 42
    assert parsed.acks == 1

    # Simulate broker response for commit
    resp = response.OffsetAckResponse(topic='topic1', offset=42, acks=1)
    parsed_resp, payload = round_trip_response(resp)
    assert isinstance(parsed_resp, response.OffsetAckResponse)
    assert parsed_resp.topic == 'topic1'
    assert parsed_resp.offset == 42
    assert parsed_resp.acks == 1
    assert payload is None, "OffsetAckResponse should not have a payload"


def test_puback_parse_and_response_roundtrip():
    resp = response.PubAckResponse(topic='topic2', offset=100, acks=0)
    parsed_resp, payload = round_trip_response(resp)
    assert isinstance(parsed_resp, response.PubAckResponse)
    assert parsed_resp.acks == 0
    assert parsed_resp.offset == 100
    assert payload is None, "PubAckResponse should not have a payload"

@pytest.mark.parametrize("bad", ["PUB t 2 payload", "CMT t 5 1", "ACK t 3 1", "OAK t 10 1"])
def test_invalid_acks_raise_value_error(bad):
    # feed directly to parser which operates on raw bytes
    with pytest.raises(ValueError):
        if bad.startswith('PUB'):
            parse_command(bad.encode())
        else:
            parse_response(bad.encode())

def test_isr_change_parse_and_response_roundtrip():
    cmd = commands.ISRChangeCommand(topic='topic3', isr_list=['node1', 'node2'])
    parsed = round_trip_command(cmd, checksum_enable=False)
    assert isinstance(parsed, commands.ISRChangeCommand)
    assert parsed.topic == 'topic3'
    assert parsed.isr_list == ['node1', 'node2']

def test_checksummed_publish_preserves_stored_record_format():
    command = commands.PublishCommand("topic", b"with spaces", 1, True)
    parsed = round_trip_command(command, checksum_enable=True)
    from pylogstream_protocol.parser import decode_record

    assert parsed.contains_checksum
    assert decode_record(parsed.payload)[1] == "with spaces"


@pytest.mark.parametrize(
    "tail, error",
    [(b"\x00", "Incomplete record length"), (b"\x00\x00\x00\x02x", "Incomplete record payload")],
)
def test_record_parser_rejects_truncated_tail(tail, error):
    from pylogstream_protocol.parser import parse_records

    records = parse_records(b"\x00\x00\x00\x01a" + tail)
    assert next(records) == (b"a", 5)
    with pytest.raises(ValueError, match=error):
        next(records)


def test_record_parser_counts_empty_records_in_exclusive_offsets():
    from pylogstream_protocol.parser import parse_records

    assert list(parse_records(b"\x00\x00\x00\x00\x00\x00\x00\x01a")) == [(b"", 4), (b"a", 9)]
