"""Run MQTT functional smoke cases against a Taiyi broker on loopback."""

import argparse
import socket
from contextlib import ExitStack
from uuid import uuid4


def field(value: bytes) -> bytes:
    return len(value).to_bytes(2, "big") + value


def variable_integer(value: int) -> bytes:
    encoded = bytearray()
    while value >= 128:
        encoded.append((value & 0x7F) | 0x80)
        value >>= 7
    encoded.append(value)
    return bytes(encoded)


def read_variable_integer(read_byte) -> int:
    value = 0
    for shift in range(0, 28, 7):
        digit = read_byte()
        value |= (digit & 0x7F) << shift
        if digit < 128:
            return value
    raise AssertionError("Invalid MQTT variable-length integer")


class Client:
    def __init__(self, connection: socket.socket, level: int) -> None:
        self.connection = connection
        self.mqtt5 = level == 5

    def read(self, length: int) -> bytes:
        data = bytearray()
        while len(data) < length:
            chunk = self.connection.recv(length - len(data))
            if not chunk:
                raise EOFError("Broker closed the connection while reading an MQTT packet")
            data.extend(chunk)
        return bytes(data)

    def send(self, header: int, body: bytes = b"") -> None:
        self.connection.sendall(bytes([header]) + variable_integer(len(body)) + body)

    def receive(self, expected_header: int) -> bytes:
        header = self.read(1)[0]
        assert header == expected_header, f"Expected packet 0x{expected_header:02X}, got 0x{header:02X}"
        length = read_variable_integer(lambda: self.read(1)[0])
        assert length <= 65536, f"Unexpected packet length {length}"
        return self.read(length)

    def subscribe(self, topic: bytes, qos: int = 1) -> None:
        properties = b"\x00" if self.mqtt5 else b""
        self.send(0x82, b"\x00\x01" + properties + field(topic) + bytes([qos]))
        response = self.receive(0x90)
        assert response[:2] == b"\x00\x01", f"Unexpected SUBACK identifier: {response.hex()}"
        granted = skip_properties(response[2:]) if self.mqtt5 else response[2:]
        assert granted == bytes([qos]), f"Expected QoS {qos} SUBACK, got {response.hex()}"

    def unsubscribe(self, topic: bytes) -> None:
        identifier = b"\x00\x02"
        properties = b"\x00" if self.mqtt5 else b""
        self.send(0xA2, identifier + properties + field(topic))
        response = self.receive(0xB0)
        assert response[:2] == identifier, f"Unexpected UNSUBACK identifier: {response.hex()}"
        reasons = skip_properties(response[2:]) if self.mqtt5 else response[2:]
        assert reasons == (b"\x00" if self.mqtt5 else b""), f"Unexpected UNSUBACK: {response.hex()}"

    def receive_acknowledgement(self, header: int, identifier: bytes) -> None:
        response = self.receive(header)
        assert response[:2] == identifier, f"Unexpected acknowledgement identifier: {response.hex()}"
        if self.mqtt5:
            assert len(response) == 2 or response[2] == 0, f"Expected success, got {response.hex()}"
        else:
            assert len(response) == 2, f"Unexpected acknowledgement body: {response.hex()}"

    def publish(
        self, topic: bytes, payload: bytes, packet_id: int = 0, *, qos: int = 1, retained: bool = False
    ) -> None:
        identifier = packet_id.to_bytes(2, "big") if qos else b""
        properties = b"\x00" if self.mqtt5 else b""
        self.send(0x30 | (qos << 1) | int(retained), field(topic) + identifier + properties + payload)
        if qos == 1:
            self.receive_acknowledgement(0x40, identifier)
        elif qos == 2:
            self.receive_acknowledgement(0x50, identifier)
            self.send(0x62, identifier)
            self.receive_acknowledgement(0x70, identifier)

    def receive_publication(self, topic: bytes, payload: bytes, *, qos: int = 1, retained: bool = False) -> None:
        response = self.receive(0x30 | (qos << 1) | int(retained))
        topic_end = 2 + int.from_bytes(response[:2], "big")
        assert response[2:topic_end] == topic, f"Unexpected publication topic: {response[2:topic_end]!r}"
        received = response[topic_end:]
        if qos:
            identifier, received = received[:2], received[2:]
            assert len(identifier) == 2 and identifier != b"\x00\x00", "Invalid PUBLISH packet identifier"
        if self.mqtt5:
            received = skip_properties(received)
        assert received == payload, f"Expected payload {payload!r}, got {received!r}"
        if qos == 1:
            self.send(0x40, identifier)
        elif qos == 2:
            self.send(0x50, identifier)
            self.receive_acknowledgement(0x62, identifier)
            self.send(0x70, identifier)

    def disconnect(self, body: bytes = b"") -> None:
        self.send(0xE0, body)
        assert self.connection.recv(1) == b"", "Expected the broker to close the connection"


def skip_properties(data: bytes) -> bytes:
    digits = iter(data)
    length = read_variable_integer(lambda: next(digits))
    header_size = len(variable_integer(length))
    assert length + header_size <= len(data), "Invalid MQTT property length"
    return data[header_size + length:]


def connect(
    connections: ExitStack,
    port: int,
    level: int,
    client_id: bytes,
    *,
    clean: bool = True,
    session_present: bool = False,
    will_topic: bytes | None = None,
) -> Client:
    connection = connections.enter_context(socket.create_connection(("127.0.0.1", port), timeout=12))
    client = Client(connection, level)
    flags = 0x02 if clean else 0
    if will_topic is not None:
        flags |= 0x0C  # Will flag and QoS 1.
    body = field(b"MQTT") + bytes([level, flags, 0, 30])
    if client.mqtt5:
        expiry = (0 if clean else 60).to_bytes(4, "big")
        body += b"\x05\x11" + expiry
    body += field(client_id)
    if will_topic is not None:
        if client.mqtt5:
            body += b"\x00"  # Will property length.
        body += field(will_topic) + field(b"offline")
    client.send(0x10, body)
    response = client.receive(0x20)
    assert response[:2] == bytes([int(session_present), 0]), f"Unexpected CONNACK: {response.hex()}"
    return client


def smoke(port: int, level: int) -> None:
    protocol = "5" if level == 5 else "3.1.1"
    run_id = f"sm{level}{uuid4().hex[:10]}".encode("ascii")
    prefix = b"taiyi-smoke/" + run_id + b"/"
    messages_topic = prefix + b"messages"
    will_topic = prefix + b"will"
    retained_topic = prefix + b"retained"
    control_topic = prefix + b"control"
    subscriber_id = run_id + b"sub"

    with ExitStack() as connections:
        publisher = connect(connections, port, level, run_id + b"pub")
        publisher.subscribe(will_topic)
        subscriber = connect(connections, port, level, subscriber_id, clean=False, will_topic=will_topic)
        subscriber.subscribe(messages_topic, qos=2)
        publisher.publish(messages_topic, b"online", 1)
        subscriber.receive_publication(messages_topic, b"online")
        print(f"PASS MQTT {protocol} live QoS 1 publish/subscribe", flush=True)

        publisher.publish(messages_topic, b"qos-0", qos=0)
        subscriber.receive_publication(messages_topic, b"qos-0", qos=0)
        print(f"PASS MQTT {protocol} live QoS 0 publish/subscribe", flush=True)

        publisher.publish(messages_topic, b"qos-2", 2, qos=2)
        subscriber.receive_publication(messages_topic, b"qos-2", qos=2)
        print(f"PASS MQTT {protocol} live QoS 2 and both acknowledgement chains", flush=True)

        subscriber.connection.close()
        # Will delivery follows the persisted close and fences the offline publication.
        publisher.receive_publication(will_topic, b"offline")
        print(f"PASS MQTT {protocol} abrupt close delivers the Will", flush=True)
        publisher.publish(messages_topic, b"queued", 3)
        resumed = connect(connections, port, level, subscriber_id, clean=False, session_present=True, will_topic=will_topic)
        resumed.receive_publication(messages_topic, b"queued")
        publisher.publish(messages_topic, b"resumed", 4)
        resumed.receive_publication(messages_topic, b"resumed")
        print(f"PASS MQTT {protocol} persistent reconnect and offline replay", flush=True)

        resumed.connection.close()
        publisher.receive_publication(will_topic, b"offline")
        publisher.publish(messages_topic, b"queued-before-clean-connect", 5)
        fresh = connect(connections, port, level, subscriber_id)
        fresh.subscribe(control_topic)
        # PUBACK follows routing. Only the control publication should reach the fresh session.
        publisher.publish(messages_topic, b"sent-after-clean-connect", 6)
        publisher.publish(control_topic, b"new-session", 7)
        fresh.receive_publication(control_topic, b"new-session")
        print(f"PASS MQTT {protocol} clean reconnect drops the old subscription and queued message", flush=True)

        fresh.subscribe(messages_topic)
        publisher.publish(messages_topic, b"before-unsubscribe", 8)
        fresh.receive_publication(messages_topic, b"before-unsubscribe")
        fresh.unsubscribe(messages_topic)
        publisher.publish(messages_topic, b"after-unsubscribe", 9)
        publisher.publish(control_topic, b"still-subscribed", 10)
        fresh.receive_publication(control_topic, b"still-subscribed")
        fresh.disconnect()
        print(f"PASS MQTT {protocol} unsubscribe stops delivery and preserves the other subscription", flush=True)

        publisher.publish(retained_topic, b"retained", 11, retained=True)
        retained_subscriber = connect(connections, port, level, run_id + b"ret")
        retained_subscriber.subscribe(retained_topic)
        retained_subscriber.receive_publication(retained_topic, b"retained", retained=True)
        retained_subscriber.unsubscribe(retained_topic)
        retained_subscriber.disconnect()
        publisher.publish(retained_topic, b"", 12, retained=True)
        print(f"PASS MQTT {protocol} retained write and replay", flush=True)

        if level == 5:
            will_client = connect(connections, port, level, run_id + b"will", will_topic=will_topic)
            will_client.disconnect(b"\x04\x00")
            publisher.receive_publication(will_topic, b"offline")
            print("PASS MQTT 5 DISCONNECT 0x04 delivers the Will", flush=True)

        publisher.disconnect()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("port", type=int, help="MQTT TCP port of the local broker")
    args = parser.parse_args()
    smoke(args.port, 4)
    smoke(args.port, 5)


if __name__ == "__main__":
    main()
