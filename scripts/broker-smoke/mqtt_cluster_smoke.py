"""Run cross-node MQTT tests against two Taiyi brokers on loopback."""

import argparse
from contextlib import ExitStack
from uuid import uuid4

from mqtt_smoke import connect


def smoke(port_a: int, port_b: int, level: int) -> None:
    protocol = "5" if level == 5 else "3.1.1"
    run_id = f"cl{level}{uuid4().hex[:10]}".encode("ascii")
    topic = b"taiyi-cluster-smoke/" + run_id + b"/messages"
    will_topic = b"taiyi-cluster-smoke/" + run_id + b"/will"
    subscriber_id = run_id + b"sub"

    with ExitStack() as connections:
        publisher_a = connect(connections, port_a, level, run_id + b"pub-a")
        publisher_a.subscribe(will_topic)
        subscriber_b = connect(
            connections, port_b, level, subscriber_id, clean=False, will_topic=will_topic
        )
        subscriber_b.subscribe(topic)

        publisher_a.publish(topic, b"online-from-a", 1)
        subscriber_b.receive_publication(topic, b"online-from-a")
        print(f"PASS MQTT {protocol} live QoS 1 from node A to node B", flush=True)

        subscriber_b.connection.close()
        # Will delivery follows the persisted close of the session on node B.
        publisher_a.receive_publication(will_topic, b"offline")
        publisher_a.publish(topic, b"queued-while-offline", 2)

        subscriber_a = connect(
            connections, port_a, level, subscriber_id, clean=False, session_present=True
        )
        subscriber_a.receive_publication(topic, b"queued-while-offline")
        print(f"PASS MQTT {protocol} persistent reconnect on node A and offline replay", flush=True)

        publisher_b = connect(connections, port_b, level, run_id + b"pub-b")
        publisher_b.publish(topic, b"online-from-b", 1)
        subscriber_a.receive_publication(topic, b"online-from-b")
        print(f"PASS MQTT {protocol} restored subscription receives live QoS 1 from node B", flush=True)

        subscriber_a.disconnect()
        publisher_a.disconnect()
        publisher_b.disconnect()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("port_a", type=int, help="MQTT port on node A")
    parser.add_argument("port_b", type=int, help="MQTT port on node B")
    args = parser.parse_args()
    if args.port_a == args.port_b:
        parser.error("node A and node B require different ports")
    for level in (4, 5):
        smoke(args.port_a, args.port_b, level)


if __name__ == "__main__":
    main()
