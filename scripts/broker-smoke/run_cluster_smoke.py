"""Start two Taiyi brokers from one JAR and run the loopback MQTT smoke."""

import argparse
from contextlib import ExitStack, closing
import hashlib
from http.client import HTTPConnection
import json
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time

from run_smoke import (
    ARTIFACTS,
    DEFAULT_JAR,
    SCRIPTS,
    await_ready,
    configure,
    free_ports,
    prepare_artifacts,
    start_broker,
)


DISCOVERY_PORTS = (47500, 47501)
IGNITE_PORTS = DISCOVERY_PORTS + (47100, 47101)


def configure_cluster(run: Path, node_id: str, ports: list[int], secret: str) -> Path:
    mqtt, websocket, api, health, event_bus = ports
    config = run / "config"
    configure(config, mqtt, websocket, api, health)

    vertx_file = config / "vertx.yaml"
    vertx = json.loads(vertx_file.read_text(encoding="utf-8"))
    vertx["vertx"].update({
        "cluster": {"enabled": True, "nodeId": node_id, "ha": False, "quorumSize": 1,
                    "clusterManager": "ignite", "clusterMode": "sharding",
                    "sharding": {"virtualNodeCount": 150, "shardKeyLevels": 2}},
        "eventBus": {"host": "127.0.0.1", "port": event_bus,
                     "clusterPublicHost": "127.0.0.1", "clusterPublicPort": event_bus},
    })
    vertx_file.write_text(json.dumps(vertx), encoding="utf-8")

    standalone = json.loads((config / "ignite_standalone.yaml").read_text(encoding="utf-8"))["igniteStandalone"]
    standalone.update({"instanceName": node_id, "deployMode": "CLUSTER",
                       "discoverySpi": {"type": "VM",
                                        "ipAddresses": [f"127.0.0.1:{port}" for port in DISCOVERY_PORTS]}})
    (config / "ignite_cluster.yaml").write_text(json.dumps({"igniteCluster": standalone}), encoding="utf-8")

    api_file = config / "api.yaml"
    api_config = json.loads(api_file.read_text(encoding="utf-8"))
    api_config["api"]["jwt"]["secret"] = secret
    api_file.write_text(json.dumps(api_config), encoding="utf-8")
    return config


def request_json(port: int, path: str, *, body: dict | None = None, token: str | None = None) -> dict:
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    with closing(HTTPConnection("127.0.0.1", port, timeout=5)) as connection:
        connection.request("POST" if body is not None else "GET", path,
                           json.dumps(body) if body is not None else None, headers)
        response = connection.getresponse()
        if response.status != 200:
            raise RuntimeError(f"{path} returned HTTP {response.status}")
        return json.loads(response.read())


def await_members(port: int, token: str, node_id: str, node_ids: set[str]) -> dict:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        topology = request_json(port, "/api/cluster/nodes", token=token)
        nodes = topology["nodes"]
        members = {node["id"] for node in nodes}
        if not members <= node_ids:
            raise RuntimeError(f"Unexpected cluster members: {members}")
        if members == node_ids:
            current = [node["id"] for node in nodes if node["current"]]
            assert len(nodes) == 2 and current == [node_id], f"Unexpected current node: {current}"
            return topology
        time.sleep(0.2)
    raise TimeoutError(f"{node_id} did not report both expected cluster members")


def await_sharding_join(log: Path, node_id: str) -> None:
    marker = f"Successfully handled node join: {node_id}"
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if marker in log.read_text(encoding="utf-8", errors="replace"):
            return
        time.sleep(0.2)
    raise TimeoutError(f"Sharding topology did not finish adding {node_id}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jar", type=Path, default=DEFAULT_JAR)
    parser.add_argument("--java", default="java")
    args = parser.parse_args()
    jar = args.jar.resolve(strict=True)
    with jar.open("rb") as stream:
        print(f"JAR SHA-256 {hashlib.file_digest(stream, 'sha256').hexdigest()}", flush=True)
    prepare_artifacts()

    with ExitStack() as reservations:
        for port in IGNITE_PORTS:
            listener = reservations.enter_context(socket.socket())
            listener.bind(("127.0.0.1", port))
        ports = free_ports(10)
    node_ports = (ports[:5], ports[5:])
    nonce = secrets.token_hex(5)
    node_ids = (f"smoke-a-{nonce}", f"smoke-b-{nonce}")
    secret = secrets.token_hex(32)

    with tempfile.TemporaryDirectory(prefix="cluster-run-", dir=ARTIFACTS) as temp, ExitStack() as brokers:
        runtime = Path(temp).resolve()
        if runtime.parent != ARTIFACTS:
            raise RuntimeError("Unexpected runtime directory")
        for index, (node_id, node_endpoints) in enumerate(zip(node_ids, node_ports)):
            run = runtime / node_id
            run.mkdir()
            config = configure_cluster(run, node_id, node_endpoints, secret)
            log = ARTIFACTS / f"cluster-node-{index + 1}.log"
            process = brokers.enter_context(start_broker(args.java, jar, run, config, log))
            await_ready(process, node_endpoints[3])
            print(f"PASS /ready reports UP for {node_id} (MQTT port {node_endpoints[0]})", flush=True)
            if index == 0:
                credentials = {"username": f"operator-{nonce}", "password": f"{secrets.token_hex(16)}-aZ1!"}
                bootstrap = request_json(node_endpoints[2], "/api/bootstrap/admin", body=credentials)
                assert bootstrap["success"], "Smoke broker failed to create its isolated admin"
                token = request_json(node_endpoints[2], "/api/auth", body=credentials)["token"]

        for index, (node_id, node_endpoints) in enumerate(zip(node_ids, node_ports)):
            topology = await_members(node_endpoints[2], token, node_id, set(node_ids))
            (ARTIFACTS / f"cluster-node-{index + 1}-members.json").write_text(
                json.dumps(topology, indent=2), encoding="utf-8",
            )
        await_sharding_join(ARTIFACTS / "cluster-node-1.log", node_ids[1])
        print(f"PASS sharding topology confirms both members: {', '.join(node_ids)}", flush=True)
        subprocess.run([sys.executable, "-B", str(SCRIPTS / "mqtt_cluster_smoke.py"),
                        *(str(endpoints[0]) for endpoints in node_ports)], check=True, timeout=120)


if __name__ == "__main__":
    main()
