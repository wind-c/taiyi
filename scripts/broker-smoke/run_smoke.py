"""Launch a packaged Taiyi broker and run local MQTT smoke checks."""

import argparse
from contextlib import ExitStack, closing, contextmanager
import hashlib
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time


SCRIPTS = Path(__file__).resolve().parent
BUILD = SCRIPTS.parents[1] / "build"
ARTIFACTS = BUILD / "broker-smoke"
DEFAULT_JAR = BUILD / "libs" / "taiyi-1.0.0-SNAPSHOT-all.jar"


def prepare_artifacts() -> None:
    if ARTIFACTS.resolve() != ARTIFACTS:
        raise RuntimeError("Smoke artifacts must be under the repository build directory")
    ARTIFACTS.mkdir(parents=True, exist_ok=True)


def free_ports(count):
    with ExitStack() as reservations:
        ports = []
        for _ in range(count):
            listener = reservations.enter_context(socket.socket())
            listener.bind(("127.0.0.1", 0))
            ports.append(listener.getsockname()[1])
        return ports


def configure(directory, mqtt, websocket, api, health):
    directory.mkdir()
    values = {
        "vertx": {"eventLoopPoolSize": 2, "workerPoolSize": 8, "storageType": "ignite",
                  "cluster": {"enabled": False, "nodeId": "taiyi-jar-smoke"}},
        "mqtt": {"allowAnonymous": True, "checkAuthorization": False,
                 "tcp": {"host": "127.0.0.1", "port": mqtt, "ssl": {"enabled": False}},
                 "websocket": {"host": "127.0.0.1", "port": websocket, "ssl": {"enabled": False}}},
        "api": {"port": api, "ssl": {"enabled": False}, "cors": {"enabled": False},
                "jwt": {"secret": secrets.token_hex(32)}},
        "health": {"enabled": True, "port": health, "readyPath": "/ready", "cacheSeconds": 0},
        "security": {"authentication": {"providers": []}, "authorization": {"enabled": False}},
        "metrics": {"enabled": False},
        "tracing": {"enabled": False},
        "logging": {"appenders": {"file": {"enabled": False}}},
        "igniteStandalone": {
            "instanceName": "taiyi-jar-smoke", "deployMode": "STANDALONE", "metricsLogFrequency": 0,
            "discoverySpi": {"type": "VM", "ipAddresses": ["127.0.0.1:47500"]},
            "dataStorageConfiguration": {"defaultDataRegionConfiguration": {
                "name": "default", "initialSize": 32 * 1024**2, "maxSize": 256 * 1024**2,
                "persistenceEnabled": False,
            }},
        },
    }
    for section, value in values.items():
        name = "ignite_standalone" if section == "igniteStandalone" else section
        (directory / f"{name}.yaml").write_text(json.dumps({section: value}), encoding="utf-8")


def await_ready(process, port):
    deadline = time.monotonic() + 100
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"Broker exited with code {process.returncode} before /ready")
        try:
            with closing(HTTPConnection("127.0.0.1", port, timeout=2)) as connection:
                connection.request("GET", "/ready")
                response = connection.getresponse()
                if response.status == 200 and json.loads(response.read())["status"] == "UP":
                    return
        except OSError:
            pass
        time.sleep(0.2)
    raise TimeoutError("Broker did not become ready")


@contextmanager
def start_broker(java, jar, run, config, log):
    opens = [f"--add-opens=java.base/{package}=ALL-UNNAMED" for package in
             ("java.io", "java.nio", "java.util", "java.lang.invoke", "java.lang",
              "sun.nio.ch", "java.time", "java.math")]
    command = [java, "-Xms256m", "-Xmx512m", "-XX:MaxDirectMemorySize=512m",
               "-XX:ActiveProcessorCount=2", "-Djava.net.preferIPv4Stack=true",
               "-DIGNITE_LOCAL_HOST=127.0.0.1", "-DIGNITE_UPDATE_NOTIFIER=false",
               "-Denvironment=development", f"-Dconfig.dir={config}",
               f"-Dvertx.cacheDirBase={run / 'vertx-cache'}",
               *opens, "--add-opens=java.sql/java.sql=ALL-UNNAMED", "-jar", str(jar)]
    with log.open("wb") as broker_log:
        process = subprocess.Popen(
            command, cwd=run, stdin=subprocess.DEVNULL, stdout=broker_log,
            stderr=subprocess.STDOUT, env={**os.environ, "IGNITE_WORK_DIR": str(run / "ignite")},
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        try:
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
            process.wait(timeout=15)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jar", type=Path, default=DEFAULT_JAR)
    parser.add_argument("--java", default="java")
    args = parser.parse_args()
    jar = args.jar.resolve(strict=True)
    with jar.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    print(f"JAR SHA-256 {digest}", flush=True)
    prepare_artifacts()

    # The standalone Ignite seed must be free before allocating the application ports.
    with socket.socket() as seed:
        seed.bind(("127.0.0.1", 47500))
        mqtt, websocket, api, health = free_ports(4)

    with tempfile.TemporaryDirectory(prefix="run-", dir=ARTIFACTS) as temp:
        run = Path(temp).resolve()
        if run.parent != ARTIFACTS:
            raise RuntimeError("Unexpected runtime directory")
        config = run / "config"
        configure(config, mqtt, websocket, api, health)
        with start_broker(args.java, jar, run, config, ARTIFACTS / "broker.log") as process:
            await_ready(process, health)
            print(f"PASS /ready reports UP (MQTT port {mqtt})", flush=True)
            subprocess.run([sys.executable, "-B", str(SCRIPTS / "mqtt_smoke.py"), str(mqtt)],
                           check=True, timeout=150)


if __name__ == "__main__":
    main()
