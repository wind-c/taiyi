# Deployment

[← Back to README](../../README.en.md) · [简体中文](../zh/deployment.md)

## Docker Three-Node Sharding Cluster

`docker/docker-compose.yml` defines three Taiyi test nodes and explicitly selects `development` for each node, retaining the plaintext test endpoints below. Docker images themselves retain the strict `production` default.

The image health probe uses the independent loopback health listener (`http://127.0.0.1:8082/ready`), matching the default `/health` and `/ready` paths. The health port should stay bound to loopback and should not be published to the host or a Service.

| Node | MQTT TCP | MQTT WebSocket | API / Dashboard |
| --- | --- | --- | --- |
| taiyi-node-1 | `18831` | `8883` | `18081` |
| taiyi-node-2 | `18832` | `8884` | `18082` |
| taiyi-node-3 | `18833` | `8885` | `18083` |

### Build Image

```powershell
.\gradlew.bat shadowJar --console=plain
docker build -t taiyi-mqtt-broker:local .
```

### Start Cluster

```powershell
cd docker
docker compose up -d
docker compose ps
```

### Logs

```powershell
docker logs --tail 120 taiyi-node-1
docker logs --tail 120 taiyi-node-2
docker logs --tail 120 taiyi-node-3
```

### Stop Cluster

```powershell
cd docker
docker compose down
```

### Manual MQTT Validation

1. Connect client A to `localhost:18831` and subscribe to `sensor/room1/temp`.
2. Connect client B to `localhost:18832` and publish to `sensor/room1/temp`.
3. Verify that client A receives the cross-node message.
4. Connect client C to `localhost:18833`, subscribe to another topic, and repeat.
5. Restart `taiyi-node-3` and verify message delivery again.
6. Stop `taiyi-node-3` and confirm node1/node2 still deliver messages correctly.

## Kubernetes Prerequisites

Kubernetes manifests are provided under `k8s/`. The production deployment expects:

- A `taiyi-secrets` Secret containing the JWT secret, keystore/truststore passwords, and PKCS12 certificate material;
- A TLS Ingress Secret and, for the upstream API/WebSocket paths, the Ingress upstream CA certificate;
- Explicit Secret references for all credentials and certificate files; never bake production keys into ConfigMaps or images.

See the manifests and comments under `k8s/` for the expected keys and deployment flow.
