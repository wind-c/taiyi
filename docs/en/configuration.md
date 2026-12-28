# Configuration

[← Back to README](../../README.en.md) · [简体中文](../zh/configuration.md)

Configuration entry:

```text
System property: -Dconfig.dir=<path>
Default: config
```

Select a profile with the JVM system property `-Denvironment=<profile>`. Its overrides are loaded from `<config.dir>/<profile>/`. The `ENVIRONMENT` environment variable and the metrics `environment` tag do not select the profile or security policy.

| `environment` property | Profile directory name | Security policy |
| --- | --- | --- |
| Unset | `production` | Strict validation |
| `development` (case and surrounding whitespace are ignored) | `development` | Explicitly permits development configuration |
| `production` (case and surrounding whitespace are ignored) | `production` | Strict validation |
| Any other nonblank name, such as `staging` or `loader-test` | Original string, without trimming or case conversion | Strict validation |
| Empty or whitespace only | None loaded | An `environment` configuration error |

Strict profiles require `mqtt.allowAnonymous=false`, `mqtt.checkAuthorization=true`, and TLS enabled for all three endpoints: `mqtt.tcp.ssl.enabled`, `mqtt.websocket.ssl.enabled`, and `api.ssl.enabled`, with valid TLS material. `security.authorization.enabled` does not replace the actual MQTT ACL switch, `mqtt.checkAuthorization`. The JWT secret must contain at least 32 characters. Secrets and configured memory seed user passwords must be explicitly supplied, without empty values, unresolved placeholders, or repository example values. Existing storage users do not require additional seed users.

The external `config/api.yaml` currently contains a literal JWT secret; setting `JWT_SECRET` alone does not override it. To inject it, change `api.jwt.secret` in the selected configuration to `${JWT_SECRET}`, or explicitly override it in the profile's `api.yaml`. The default startup rejects development templates that do not satisfy strict validation. Supply secure configuration, or explicitly select `development` for local development.

Configuration layers:

- `config/`: authoritative external configuration for non-Docker deployments
- `docker/nodeX/config/`: mounted per-node configuration for Docker deployments
- `src/main/resources/config/`: minimal in-jar fallback configuration

Important files:

| File | Purpose |
| --- | --- |
| `config/vertx.yaml` | Vert.x, EventBus, cluster mode, sharding parameters |
| `config/verticles.yaml` | Verticle instances, worker pools, threading model |
| `config/mqtt.yaml` | MQTT TCP / WebSocket settings |
| `config/api.yaml` | REST API, JWT, CORS, HTTP rate limit, advertised endpoints |
| `config/security.yaml` | Users and ACL authorization rules |
| `config/limits.yaml` | Cluster-wide retained / ACL / rule / action / connector quotas |
| `config/ignite_cluster.yaml` | Cluster-mode Ignite configuration |
| `config/ignite_standalone.yaml` | Standalone Ignite configuration |
| `config/metrics.yaml` | Metrics registries, exporters, tags |
| `config/tracing.yaml` | OpenTelemetry tracing |
| `config/integrations.yaml` | Kafka, Redis, database defaults |
| `config/logging.yaml` | Logging level and format |

Cluster publication codec limits: total outer frame budget is 32 MiB (the codec body reserves 8 KiB for the Vert.x EventBus envelope), with at most 100,000 subscriber IDs, 100,000 session ownership records, and 100,000 MQTT properties per publication. Vert.x 5.2.1/5.2.5 `EventBusOptions` does not expose a pre-frame receive limit; `Vert.x InboundConnection` allocates from the declared 4-byte length before codec validation. Keep the EventBus listener on a trusted Broker network and bound JVM/direct memory.

For multi-node deployment, update at least:

- `vertx.cluster.nodeId`
- `vertx.eventBus.port`
- `vertx.eventBus.clusterPublicHost`
- `vertx.eventBus.clusterPublicPort`
- `igniteCluster.instanceName`
- `igniteCluster.discoverySpi.ipAddresses`
- `api.port`
- exposed MQTT ports
- `api.jwt.secret`
