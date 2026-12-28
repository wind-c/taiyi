# Taiyi MQTT Broker

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

> [中文](README.md) | English

Taiyi is a distributed MQTT broker built with Kotlin, Vert.x, Apache Ignite, and Apache Camel. It is designed for high-throughput MQTT ingestion, clustered subscription routing, cross-node message delivery, a rule engine, dashboard management APIs, and IoT-oriented integrations.

The current codebase focuses on:

- MQTT 3.1.1 / MQTT 5 over TCP, WebSocket, TLS/mTLS
- QoS 0/1/2, retained messages, Will, persistent sessions, session takeover, offline replay, and expiry maintenance
- Standalone Ignite storage and Ignite-backed cluster mode
- `full` remote-distribution mode and `sharding` subscription-sharding mode
- Sharded offline durable QoS 2 queueing, cross-node acceptance/retry/dedupe, and WAL recovery
- Cluster-wide `limits.yaml` storage quotas with transactional quota ledgers
- SQL / Script rule evaluation with an AviatorScript sandbox
- Dashboard REST APIs, JWT authentication, ACL, and sensitive config masking
- Kafka, MySQL, PostgreSQL, Redis, HTTP, MQTT, RabbitMQ, NATS, Pulsar, RocketMQ, and other connectors
- Micrometer / Prometheus metrics and OpenTelemetry tracing hooks
- GraalVM Native Image build entry (see "GraalVM Native Image Build")

## Contents

- [Architecture](#architecture)
- [Features](#features)
- [Technology Stack](#technology-stack)
- [Project Layout](#project-layout)
- [Requirements](#requirements)
- [Quick Start](#quick-start)
- [Known Limitations](#known-limitations)
- [Community and Documentation](#community-and-documentation)
- [License](#license)
- [简体中文](README.md)

## Architecture

Taiyi is organized as a set of Vert.x verticles. Components communicate through the Vert.x EventBus. Apache Ignite stores distributed broker state such as sessions, subscriptions, retained messages, authentication records, ACLs, and rule-engine configuration. Apache Camel is used by the rule engine to connect to external systems.

```text
Application
├── ConfigLoader / ConfigValidator
├── Vert.x Runtime
│   └── MainVerticle
│       ├── ConnectionVerticle
│       │   ├── MQTT TCP Server
│       │   └── MQTT WebSocket Server
│       ├── SessionMaintainVerticle
│       ├── ApiServerVerticle
│       │   ├── Dashboard Static Files
│       │   ├── Auth / ACL / Devices API
│       │   ├── Metrics API
│       │   └── Connector / Action / Rule API
│       ├── RuleEngineVerticle
│       │   ├── RuleFactory
│       │   ├── ConnectorFactory
│       │   ├── ActionFactory
│       │   ├── Cache Event Handlers
│       │   └── Apache Camel Context
│       ├── RemoteDistributionVerticle
│       │   └── full cluster mode
│       └── SubscriptionShardingVerticle
│           └── sharding cluster mode
└── StorageManager
    └── IgniteStorageManager
```

## Features

### MQTT Broker

- MQTT 3.1.1 and MQTT 5.0; TCP default port `1883`, WebSocket default port `8883`
- TLS and mTLS on both TCP and WebSocket using JKS / PKCS12 material
- Full QoS 0/1/2 handshakes, DUP retransmission, packet ID/order/timeout control, subscription quota, and outbound byte quota
- Retained write/overwrite/delete/replay and Will delivery (including MQTT 5 DISCONNECT `0x04`, expiry, and durable recovery)
- Persistent sessions, Clean Start/Session Expiry, session takeover, reconnect replay, offline replay, and offline session import
- Keepalive is negotiated by MQTT CONNECT and enforced by Vert.x at 1.5x timeout; `mqtt.keepAliveTimeout` is kept as a compatibility no-op
- Client ID length limit (MQTT 3.1.1 code 2 / MQTT 5 `0x85`), `maxMessageSize`, Maximum Packet Size, Topic Alias, Receive Maximum
- Anonymous access and Publish/Subscribe ACL switches
- `mqtt.maxConnections` admission quota, connection timeout, and `kick` termination

### Cluster Modes

`config/vertx.yaml` controls the cluster mode through `vertx.cluster.clusterMode`:

- `full`: deploys `RemoteDistributionVerticle`
- `sharding`: deploys `SubscriptionShardingVerticle` and routes subscriptions by topic shard

Sharding mode uses:

- `shardKeyLevels`: the number of topic levels used as the shard key
- `virtualNodeCount`: consistent-hashing virtual node count
- Ignite caches for sessions, subscriptions, nodes, durable publications, and rule-engine state coordination

Cross-node capabilities:

- Ordinary QoS 1 downstream acceptance, retry, and final deduplication
- Sharded offline durable QoS 2 claim, lease, delivery plan, FIFO replay, and idempotency
- Owned Session epoch, node boot ID, connection ID fencing, and failed-owner takeover
- Node join/leave rebuild, same-node-ID rejoin, and cross-node live delivery
- Bidirectional EventBus frame budget; sender-side 32 MiB total outer frame budget with an 8 KiB envelope reserve

### Storage Quotas

`config/limits.yaml` defines cluster-wide limits. Every node must use identical values, and changing limits requires stopping the entire cluster first:

```yaml
storageLimits:
  retainedMessages:
    maxEntries: 100000
    maxBytes: 268435456
  publishAcl:
    maxEntries: 100000
  subscribeAcl:
    maxEntries: 100000
  rules:
    maxEntries: 10000
  actionConfigs:
    maxEntries: 10000
  connectorConfigs:
    maxEntries: 10000
```

- Retained and configuration resources use transactional ledgers `RETAINED_QUOTA_V1` / `CONFIG_QUOTA_V1`
- Quota checks commit in the same Ignite transaction as the write and roll back atomically on overflow
- API overflow returns HTTP `507 STORAGE_QUOTA_EXCEEDED`; MQTT retained overflow follows the existing failure path without ACK
- Low-cardinality rejection metric: `taiyi.storage.quota.rejected{resource=...}`

### Rule Engine

- Rule condition types: `SQL`, `SCRIPT`
- SQL: Calcite/Ignite SQL, JSQLParser validation, topic filter + event type + WHERE condition
- Script: AviatorScript sandbox (no `new`/module imports/static reflection, empty allowlist, loop/length limits, LRU cache)
- Event types: message publish, client connect/disconnect, session subscribe/unsubscribe, external input events
- Rule matching: topic filter + event type + condition expression + priority
- Action types:
  - `MESSAGE_FORWARD`
  - `MESSAGE_TRANSFORM`
  - `BATCH_SEND`
- Execution modes:
  - `SEQUENTIAL`
  - `PARALLEL`
- Runtime hot sync for Connector / Action / Rule changes through Ignite cache listeners with dependency order replacement and old-runtime drain
- Generic action retry is not supported; creating/updating a `retry` field returns HTTP 400 (historical values are preserved)

### Dashboard and Management API

- Dashboard entry: `/dashboard/`
- Login and JWT authentication: `/api/auth` (issuer/audience/expiry/algorithm restrictions)
- Bootstrap admin endpoint: `/api/bootstrap/admin`
- APIs for devices, users, Publish/Subscribe ACLs, cluster nodes, metrics, rules, connectors, and actions
- JWT roles/RBAC, management API rate limiting (429 / Retry-After), and `1 MiB` request body limit
- Connector `/test` is protected by SSRF policy and allowlists
- Sensitive Connector / Action fields are masked in API responses: password, token, secret, credential, api key, authorization/bearer, JSON headers, etc.
- Health endpoints: independent loopback `/health`, `/ready`, and `/api/health/details`

## Technology Stack

| Area | Technology |
| --- | --- |
| Language | Kotlin, JVM 21 |
| Runtime | Vert.x 5.2.1, Vert.x Coroutines |
| MQTT | Vert.x MQTT |
| Cluster / Storage | Apache Ignite 2.18.0 (standalone or Vert.x Ignite cluster) |
| Rule Engine | Ignite SQL / Calcite, AviatorScript, JSQLParser |
| Integration | Apache Camel 4.16.0 |
| Metrics | Micrometer, Prometheus registry |
| Tracing | OpenTelemetry |
| Logging | SLF4J / Logback |
| Build | Gradle Kotlin DSL, ShadowJar, GraalVM Native Image (optional) |
| Test | JUnit 5, Vert.x JUnit5, MockK, Testcontainers |

## Project Layout

```text
.
├── config/                         # authoritative external config
├── docker/                         # Docker compose and per-node mounted configs
├── docs/                           # public docs (configuration, deployment, native image, operations)
├── k8s/                            # Kubernetes assets
├── scripts/                        # helper scripts
├── src/main/kotlin/com/wind/taiyi/
│   ├── Application.kt              # application entry point
│   ├── auth/                       # authentication
│   ├── chain/                      # MQTT processing chain
│   ├── codec/                      # EventBus / MQTT codecs
│   ├── common/                     # shared broker components
│   ├── config/                     # config models, loading, validation
│   ├── exception/                  # unified exceptions and API errors
│   ├── health/                     # health services
│   ├── observability/              # metrics / tracing bootstrap
│   ├── storage/                    # storage interfaces
│   │   └── ignite/                 # Ignite implementations
│   ├── utils/                      # utilities
│   └── verticles/
│       ├── api/                    # REST API and dashboard static files
│       ├── maintain/               # session maintenance
│       ├── remote/                 # full-mode remote distribution
│       ├── ruleengine/             # rules, connectors, actions
│       ├── sharding/               # subscription sharding
│       └── transport/              # MQTT transport
├── src/main/resources/
│   ├── dashboard/                  # dashboard static assets
│   └── config/                     # minimal in-jar fallback config
└── src/test/kotlin/                # unit, integration, and E2E tests
```

## Requirements

- JDK 21
- Gradle Wrapper from this repository
- Optional: GraalVM Community with `native-image` and a C/C++ toolchain for native executables
- Docker Desktop, optional but required for cluster and some E2E tests
- Windows PowerShell or Bash
- Optional MQTT client, such as MQTTX, mosquitto, or a Paho-based client

## Quick Start

### Compile

Windows:

```powershell
.\gradlew.bat compileKotlin --console=plain
```

Linux / macOS:

```bash
./gradlew compileKotlin --console=plain
```

### Run Tests

```powershell
.\gradlew.bat test --console=plain
```

The default `test` task excludes tests tagged with `e2e`.

### Build the Fat Jar

```powershell
.\gradlew.bat shadowJar --console=plain
```

The fat jar is usually generated at:

```text
build/libs/taiyi-1.0.0-SNAPSHOT-all.jar
```

### GraalVM Native Image Build

See [Native Image documentation](docs/en/native-image.md).

### Run Locally

This example explicitly selects `development` and loads the development configuration from the external `config/` directory:

```powershell
java `
  --add-opens java.base/java.io=ALL-UNNAMED `
  --add-opens java.base/java.nio=ALL-UNNAMED `
  --add-opens java.base/java.util=ALL-UNNAMED `
  --add-opens java.base/java.lang.invoke=ALL-UNNAMED `
  --add-opens java.base/java.lang=ALL-UNNAMED `
  --add-opens java.base/sun.nio.ch=ALL-UNNAMED `
  --add-opens java.sql/java.sql=ALL-UNNAMED `
  --add-opens java.base/java.time=ALL-UNNAMED `
  --add-opens java.base/java.math=ALL-UNNAMED `
  -Djava.net.preferIPv4Stack=true `
  -Dconfig.dir=config `
  -Denvironment=development `
  -jar build/libs/taiyi-1.0.0-SNAPSHOT-all.jar
```

Common local endpoints:

- MQTT TCP: `localhost:1883`
- MQTT WebSocket: `ws://localhost:8883/mqtt`
- REST API: `http://localhost:8081`
- Dashboard: `http://localhost:8081/dashboard/`

Development users in `config/security.yaml`:

- `admin / admin123`
- `client / client123`

These plaintext endpoints and example credentials require explicit development mode. Production and custom profiles must satisfy the requirements below.

## Configuration

See [Configuration documentation](docs/en/configuration.md).

## Deployment

See [Deployment documentation](docs/en/deployment.md).

## Dashboard and REST API

See [Dashboard and REST API documentation](docs/en/api.md).

## Rule Engine

See [Rule Engine documentation](docs/en/rule-engine.md).

## Operations and Verification

See [Operations and Verification documentation](docs/en/operations.md).

## Known Limitations

- Sensitive config values are masked in read responses (including `authorization`/`bearer` and sensitive JSON headers); masked update values preserve existing secrets, while explicit new values replace them.
- AviatorScript rules run in a sandbox (no `new`, module imports, or static reflection; empty class allowlist; `MAX_LOOP_COUNT=10,000`; 64 KiB script limit; LRU cache). Untrusted multi-tenant scripts still benefit from separate tenant resource quotas.
- Current management APIs are global after authentication; tenant/resource-owner isolation is not implemented yet.
- Connector `/test` uses the node-wide management API rate limit and `api.connectorTestPolicy` SSRF protection (cloud metadata always blocked, loopback/private networks blocked by default in production, hostname/wildcard/CIDR allowlists).
- Clustering and storage support only Ignite; configuration validation rejects other providers.
- Generic action retry is not supported; creating/updating `retry` returns HTTP 400 while historical values are preserved.
- Vert.x 5.2.1/5.2.5 `EventBusOptions` has no pre-frame receive limit; Taiyi enforces a 32 MiB sender-side outer frame budget including an 8 KiB envelope reserve, while receiver-side pre-allocation remains an upstream residual risk. Keep the EventBus listener on a trusted Broker network and bound JVM/direct memory.
- Full Ignite discovery/communication transport-layer partition recovery still needs an isolated network environment; verified partition coverage is at the EventBus TCP layer.
- GraalVM Native Image verification covers standalone MQTT 3.1.1/5 smoke (17/17), `SCRIPT` rules + HTTP connector forwarding, two-node `sharding` cluster MQTT smoke (9/9), and QoS1/QoS2 performance sampling. Native runtime uses the Ignite Indexing/H2 SQL engine and AviatorScript interpreter mode. `SQL` condition rules are not supported yet because they rely on Calcite/Janino runtime compilation; other connectors, failover recovery, long-running operation, and more complex cluster scenarios are not yet verified, so `SQL` rules, full connector coverage, or production clusters should use the JVM fat jar.
- Production deployments must replace default users, JWT secrets, CORS settings, ACL policy, and Ignite discovery settings.

## Community and Documentation

- [Contributing](CONTRIBUTING.md)
- [Security Policy](SECURITY.md)
- [Code of Conduct](CODE_OF_CONDUCT.md)
- [Changelog](CHANGELOG.md)
- [Configuration](docs/en/configuration.md)
- [Deployment (Docker / Kubernetes)](docs/en/deployment.md)
- [Dashboard and REST API](docs/en/api.md)
- [Rule Engine](docs/en/rule-engine.md)
- [GraalVM Native Image](docs/en/native-image.md)
- [Operations and Verification](docs/en/operations.md)

## License

Licensed under the [Apache License, Version 2.0](LICENSE). Third-party components remain under their respective licenses.
