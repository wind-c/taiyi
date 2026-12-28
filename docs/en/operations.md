# Operations and Verification

[← Back to README](../../README.en.md) · [简体中文](../zh/operations.md)

## Storage and Clustering

The primary storage implementation is `IgniteStorageManager`. Important caches include:

- `CLIENTS`
- `SESSIONS`
- `SUBSCRIPTIONS`
- `RETAINED_MESSAGES`
- `INFLIGHT_MESSAGES`
- `LOGIN_AUTH`
- `PUBLISH_ACL`
- `SUBSCRIBE_ACL`
- `RULES`
- `ACTION_CONFIGS`
- `CONNECTOR_CONFIGS`

In cluster mode, Vert.x internal caches:

- `__vertx.nodeInfo`
- `__vertx.subs`

are preconfigured as replicated caches to reduce EventBus membership races during node join and rebalance.

## Testing

### Unit and Integration Tests

```powershell
.\gradlew.bat test --console=plain
```

### Specific Test Class

```powershell
.\gradlew.bat test --tests "com.wind.taiyi.verticles.ruleengine.RuleEnginePipelineTest" --console=plain
```

### E2E Tests

```powershell
.\gradlew.bat e2eTest --console=plain
```

E2E tests may require Docker-backed external services such as Kafka and MySQL.

### Cluster E2E

```powershell
.\gradlew.bat clusterE2eTest --console=plain
```

### Recent Verification

Current repository verification:

- Full non-E2E regression: 209 suites / 2,878 tests, 0 failures / 0 errors / 0 skipped; targeted `TransmissiblePublishMessageCodecTest`, `ClusterPublishAcceptanceTest`, and `ShardingStartupBarrierTest` for the cluster publication frame budget pass.
- Standalone JAR smoke: standalone `/ready` + MQTT 3.1.1/5 17/17, two-node `sharding` 9/9.
- Middleware Docker E2E: all 14 rule-engine scenarios passed (5 inputs: Kafka/NATS/RabbitMQ/Pulsar/RocketMQ; 4 output types Kafka/MySQL/PostgreSQL/Redis; 9 rule/Dashboard loopback cases); three-node Docker `sharding` MQTT 3.1.1/5 smoke 18/18 and Dashboard/REST cross-node flow passed.
- Fault recovery: offline/online persistent QoS 2 subscriber owner kill, whole-cluster hard kill + persistent WAL restart, bidirectional EventBus TCP partition/refusal/recovery, same-node-ID rejoin, offline QoS 2 FIFO replay, retained recovery, and post-restart cross-node QoS 2 all passed with 0 duplicates.
- 60-minute persistent soak: 180,000 confirmed and uniquely delivered messages (QoS1 144,000 + QoS2 36,000), 0 duplicates, 0 lost, 3,600.141 s at 50 msg/s, overall p50/p95/p99 = 2.153 / 5.249 / 6.868 ms; Working Set peak 648.3 MiB, 646.6–648.5 MiB after drain, stable thread/handle counts.. Detailed JVM/GC/NMT/class histogram snapshots are retained in the maintainers' release verification records.

On Windows, Kotlin daemon connection can fail because of local daemon or permission state. Gradle falls back to non-daemon compilation; the build is valid if it ends with `BUILD SUCCESSFUL`.
