# 运维与验证

[← Back to README](../../README.md) · [English](../en/operations.md)

## 存储与集群

当前主要存储实现是 `IgniteStorageManager`。重要 cache 包括：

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

集群模式下，Vert.x 内部 cache：

- `__vertx.nodeInfo`
- `__vertx.subs`

会被预配置为 replicated cache，以降低节点加入和 rebalance 期间 EventBus 成员信息竞争风险。

## 测试与验证

### 单元与集成测试

```powershell
.\gradlew.bat test --console=plain
```

### 指定测试类

```powershell
.\gradlew.bat test --tests "com.wind.taiyi.verticles.ruleengine.RuleEnginePipelineTest" --console=plain
```

### E2E 测试

```powershell
.\gradlew.bat e2eTest --console=plain
```

E2E 测试需要外部依赖，部分场景需要 Docker Kafka / MySQL 等服务。

Kafka 输入场景可通过 `KAFKA_BOOTSTRAP_SERVERS` 连接本机测试 Broker。用例使用独立主题和消费组，验证订阅、主题热更新和删除连接器。

```powershell
$env:KAFKA_BOOTSTRAP_SERVERS = '127.0.0.1:9092'
.\gradlew.bat e2eTest --tests '*KafkaToRuleE2eTest' --console=plain
```

NATS 输入场景通过 `NATS_SERVER_EXE` 指定本机可执行文件，由测试启动和关闭 Core NATS Broker。Windows 示例使用 NATS Server 2.11.14。

```powershell
$env:NATS_SERVER_EXE = 'D:\tools\nats-server.exe'
.\gradlew.bat e2eTest --tests '*NatsToRuleE2eTest' --console=plain
```

RabbitMQ 输入场景通过 `RABBITMQ_E2E_PORT` 连接本机测试 Broker，使用该 Broker 的默认 `guest` 账户。用例会创建并清理独立的交换机和队列。

```powershell
$env:RABBITMQ_E2E_PORT = '5672'
.\gradlew.bat e2eTest --tests '*RabbitMqToRuleE2eTest' --console=plain
```

Pulsar 输入场景使用本机 Broker 的消息端口和管理端口。用例通过管理 API 创建独立测试主题，并在结束后清理。

```powershell
$env:PULSAR_E2E_URL = 'pulsar://127.0.0.1:6650'
$env:PULSAR_E2E_ADMIN_URL = 'http://127.0.0.1:8080'
.\gradlew.bat e2eTest --tests '*PulsarToRuleE2eTest' --console=plain
```

RocketMQ 输入场景通过 `ROCKETMQ_E2E_NAMESRV` 连接本机 NameServer。用例使用独立的测试主题和消费组。

```powershell
$env:ROCKETMQ_E2E_NAMESRV = '127.0.0.1:9876'
.\gradlew.bat e2eTest --tests '*RocketMqToRuleE2eTest' --console=plain
```

### Cluster E2E

```powershell
.\gradlew.bat clusterE2eTest --console=plain
```

### 最近验证记录

当前仓库相关验证：

- **全量非 E2E 回归**：209 个套件 / 2,878 个测试，0 失败 / 0 错误 / 0 跳过；集群发布帧预算相关定向 `TransmissiblePublishMessageCodecTest`、`ClusterPublishAcceptanceTest`、`ShardingStartupBarrierTest` 通过。
- **独立 JAR 冒烟**：单机 `/ready` + MQTT 3.1.1/5 17/17，双节点 `sharding` 9/9。
- **规则引擎与外部中间件 Docker 实服 E2E**：全量 14 个场景（5 个输入：Kafka/NATS/RabbitMQ/Pulsar/RocketMQ；4 类输出 Kafka/MySQL/PostgreSQL/Redis；规则/Dashboard 闭环 9 项）通过；Docker 三节点 `sharding` 跨节点 MQTT 3.1.1/5 冒烟 18/18，Dashboard/REST 跨节点链路通过。
- **故障与恢复验证**：离线/在线持久 QoS 2 订阅者所在节点强杀、整集群强杀后持久 WAL 重启、双向 EventBus TCP 分区拒绝与恢复、同节点 ID 重入群、离线 QoS 2 FIFO 回放、retained 和跨节点在线 QoS 2 投递全部通过（0 重复）。
- **60 分钟持久化 soak**：180,000 条确认且唯一送达（QoS1 144,000 + QoS2 36,000），0 重复、0 丢失，实际 3,600.141s（50 msg/s），整体 p50/p95/p99 = 2.153 / 5.249 / 6.868 ms；Working Set 峰值 648.3 MiB，降载后 646.6–648.5 MiB，线程/句柄稳定回落。详细 JVM/GC/NMT/类直方图快照由维护者在发布验证记录中留存。

注意：Windows 环境中 Kotlin 2.3.0 首次全量编译测试类建议为 Kotlin daemon 分配至少 2G 堆内存（已在 `gradle.properties` 中配置 `kotlin.daemon.jvmargs=-Xmx2g`）。
