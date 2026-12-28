# Taiyi MQTT Broker

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

> 中文 | [English](README.en.md)

Taiyi 是一个基于 Kotlin、Vert.x、Apache Ignite 和 Apache Camel 构建的分布式 MQTT Broker。项目目标是提供高性能 MQTT 接入、集群订阅分片、跨节点消息投递、规则引擎、Dashboard 管理 API，以及面向 IoT 场景的多种数据连接器。

当前代码重点支持：

- MQTT 3.1.1 / MQTT 5 TCP、WebSocket、TLS/mTLS 接入
- QoS 0/1/2、retained、Will、持久会话、会话接管、离线回放和过期清理
- 单机 Ignite 存储与 Ignite 集群模式
- `full` 全量远程分发模式和 `sharding` 订阅分片模式
- 分片离线持久 QoS 2 入队、跨节点回执确认/重试/去重和 WAL 恢复
- 全集群共享的 `limits.yaml` 存储配额与配额账本
- 基于 SQL / Script 的规则引擎（AviatorScript 沙箱）
- Connector / Action / Rule 的 Dashboard REST API、JWT 鉴权、ACL 和敏感配置脱敏
- Kafka、MySQL、PostgreSQL、Redis、HTTP、MQTT、RabbitMQ、NATS、Pulsar、RocketMQ 等连接器
- Prometheus / Micrometer 指标、OpenTelemetry tracing 配置入口
- GraalVM Native Image 编译、打包与性能验证入口（见“GraalVM Native Image 编译与打包”）

## 目录

- [架构概览](#架构概览)
- [核心能力](#核心能力)
- [技术栈](#技术栈)
- [项目结构](#项目结构)
- [环境要求](#环境要求)
- [快速开始](#快速开始)
- [已知限制](#已知限制)
- [社区与文档](#社区与文档)
- [许可证](#许可证)
- [English](README.en.md)

## 架构概览

Taiyi 采用 Vert.x Verticle 分层部署，核心组件通过 Vert.x EventBus 解耦通信。Ignite 负责分布式缓存、会话、订阅、规则配置和 ACL 等状态存储；规则引擎通过 Apache Camel 连接外部系统并执行 Action。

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
        ├── Session / Client / Subscription
        ├── Retained / Inflight
        ├── Login Auth / ACL
        └── Rule / Action / Connector Config
```

## 核心能力

### MQTT Broker

- MQTT 3.1.1 与 MQTT 5.0，TCP 默认端口：`1883`，WebSocket 默认端口：`8883`
- TCP / WebSocket 均支持 TLS 与 mTLS（JKS / PKCS12）
- QoS 0/1/2 完整握手、DUP 重传、packetId/顺序/超时控制、订阅配额和出站字节配额
- retained 写入/覆盖/删除/回放、Will（含 MQTT 5 DISCONNECT `0x04`、过期和持久恢复）
- 持久会话、Clean Start/Session Expiry、会话接管、断线重连、离线消息回放和离线会话导入
- keepalive 由客户端 CONNECT 协商并由 Vert.x 按 1.5 倍超时执行；`mqtt.keepAliveTimeout` 为兼容无操作字段
- client id 长度限制（MQTT 3.1.1 code 2 / MQTT 5 `0x85`）、`maxMessageSize`、最大 packet size、Topic Alias、Receive Maximum
- 支持匿名访问开关和 Publish/Subscribe ACL 授权开关
- `mqtt.maxConnections` 连接配额、连接超时、`kick` 下线与关闭排空

### 集群模式

`config/vertx.yaml` 中的 `vertx.cluster.clusterMode` 决定集群策略：

- `full`：部署 `RemoteDistributionVerticle`，用于全量远程分发模式
- `sharding`：部署 `SubscriptionShardingVerticle`，基于主题分片和 Ignite 状态协调跨节点投递

sharding 模式使用：

- `shardKeyLevels`：主题前 N 层作为分片键
- `virtualNodeCount`：一致性哈希虚拟节点数
- Ignite cache 保存会话、订阅、节点、持久发布和规则运行时状态

跨节点能力：

- 普通 QoS 1 下游接纳确认、重试与最终去重
- 分片离线持久 QoS 2 claim、租约、投递计划、FIFO 回放和幂等
- Owned Session 所有权 epoch、node boot ID、connection ID fencing 与故障 owner 接管
- 节点加入/离开、分片重建、同节点 ID 重入群和跨节点实时投递
- 双向 EventBus 帧预算与 codec 边界；发送侧 32 MiB 总外层帧预算（预留 8 KiB envelope）

### 存储配额

`config/limits.yaml` 配置全集群共享的存储上限，所有节点必须一致，修改前须停止整个集群：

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

- retained 与配置资源分别使用事务账本 `RETAINED_QUOTA_V1` / `CONFIG_QUOTA_V1`
- 与业务写入在同一 Ignite 事务提交，超限整体回滚
- API 超限返回 HTTP `507 STORAGE_QUOTA_EXCEEDED`；MQTT retained 超限沿失败路径拒绝
- 低基数拒绝指标：`taiyi.storage.quota.rejected{resource=...}`

### 规则引擎

- 规则类型：`SQL`、`SCRIPT`
- SQL：Calcite/Ignite SQL、JSQLParser 解析、topic filter + event type + WHERE 条件
- Script：AviatorScript 沙箱（禁用 `new`/模块/静态反射、空类白名单、循环/长度上限、LRU 缓存）
- 事件类型：消息发布、客户端连接/断开、会话订阅/取消订阅、外部输入消息等
- 规则匹配：topic filter + event type + condition expression + priority
- 动作类型：
  - `MESSAGE_FORWARD`
  - `MESSAGE_TRANSFORM`
  - `BATCH_SEND`
- 动作执行模式：
  - `SEQUENTIAL`
  - `PARALLEL`
- Connector / Action / Rule 通过 Ignite cache listener 热同步到运行时，按依赖顺序替换并排空旧 runtime
- 通用动作 retry 配置不支持，新建/修改 `retry` 返回 HTTP 400（历史值兼容保留）

### Dashboard 与管理 API

- Dashboard 静态入口：`/dashboard/`
- 登录与 JWT 认证：`/api/auth`（issuer/audience/过期时间/算法限制）
- 首次管理员引导：`/api/bootstrap/admin`
- 设备管理、用户管理、Publish/Subscribe ACL、集群节点、指标、规则、连接器、动作 API
- JWT 角色/RBAC、管理 API 限流（429 / Retry-After）和 `1 MiB` 请求体限制
- Connector `/test` 受 SSRF 防护策略与白名单限制
- Connector / Action 配置返回时对 password、token、secret、credential、api key、authorization/bearer、JSON headers 等敏感字段脱敏
- 健康检查：独立 loopback 端口 `/health`、`/ready`，以及 `/api/health/details`

### 连接器

生产者连接器：

- MySQL
- PostgreSQL
- Kafka Producer
- Redis
- HTTP
- MQTT Forward
- CoAP
- RocketMQ
- RabbitMQ
- Pulsar
- NATS
- InfluxDB2
- MongoDB
- Elasticsearch
- Prometheus

消费者连接器：

- Kafka Consumer
- RabbitMQ Consumer
- Pulsar Consumer
- NATS Consumer
- RocketMQ Consumer

外部输入连接器已通过真实中间件 E2E 覆盖 Kafka、NATS、RabbitMQ、Pulsar、RocketMQ；输出连接器已覆盖 Kafka、MySQL、PostgreSQL、Redis 及 MQTT 转换重发等规则闭环。

## 技术栈

| 类别 | 技术 |
| --- | --- |
| Language | Kotlin, JVM 21 |
| Runtime | Vert.x 5.2.1, Vert.x Coroutines |
| MQTT | Vert.x MQTT |
| Cluster / Storage | Apache Ignite 2.18.0（Standalone 或 Vert.x Ignite 集群） |
| Rule Engine | Apache Calcite via Ignite SQL, AviatorScript, JSQLParser |
| Integration | Apache Camel 4.16.0 |
| Metrics | Micrometer, Prometheus registry |
| Tracing | OpenTelemetry |
| Logging | SLF4J / Logback |
| Build | Gradle Kotlin DSL, ShadowJar, GraalVM Native Image（可选） |
| Test | JUnit 5, Vert.x JUnit5, MockK, Testcontainers |

## 项目结构

```text
.
├── config/                         # 外层权威配置，非 Docker 部署优先修改这里
├── docker/                         # Docker compose 与节点外挂配置
│   ├── docker-compose.yml
│   ├── node1/config/
│   ├── node2/config/
│   └── node3/config/
├── docs/                           # 公开文档（配置、部署、Native Image、运维）
├── k8s/                            # Kubernetes 相关文件
├── scripts/                        # 辅助脚本
├── src/main/kotlin/com/wind/taiyi/
│   ├── Application.kt              # 应用入口
│   ├── auth/                       # 认证逻辑
│   ├── chain/                      # MQTT 处理责任链
│   ├── codec/                      # EventBus / MQTT 消息编解码
│   ├── common/                     # 客户端、订阅树、常量等公共组件
│   ├── config/                     # 配置模型、加载、合并、校验
│   ├── exception/                  # 统一异常和 API 错误响应
│   ├── health/                     # 健康检查服务
│   ├── observability/              # Metrics / tracing 初始化
│   ├── storage/                    # 存储接口
│   │   └── ignite/                 # Ignite 存储实现
│   ├── utils/                      # 工具类
│   └── verticles/
│       ├── api/                    # REST API 与 Dashboard 静态资源
│       ├── maintain/               # 会话维护
│       ├── remote/                 # full 模式远程分发
│       ├── ruleengine/             # 规则引擎、连接器、动作
│       ├── sharding/               # sharding 集群订阅分片
│       └── transport/              # MQTT 接入
├── src/main/resources/
│   ├── dashboard/                  # Dashboard 前端静态资源
│   └── config/                     # jar 内最小兜底配置
└── src/test/kotlin/                # 单元、集成、E2E 测试
```

## 环境要求

- JDK 21
- Gradle Wrapper，使用仓库内 `gradlew.bat` / `gradlew`
- 可选：GraalVM Community（含 `native-image`）与 C/C++ 构建工具，用于 native executable
- Docker Desktop，可选，用于三节点集群和 E2E
- Windows PowerShell 或 Bash
- 可选 MQTT 客户端，例如 MQTTX、mosquitto、paho 示例程序

## 快速开始

### 1. 编译

Windows:

```powershell
.\gradlew.bat compileKotlin --console=plain
```

Linux / macOS:

```bash
./gradlew compileKotlin --console=plain
```

### 2. 运行单元测试

```powershell
.\gradlew.bat test --console=plain
```

`test` 默认排除 `@Tag("e2e")` 的 E2E 测试。

### 3. 构建 fat jar

```powershell
.\gradlew.bat shadowJar --console=plain
```

输出文件通常位于：

```text
build/libs/taiyi-1.0.0-SNAPSHOT-all.jar
```

### 4. GraalVM Native Image 编译与打包

详见 [Native Image 文档](docs/zh/native-image.md)。

### 5. 本地运行

以下示例显式选择 `development`，读取外层 `config/` 中的开发配置：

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

常用访问地址：

- MQTT TCP：`localhost:1883`
- MQTT WebSocket：`ws://localhost:8883/mqtt`
- REST API：`http://localhost:8081`
- Dashboard：`http://localhost:8081/dashboard/`

默认 `config/security.yaml` 中包含开发用户：

- `admin / admin123`
- `client / client123`

这些明文入口和示例凭据仅适用于显式开发模式。生产及自定义 profile 的安全要求见下文。

## 配置说明

详见 [配置说明](docs/zh/configuration.md)。

## 部署

详见 [部署指南](docs/zh/deployment.md)。

## Dashboard 与 REST API

详见 [Dashboard 与 REST API](docs/zh/api.md)。

## 规则引擎

详见 [规则引擎](docs/zh/rule-engine.md)。

## 运维与验证

详见 [运维与验证](docs/zh/operations.md)。

## 已知限制

- Dashboard 对敏感配置字段（含 `authorization`/`bearer` 及 JSON `headers` 内嵌敏感头字段）脱敏；更新时掩码保留原密钥，显式新值按正常配置更新。
- AviatorScript 规则引擎已启用沙箱（禁用 `new`/模块导入/静态反射、空类白名单、`MAX_LOOP_COUNT=10,000`、64 KiB 脚本长度上限及 LRU 缓存）；若开放多租户不可信脚本仍建议结合独立租户资源配额。
- 当前 API 认证后仍偏全局管理模型，尚未实现 tenant/resource owner 隔离。
- Connector `/test` 接口已受管理 API 节点级限流及 `api.connectorTestPolicy` SSRF 防护（云元数据始终拦截、生产默认阻断回环/私网、支持主机名/通配域名/CIDR 白名单）。
- 集群和存储仅支持 Ignite；其他 provider 在配置校验时被拒绝。
- 通用 Action retry 配置未实现：新建/修改 `retry` 返回 HTTP 400，历史值兼容保留。
- Vert.x 5.2.1/5.2.5 `EventBusOptions` 无组帧前接收上限；Taiyi 已实现发送侧 32 MiB 总外层帧预算并预留 8 KiB envelope，接收端预分配硬上限仍为上游残余项，部署时应将 EventBus 监听端口限制在可信网络并限制 JVM/直接内存。
- 完整 Ignite discovery/communication 传输层网络分区恢复仍需隔离网络环境验证；已验证分区分支为 EventBus TCP 双向断链。
- GraalVM Native Image 已验证单机 MQTT 3.1.1/5 冒烟（17/17）、`SCRIPT` 规则 + HTTP Connector 转发、双节点 `sharding` 集群 MQTT 冒烟（9/9）及 QoS1/QoS2 性能采样；Native 运行时使用 Ignite Indexing/H2 SQL 引擎和 AviatorScript 解释器模式。`SQL` 条件规则因 Calcite/Janino 运行时编译尚不支持，其他 Connector、故障恢复、长期运行和更复杂集群场景尚未验证；需要使用 `SQL` 规则、完整 Connector 或生产集群时仍建议使用 JVM fat jar。
- 生产环境必须修改默认用户、JWT secret、CORS、ACL 和 Ignite discovery 配置。

## 社区与文档

- [贡献指南](CONTRIBUTING.md)
- [安全策略](SECURITY.md)
- [行为准则](CODE_OF_CONDUCT.md)
- [变更日志](CHANGELOG.md)
- [配置说明](docs/zh/configuration.md)
- [部署指南（Docker / Kubernetes）](docs/zh/deployment.md)
- [Dashboard 与 REST API](docs/zh/api.md)
- [规则引擎](docs/zh/rule-engine.md)
- [GraalVM Native Image](docs/zh/native-image.md)
- [运维与验证](docs/zh/operations.md)

## 许可证

本项目采用 [Apache License 2.0](LICENSE) 开源。第三方组件的许可证归各自项目所有。
