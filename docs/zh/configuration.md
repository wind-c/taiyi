# 配置说明

[← Back to README](../../README.md) · [English](../en/configuration.md)

配置加载入口：

```text
System property: -Dconfig.dir=<path>
Default: config
```

通过 JVM 系统属性 `-Denvironment=<profile>` 选择 profile，加载对应的 `<config.dir>/<profile>/` 覆盖配置。环境变量 `ENVIRONMENT` 和 metrics 中的 `environment` 标签不控制 profile 或安全策略。

| `environment` 属性 | 配置目录中的 profile 名称 | 安全策略 |
| --- | --- | --- |
| 未设置 | `production` | 严格校验 |
| `development`（允许两侧空白及大小写变体） | `development` | 显式允许开发配置 |
| `production`（允许两侧空白及大小写变体） | `production` | 严格校验 |
| 其他非空白名称，如 `staging`、`loader-test` | 保留原字符串，不裁剪或转换大小写 | 严格校验 |
| 空字符串或全空白 | 不加载 | 报 `environment` 配置错误 |

严格 profile 要求 `mqtt.allowAnonymous=false`、`mqtt.checkAuthorization=true`，并同时开启 `mqtt.tcp.ssl.enabled`、`mqtt.websocket.ssl.enabled` 和 `api.ssl.enabled`，配置有效的 TLS 材料。`security.authorization.enabled` 不能替代实际的 MQTT ACL 开关 `mqtt.checkAuthorization`。JWT secret 至少 32 个字符，密钥及配置的 memory seed 用户密码必须显式提供，不能使用空值、未解析占位符或仓库示例值；已有存储用户不要求额外配置 seed 用户。

外部 `config/api.yaml` 的 JWT secret 当前是字面量，单独设置 `JWT_SECRET` 不会覆盖它。使用环境注入时，须将所选配置中的 `api.jwt.secret` 改为 `${JWT_SECRET}`，或在对应 profile 的 `api.yaml` 中显式覆盖。仓库中的开发模板未满足严格要求时，默认启动会拒绝配置；应补齐安全配置，或为本地开发显式选择 `development`。

配置分层：

- `config/`：外层权威配置。非 Docker 部署时优先修改这里。
- `docker/nodeX/config/`：Docker 三节点部署的节点级外挂配置。
- `src/main/resources/config/`：打入 jar 的最小兜底配置，不应作为日常运维主配置。

主要配置文件：

| 文件 | 说明 |
| --- | --- |
| `config/vertx.yaml` | Vert.x、EventBus、集群模式、sharding 参数 |
| `config/verticles.yaml` | Verticle 实例数、worker pool、threading model |
| `config/mqtt.yaml` | MQTT TCP / WebSocket 接入参数 |
| `config/api.yaml` | REST API、JWT、CORS、HTTP rate limit、节点公布地址 |
| `config/security.yaml` | 认证用户和 ACL 授权规则 |
| `config/limits.yaml` | 全集群共享的 retained 条数/字节与 ACL、规则、动作、连接器条目配额 |
| `config/ignite_cluster.yaml` | 集群模式 Ignite 配置 |
| `config/ignite_standalone.yaml` | 单机模式 Ignite 配置 |
| `config/metrics.yaml` | Metrics registry、exporter、tags |
| `config/tracing.yaml` | OpenTelemetry tracing |
| `config/integrations.yaml` | Kafka、Redis、database 等集成默认参数 |
| `config/logging.yaml` | 日志级别和格式 |

`config/limits.yaml` 中的 `storageLimits` 对所有节点生效，所有节点必须配置完全一致。首次启用配额或修改限额前必须停止整个集群；启动时如存量条目/字节超过新上限或集群中仍有其他节点，会拒绝启动。受配额约束的 `PUBLISH_ACL`、`SUBSCRIBE_ACL`、`RULES`、`ACTION_CONFIGS`、`CONNECTOR_CONFIGS` 与 `RETAINED_MESSAGES` 使用事务性 FULL_SYNC 缓存，旧的 ATOMIC 缓存会被明确拒绝，需要空目录重建或先完成显式迁移。超限写入不会部分提交：HTTP API 返回 `507`（`STORAGE_QUOTA_EXCEEDED`），MQTT retained 发布沿现有 retained 失败路径拒绝。配额拒绝次数通过低基数指标 `taiyi.storage.quota.rejected{resource=...}` 暴露。

部署多节点时至少需要调整：

- `vertx.cluster.nodeId`
- `vertx.eventBus.port`
- `vertx.eventBus.clusterPublicHost`
- `vertx.eventBus.clusterPublicPort`
- `igniteCluster.instanceName`
- `igniteCluster.discoverySpi.ipAddresses`
- `api.port`
- MQTT 暴露端口
- `api.jwt.secret`
- `limits.yaml`（所有节点保持一致）

可在每个节点的 `config/api.yaml` 顶层配置 `advertisedEndpoints`，填写客户端可达的 `host`、`mqttTcpPort`、`mqttWsPort` 和 `apiPort`。省略的端口使用该节点的监听端口。省略主机名时依次使用具体的 EventBus 公布地址、MQTT TCP 监听地址和 EventBus 监听地址。容器端口映射或代理部署应填写客户端从外部访问时使用的地址。公布信息随节点启动更新，缺少公布信息的远端成员只显示节点身份和状态。

集群发布编解码器总外层帧预算为 32 MiB（含 MQTT 负载、属性、路由信息和持久发布数据；codec body 预留 8 KiB Vert.x EventBus envelope 余量）。每条集群发布消息最多携带 100,000 个订阅者 ID、100,000 条会话所有权记录和 100,000 个 MQTT 属性。部署中的 MQTT 接入限制由 `mqtt.maxMessageSize` 配置。

发送侧在编码前拒绝超限发布并保留调用方缓冲，解码拒绝超过 32 MiB 的外层 buffer。Vert.x 5.2.1/5.2.5 的 `EventBusOptions` 仍缺少组帧前接收上限，`InboundConnection` 会先按 4 字节长度分配再交给 codec 校验，因此接收端预分配硬上限是已知上游残余项；部署时应将 EventBus 监听端口限制在可信的 Broker 网络内，并限制 JVM/直接内存。`vertx.eventBus.receiveBufferSize` 仅调整 TCP 接收缓冲区。

Ignite 入群时检查各节点公布的 session schema 和 `SessionHeader` 序列化版本。两项都匹配时允许入群。从早期制品首次升级到带该检查的版本时，先停止全部旧 Broker，再启动新版 Broker。
