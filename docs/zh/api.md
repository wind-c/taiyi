# Dashboard 与 REST API

[← Back to README](../../README.md) · [English](../en/api.md)

Dashboard：

```text
http://localhost:<api-port>/dashboard/
```

公共 API：

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/api/bootstrap/admin` | 首次创建管理员 |
| `POST` | `/api/auth` | 登录并获取 JWT |

JWT 保护的 API：

| 前缀 | 说明 |
| --- | --- |
| `/api/cluster/nodes` | 当前节点和集群节点信息 |
| `/api/user/:clientId/status` | 客户端状态 |
| `/api/user/:clientId/kick` | 踢下线客户端 |
| `/api/devices/*` | 设备视图 |
| `/api/auth/*` | 用户管理 |
| `/api/acl/*` | Publish / Subscribe ACL |
| `/api/metrics/*` | Dashboard 指标 |
| `/api/connectors/*` | Connector CRUD 和连接测试 |
| `/api/actions/*` | Action CRUD |
| `/api/rules/*` | Rule CRUD、启用、禁用 |

启用 Prometheus 后，`/metrics` 暴露 `taiyi_cluster_qos1_distribution_failures_total`。指标在发布 Broker 等待普通 QoS 1 集群确认失败时增加一次。`reason="timeout"` 表示事件总线超时，`reason="rejected"` 表示分发拒绝，`reason="error"` 表示其他错误。原因以发布入口收到的结果为准。部分下游失败会通过现有确认链汇总为分发拒绝。

登录示例：

```bash
curl -X POST http://localhost:8081/api/auth \
  -H "Content-Type: application/json" \
  -d '{"username":"admin","password":"admin123"}'
```
