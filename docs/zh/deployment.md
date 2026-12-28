# 部署指南：Docker 与 Kubernetes

[← Back to README](../../README.md) · [English](../en/deployment.md)

## Docker 三节点 sharding 集群

`docker/docker-compose.yml` 定义了 3 个 Taiyi 测试节点，并在各节点显式选择 `development`，保留以下明文测试入口。Docker 镜像本身仍默认使用严格的 `production` 策略。

镜像统一由仓库根目录的 `Dockerfile` 构建，默认执行严格的 `production` 校验；开发示例须显式选择 `development`。镜像健康探针在容器内访问 `http://127.0.0.1:8082/ready`，独立健康监听的默认路径为 `/health` 和 `/ready`，与业务 API 的 HTTPS 配置分离。健康端口只监听 loopback，不应发布到宿主机或 Service。

| 节点 | MQTT TCP | MQTT WebSocket | API / Dashboard |
| --- | --- | --- | --- |
| taiyi-node-1 | `18831` | `8883` | `18081` |
| taiyi-node-2 | `18832` | `8884` | `18082` |
| taiyi-node-3 | `18833` | `8885` | `18083` |

### 构建镜像

```powershell
.\gradlew.bat shadowJar --console=plain
docker build -f Dockerfile -t taiyi-mqtt-broker:local .
```

### 启动集群

```powershell
cd docker
docker compose up -d
docker compose ps
```

### 查看日志

```powershell
docker logs --tail 120 taiyi-node-1
docker logs --tail 120 taiyi-node-2
docker logs --tail 120 taiyi-node-3
```

### 停止集群

```powershell
cd docker
docker compose down
```

### 手动 MQTT 验证建议

使用 MQTTX 或 mosquitto：

1. 客户端 A 连接 `localhost:18831`，订阅 `sensor/room1/temp`。
2. 客户端 B 连接 `localhost:18832`，向 `sensor/room1/temp` 发布消息。
3. 验证客户端 A 收到跨节点投递消息。
4. 客户端 C 连接 `localhost:18833`，订阅不同主题，重复发布验证。
5. 重启 `taiyi-node-3` 后继续跨节点收发。
6. 停止 `taiyi-node-3` 后观察 node1/node2 日志，确认拓扑变化不影响剩余节点投递。

## Kubernetes 部署前提

`k8s/configmap.yaml` 按实际配置文件名投影到 `/app/config`，镜像默认执行严格的 production 校验。部署前须准备受保护的密钥文件，并先创建 namespace；以下 Bash 示例中的目录应替换为实际路径，密码和 JWT 文件须为无 BOM、无换行的 UTF-8 文本：

```bash
kubectl apply -f k8s/namespace.yaml
secret_dir=/protected/taiyi
kubectl -n taiyi-mqtt create secret generic taiyi-secrets \
  --from-file=jwt-secret="$secret_dir/jwt-secret" \
  --from-file=keystore-password="$secret_dir/keystore-password" \
  --from-file=truststore-password="$secret_dir/truststore-password" \
  --from-file=broker.p12="$secret_dir/broker.p12" \
  --from-file=truststore.p12="$secret_dir/truststore.p12"
kubectl -n taiyi-mqtt create secret tls taiyi-ingress-tls \
  --cert="$secret_dir/frontend/tls.crt" --key="$secret_dir/frontend/tls.key"
kubectl -n taiyi-mqtt create secret generic taiyi-upstream-ca \
  --from-file=ca.crt="$secret_dir/ca.crt"
```

前端证书须覆盖 `taiyi-mqtt.local`；broker 证书须覆盖上游 SNI `taiyi-mqtt-service.taiyi-mqtt.svc.cluster.local`，`taiyi-upstream-ca` 提供签发该证书的 CA。证书文件以只读 Secret 挂载，密码通过 Secret key reference 注入；部署脚本只检查非空 key 名称，不输出内容或生成生产密钥。

Ingress 使用标准 Kubernetes Ingress 与受维护的 MIT 许可 Traefik，保留 `/api`、`/mqtt` 原路径，验证 HTTPS 上游的 CA 和主机名；metrics 使用独立内部 Service。[ingress-nginx 官方退役公告](https://kubernetes.io/blog/2025/11/11/ingress-nginx-retirement/)说明其于 2026 年 3 月停止维护；配置依据见 [Traefik 3.7.17 Kubernetes Ingress 文档](https://github.com/traefik/traefik/blob/v3.7.17/docs/content/reference/routing-configuration/kubernetes/ingress.md#L320)。先安装官方 chart `42.3.0`（Traefik `3.7.17`），再部署本次源码构建的新镜像：

```bash
helm upgrade --install taiyi-traefik traefik \
  --repo https://traefik.github.io/charts --version 42.3.0 \
  --namespace taiyi-ingress --create-namespace -f k8s/traefik-values.yaml
image_reference=registry.example.com/taiyi:new-build-tag
bash k8s/deploy.sh "$image_reference"
```

镜像须可由目标集群拉取，或预先导入测试集群。脚本沿用调用者的 KUBECONFIG/context，等待 broker rollout；DNS、前端 TLS、上游信任与实际 HTTP/WebSocket 路由仍须单独验证。示例的 JVM heap 上限 512 MiB、Ignite offheap 上限 512 MiB 和 Pod 资源限制仅供部署起点，生产容量仍待校准；当前 Ignite 配置关闭持久化，进程重启恢复须另行验收。本节不代表真实 Kubernetes 运行验收已通过。
