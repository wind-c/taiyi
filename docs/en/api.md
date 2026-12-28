# Dashboard and REST API

[← Back to README](../../README.en.md) · [简体中文](../zh/api.md)

Dashboard:

```text
http://localhost:<api-port>/dashboard/
```

Public APIs:

| Method | Path | Description |
| --- | --- | --- |
| `POST` | `/api/bootstrap/admin` | Bootstrap the first admin |
| `POST` | `/api/auth` | Login and obtain JWT |

JWT-protected API groups:

| Prefix | Description |
| --- | --- |
| `/api/cluster/nodes` | Cluster node metadata |
| `/api/user/:clientId/status` | Client status |
| `/api/user/:clientId/kick` | Kick an MQTT client |
| `/api/devices/*` | Device views |
| `/api/auth/*` | User management |
| `/api/acl/*` | Publish / Subscribe ACLs |
| `/api/metrics/*` | Dashboard metrics |
| `/api/connectors/*` | Connector CRUD and connection testing |
| `/api/actions/*` | Action CRUD |
| `/api/rules/*` | Rule CRUD, enable, disable |

Login example:

```bash
curl -X POST http://localhost:8081/api/auth \
  -H "Content-Type: application/json" \
  -d '{"username":"admin","password":"admin123"}'
```
