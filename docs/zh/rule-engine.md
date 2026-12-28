# 规则引擎

[← Back to README](../../README.md) · [English](../en/rule-engine.md)

## 数据模型

Rule：

- `ruleId`
- `name`
- `script`
- `topicFilter`
- `eventType`
- `conditionType`
- `actionIds`
- `enabled`
- `priority`

Connector：

- `id`
- `name`
- `type`
- `config`

Action：

- `id`
- `name`
- `type`
- `connectorId`
- `config`
- `retrySupported`
- `retry`（供旧客户端读取的历史配置）
- `executionMode`
- `enabled`

动作详情和列表返回 `retrySupported: false`。新建动作时省略 `retry` 或传入 `null`。更新动作时也可原样回传当前的 `retry` 来保留历史值。新增或修改重试配置会返回 HTTP 400。

## SQL 规则示例

```json
{
  "name": "High Temperature Alert",
  "script": "SELECT * FROM \"sensor/temp\" WHERE temperature > 80",
  "topicFilter": "sensor/temp",
  "eventType": "MESSAGE_PUBLISH",
  "conditionType": "SQL",
  "actionIds": ["action-http-forward"],
  "enabled": true,
  "priority": 100
}
```

## Script 规则示例

```json
{
  "name": "Any Message",
  "script": "true",
  "topicFilter": "#",
  "eventType": "MESSAGE_PUBLISH",
  "conditionType": "SCRIPT",
  "actionIds": ["action-log-or-forward"],
  "enabled": true,
  "priority": 1
}
```

## HTTP Connector 示例

```json
{
  "name": "HTTP Sink",
  "type": "HTTP",
  "config": {
    "url": "http://127.0.0.1:19091/ingest",
    "method": "POST",
    "contentType": "application/json",
    "apiToken": "replace-me"
  }
}
```

API 返回该配置时，`apiToken` 会被脱敏为 `******`。
