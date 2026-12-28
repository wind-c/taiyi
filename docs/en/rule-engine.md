# Rule Engine

[← Back to README](../../README.en.md) · [简体中文](../zh/rule-engine.md)

## Models

Rule:

- `ruleId`
- `name`
- `script`
- `topicFilter`
- `eventType`
- `conditionType`
- `actionIds`
- `enabled`
- `priority`

Connector:

- `id`
- `name`
- `type`
- `config`

Action:

- `id`
- `name`
- `type`
- `connectorId`
- `config`
- `retry`
- `executionMode`
- `enabled`

## SQL Rule Example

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

## Script Rule Example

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

## HTTP Connector Example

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

When read back through the API, `apiToken` is masked as `******`.
