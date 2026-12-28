package com.wind.taiyi.e2e

import io.vertx.core.eventbus.EventBus
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait

/**
 * EventBus CRUD 辅助方法
 *
 * 封装规则引擎所有CRUD操作为挂起函数，简化测试代码。
 * 所有方法使用eventBus.request()（request-reply模式）。
 */
object RuleEngineSetupHelper {

    // ==================== Connector CRUD ====================

    suspend fun createKafkaProducerConnector(
        eventBus: EventBus,
        id: String,
        brokers: String,
        topic: String,
        propertiesRef: String
    ): JsonObject {
        val body = JsonObject().apply {
            put("id", id)
            put("name", "E2E Kafka Producer $id")
            put("type", "KAFKA_PRODUCER")
            put("configParams", JsonObject().apply {
                put("brokers", brokers)
                put("topic", topic)
                put("propertiesRef", propertiesRef)
            })
        }
        return eventBus.request<JsonObject>("rule.engine.connector.create", body).coAwait().body()
    }

    suspend fun createMysqlConnector(
        eventBus: EventBus,
        id: String,
        url: String,
        dataSourceRef: String,
        sql: String,
        username: String,
        password: String
    ): JsonObject {
        val body = JsonObject().apply {
            put("id", id)
            put("name", "E2E MySQL $id")
            put("type", "MYSQL")
            put("configParams", JsonObject().apply {
                put("url", url)
                put("dataSourceRef", dataSourceRef)
                put("sql", sql)
                put("username", username)
                put("password", password)
            })
        }
        return eventBus.request<JsonObject>("rule.engine.connector.create", body).coAwait().body()
    }

    /**
     * 创建 Redis 连接器
     *
     * @param command Redis 命令（SET/HSET/RPUSH/SADD 等）
     * @param key 目标 key
     * @param field hash 命令的 field
     */
    suspend fun createRedisConnector(
        eventBus: EventBus,
        id: String,
        redisRef: String,
        host: String,
        port: Int,
        command: String,
        key: String,
        field: String? = null,
        password: String? = null,
        database: Int? = null
    ): JsonObject {
        val body = JsonObject().apply {
            put("id", id)
            put("name", "E2E Redis $id")
            put("type", "REDIS")
            put("configParams", JsonObject().apply {
                put("redisRef", redisRef)
                put("host", host)
                put("port", port)
                put("command", command)
                put("key", key)
                field?.let { put("field", it) }
                password?.let { put("password", it) }
                database?.let { put("database", it) }
            })
        }
        return eventBus.request<JsonObject>("rule.engine.connector.create", body).coAwait().body()
    }

    /**
     * 创建 PostgreSQL 连接器
     */
    suspend fun createPostgresConnector(
        eventBus: EventBus,
        id: String,
        url: String,
        dataSourceRef: String,
        sql: String,
        username: String,
        password: String
    ): JsonObject {
        val body = JsonObject().apply {
            put("id", id)
            put("name", "E2E PostgreSQL $id")
            put("type", "POSTGRESQL")
            put("configParams", JsonObject().apply {
                put("url", url)
                put("dataSourceRef", dataSourceRef)
                put("sql", sql)
                put("username", username)
                put("password", password)
            })
        }
        return eventBus.request<JsonObject>("rule.engine.connector.create", body).coAwait().body()
    }

    suspend fun createHttpConnector(
        eventBus: EventBus,
        id: String,
        url: String
    ): JsonObject {
        val body = JsonObject().apply {
            put("id", id)
            put("name", "E2E HTTP $id")
            put("type", "HTTP")
            put("configParams", JsonObject().apply {
                put("url", url)
                put("method", "POST")
            })
        }
        return eventBus.request<JsonObject>("rule.engine.connector.create", body).coAwait().body()
    }

    suspend fun deleteConnector(eventBus: EventBus, connectorId: String): JsonObject {
        val body = JsonObject().put("connectorId", connectorId)
        return eventBus.request<JsonObject>("rule.engine.connector.delete", body).coAwait().body()
    }

    suspend fun testConnector(eventBus: EventBus, connectorId: String): JsonObject {
        val body = JsonObject().put("connectorId", connectorId)
        return eventBus.request<JsonObject>("rule.engine.connector.test", body).coAwait().body()
    }

    // ==================== Action CRUD ====================

    suspend fun createForwardAction(
        eventBus: EventBus,
        id: String,
        name: String,
        connectorId: String
    ): JsonObject {
        val body = JsonObject().apply {
            put("id", id)
            put("name", name)
            put("type", "MESSAGE_FORWARD")
            put("connectorId", connectorId)
            put("actionParams", JsonObject())
            put("executionMode", "SEQUENTIAL")
            put("enabled", true)
        }
        return eventBus.request<JsonObject>("rule.engine.action.create", body).coAwait().body()
    }

    suspend fun createTransformAction(
        eventBus: EventBus,
        id: String,
        name: String,
        connectorId: String,
        target: String,
        eventBusAddress: String = "message.transform"
    ): JsonObject {
        val body = JsonObject().apply {
            put("id", id)
            put("name", name)
            put("type", "MESSAGE_TRANSFORM")
            put("connectorId", connectorId)
            put("actionParams", JsonObject().apply {
                put("target", target)
                put("event_bus_address", eventBusAddress)
            })
            put("executionMode", "SEQUENTIAL")
            put("enabled", true)
        }
        return eventBus.request<JsonObject>("rule.engine.action.create", body).coAwait().body()
    }

    suspend fun deleteAction(eventBus: EventBus, actionId: String): JsonObject {
        val body = JsonObject().put("actionId", actionId)
        return eventBus.request<JsonObject>("rule.engine.action.delete", body).coAwait().body()
    }

    suspend fun listActions(eventBus: EventBus): JsonObject {
        return eventBus.request<JsonObject>("rule.engine.action.list", JsonObject()).coAwait().body()
    }

    // ==================== Rule CRUD ====================

    suspend fun createSqlRule(
        eventBus: EventBus,
        ruleId: String,
        name: String,
        script: String,
        actionIds: List<String>,
        topicFilter: String = "#",
        eventType: String = "MESSAGE_PUBLISH",
        priority: Int = 0
    ): JsonObject {
        val body = JsonObject().apply {
            put("ruleId", ruleId)
            put("name", name)
            put("script", script)
            put("actionIds", JsonArray(actionIds))
            put("topicFilter", topicFilter)
            put("eventType", eventType)
            put("conditionType", "SQL")
            put("enabled", true)
            put("priority", priority)
        }
        return eventBus.request<JsonObject>("rule.engine.rule.create", body).coAwait().body()
    }

    suspend fun updateRule(
        eventBus: EventBus,
        ruleId: String,
        rule: JsonObject
    ): JsonObject {
        val body = JsonObject().apply {
            put("ruleId", ruleId)
            put("rule", rule)
        }
        return eventBus.request<JsonObject>("rule.engine.rule.update", body).coAwait().body()
    }

    suspend fun deleteRule(eventBus: EventBus, ruleId: String): JsonObject {
        val body = JsonObject().put("ruleId", ruleId)
        return eventBus.request<JsonObject>("rule.engine.rule.delete", body).coAwait().body()
    }

    suspend fun getRule(eventBus: EventBus, ruleId: String): JsonObject {
        val body = JsonObject().put("ruleId", ruleId)
        return eventBus.request<JsonObject>("rule.engine.rule.get", body).coAwait().body()
    }

    suspend fun listRules(eventBus: EventBus): JsonObject {
        return eventBus.request<JsonObject>("rule.engine.rule.list", JsonObject()).coAwait().body()
    }

    suspend fun enableRule(eventBus: EventBus, ruleId: String): JsonObject {
        val body = JsonObject().put("ruleId", ruleId)
        return eventBus.request<JsonObject>("rule.engine.rule.enable", body).coAwait().body()
    }

    suspend fun disableRule(eventBus: EventBus, ruleId: String): JsonObject {
        val body = JsonObject().put("ruleId", ruleId)
        return eventBus.request<JsonObject>("rule.engine.rule.disable", body).coAwait().body()
    }

    // ==================== 完整场景Setup ====================

    /**
     * 创建Kafka转发完整链路：Connector → Action → Rule
     */
    suspend fun setupKafkaForwardPipeline(
        eventBus: EventBus,
        connectorId: String = "e2e-kafka-connector",
        actionId: String = "e2e-kafka-action",
        ruleId: String = "e2e-kafka-rule",
        kafkaTopic: String,
        topicFilter: String,
        script: String
    ) {
        createKafkaProducerConnector(
            eventBus, connectorId,
            E2eTestConfig.kafkaBrokers, kafkaTopic, "kafkaE2eProps"
        )
        createForwardAction(eventBus, actionId, "E2E Kafka Forward", connectorId)
        createSqlRule(
            eventBus, ruleId, "E2E Kafka Rule",
            script, listOf(actionId), topicFilter
        )
    }

    /**
     * 创建MySQL转发完整链路：Connector → Action → Rule
     */
    suspend fun setupMysqlForwardPipeline(
        eventBus: EventBus,
        connectorId: String = "e2e-mysql-connector",
        actionId: String = "e2e-mysql-action",
        ruleId: String = "e2e-mysql-rule",
        sql: String,
        topicFilter: String,
        script: String
    ) {
        createMysqlConnector(
            eventBus, connectorId,
            E2eTestConfig.mysqlUrl, "mysqlE2eDs", sql,
            E2eTestConfig.mysqlUsername, E2eTestConfig.mysqlPassword
        )
        createForwardAction(eventBus, actionId, "E2E MySQL Forward", connectorId)
        createSqlRule(
            eventBus, ruleId, "E2E MySQL Rule",
            script, listOf(actionId), topicFilter
        )
    }

    /**
     * 创建Redis转发完整链路：Connector → Action → Rule
     */
    suspend fun setupRedisForwardPipeline(
        eventBus: EventBus,
        connectorId: String = "e2e-redis-connector",
        actionId: String = "e2e-redis-action",
        ruleId: String = "e2e-redis-rule",
        command: String,
        key: String,
        field: String? = null,
        topicFilter: String,
        script: String
    ) {
        createRedisConnector(
            eventBus, connectorId, "redisE2eTemplate",
            E2eTestConfig.redisHost, E2eTestConfig.redisPort,
            command, key, field,
            E2eTestConfig.redisPassword, E2eTestConfig.redisDatabase
        )
        createForwardAction(eventBus, actionId, "E2E Redis Forward", connectorId)
        createSqlRule(
            eventBus, ruleId, "E2E Redis Rule",
            script, listOf(actionId), topicFilter
        )
    }

    /**
     * 创建PostgreSQL转发完整链路：Connector → Action → Rule
     */
    suspend fun setupPostgresForwardPipeline(
        eventBus: EventBus,
        connectorId: String = "e2e-postgres-connector",
        actionId: String = "e2e-postgres-action",
        ruleId: String = "e2e-postgres-rule",
        sql: String,
        topicFilter: String,
        script: String
    ) {
        createPostgresConnector(
            eventBus, connectorId,
            E2eTestConfig.postgresUrl, "postgresE2eDs", sql,
            E2eTestConfig.postgresUsername, E2eTestConfig.postgresPassword
        )
        createForwardAction(eventBus, actionId, "E2E PostgreSQL Forward", connectorId)
        createSqlRule(
            eventBus, ruleId, "E2E PostgreSQL Rule",
            script, listOf(actionId), topicFilter
        )
    }

    /**
     * 清理完整链路：Rule → Action → Connector
     */
    suspend fun cleanupPipeline(
        eventBus: EventBus,
        ruleId: String,
        actionId: String,
        connectorId: String
    ) {
        runCatching { deleteRule(eventBus, ruleId) }
        runCatching { deleteAction(eventBus, actionId) }
        runCatching { deleteConnector(eventBus, connectorId) }
    }
}
