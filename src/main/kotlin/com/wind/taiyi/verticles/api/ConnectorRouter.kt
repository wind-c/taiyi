package com.wind.taiyi.verticles.api

import com.wind.taiyi.exception.StorageQuotaExceededException
import com.wind.taiyi.exception.rethrowIfCancelledOrOverloaded
import com.wind.taiyi.Application
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.verticles.api.handler.JsonResponse
import com.wind.taiyi.verticles.ruleengine.BaseConfig
import com.wind.taiyi.verticles.ruleengine.ConnectorFactory
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import io.vertx.core.Vertx
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.Router
import io.vertx.ext.web.RoutingContext
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.coroutineRouter
import kotlinx.coroutines.CoroutineScope
import org.slf4j.LoggerFactory
import java.util.UUID

/**
 * Connector management API router
 * Provides CRUD operations for data source connectors
 */
object ConnectorRouter {
    private val logger = LoggerFactory.getLogger(ConnectorRouter::class.java)

    private val supportedTypes = ConnectorType.entries

    fun create(vertx: Vertx, scope: CoroutineScope): Router {
        val router = Router.router(vertx)
        scope.coroutineRouter {
            // GET /types - List supported connector types
            router.get("/types").coHandler { ctx -> handleListTypes(ctx) }

            // GET / - List all connectors
            router.get("/").coHandler { ctx -> handleListConnectors(ctx) }

            // POST / - Create a new connector
            router.post("/").coHandler { ctx -> handleCreateConnector(ctx, vertx) }

            // GET /:id - Get connector details
            router.get("/:id").coHandler { ctx -> handleGetConnector(ctx) }

            // PUT /:id - Update connector
            router.put("/:id").coHandler { ctx -> handleUpdateConnector(ctx, vertx) }

            // DELETE /:id - Delete connector
            router.delete("/:id").coHandler { ctx -> handleDeleteConnector(ctx) }

            // POST /:id/test - Test connector connection
            router.post("/:id/test").coHandler { ctx -> handleTestConnector(ctx, vertx) }
        }
        return router
    }

    private suspend fun handleListTypes(ctx: RoutingContext) {
        val types = JsonArray(supportedTypes.map { type ->
            JsonObject()
                .put("value", type.name)
                .put("label", getTypeLabel(type))
        })

        ctx.response()
            .putHeader("content-type", "application/json")
            .end(JsonResponse.success(types).encode())
    }

    private suspend fun handleListConnectors(ctx: RoutingContext) {
        try {
            val connectors = awaitApiStorage { Application.storageManager.connectorConfigStorage.getAllConnectorConfigs() }

            val data = JsonArray(connectors.map { connector ->
                JsonObject()
                    .put("id", connector.id)
                    .put("name", connector.name)
                    .put("type", connector.type.name)
                    .put("typeLabel", getTypeLabel(connector.type))
                    .put("inputOnly", connector.type.isRuleInput)
                    .put("config", JsonObject(maskSensitiveConfig(connector.configParams)))
                    .put("createdAt", System.currentTimeMillis())
            })

            ctx.response()
                .putHeader("content-type", "application/json")
                .end(JsonResponse.success(data).encode())
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error listing connectors", e)
            ctx.response()
                .setStatusCode(500)
                .putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleCreateConnector(ctx: RoutingContext, vertx: Vertx) {
        try {
            val body = ctx.body().asJsonObject()
            val name = body.getString("name")
            val typeStr = body.getString("type")
            // Accept both "config" (frontend) and "configParams" (backend)
            val configParamsObj = body.getJsonObject("config", body.getJsonObject("configParams", JsonObject()))

            // Validation
            if (name.isNullOrBlank()) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("name", "Name is required").encode())
                return
            }
            if (typeStr.isNullOrBlank()) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("type", "Type is required").encode())
                return
            }

            val type = try {
                ConnectorType.valueOf(typeStr)
            } catch (e: IllegalArgumentException) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("type", "Invalid connector type").encode())
                return
            }

            // Check if type is supported
            if (type !in supportedTypes) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Unsupported type", "Only these types are supported: ${supportedTypes.joinToString { it.name }}").encode())
                return
            }

            // Convert configParams to Map<String, String>
            val configParams = mutableMapOf<String, String>()
            configParamsObj.fieldNames().forEach { key ->
                configParams[key] = configParamsObj.getString(key, "")
            }

            val restoredConfig = restoreSensitiveConfig(configParams, emptyMap())
            if (restoredConfig == null) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("config", "Masked credentials require an existing stored value").encode())
                return
            }

            val connectorId = UUID.randomUUID().toString()
            val connector = ConnectorConfig(
                id = connectorId,
                name = name,
                type = type,
                configParams = restoredConfig
            )

            val success = awaitApiStorage { Application.storageManager.connectorConfigStorage.saveConnectorConfig(connector) }
            if (success) {
                logger.info("Connector created: $connectorId ($name)")
                ctx.response()
                    .setStatusCode(201)
                    .putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("id", connectorId).put("name", name)).encode())
            } else {
                ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Failed to create connector").encode())
            }
        } catch (e: StorageQuotaExceededException) {
            ctx.respondStorageQuotaExceeded(e)
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error creating connector", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleGetConnector(ctx: RoutingContext) {
        try {
            val id = ctx.pathParam("id")
            val connector = awaitApiStorage { Application.storageManager.connectorConfigStorage.getConnectorConfig(id) }

            if (connector == null) {
                ctx.response().setStatusCode(404).putHeader("content-type", "application/json")
                    .end(JsonResponse.notFound("Connector: $id").encode())
                return
            }

            val data = JsonObject()
                .put("id", connector.id)
                .put("name", connector.name)
                .put("type", connector.type.name)
                .put("typeLabel", getTypeLabel(connector.type))
                .put("inputOnly", connector.type.isRuleInput)
                .put("config", JsonObject(maskSensitiveConfig(connector.configParams)))

            ctx.response()
                .putHeader("content-type", "application/json")
                .end(JsonResponse.success(data).encode())
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error getting connector: ${ctx.pathParam("id")}", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleUpdateConnector(ctx: RoutingContext, vertx: Vertx) {
        try {
            val id = ctx.pathParam("id")
            val body = ctx.body().asJsonObject()
            val name = body.getString("name")
            // Accept both "config" (frontend) and "configParams" (backend)
            val configParamsObj = body.getJsonObject("config", body.getJsonObject("configParams", JsonObject()))

            // Check if connector exists
            val existing = awaitApiStorage { Application.storageManager.connectorConfigStorage.getConnectorConfig(id) }
            if (existing == null) {
                ctx.response().setStatusCode(404).putHeader("content-type", "application/json")
                    .end(JsonResponse.notFound("Connector: $id").encode())
                return
            }

            // Validation
            if (name.isNullOrBlank()) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("name", "Name is required").encode())
                return
            }

            // Convert configParams
            val configParams = mutableMapOf<String, String>()
            configParamsObj.fieldNames().forEach { key ->
                configParams[key] = configParamsObj.getString(key, "")
            }

            val restoredConfig = restoreSensitiveConfig(configParams, existing.configParams)
            if (restoredConfig == null) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("config", "Masked credentials require an existing stored value").encode())
                return
            }

            val connector = ConnectorConfig(
                id = id,
                name = name,
                type = existing.type, // Type cannot be changed
                configParams = restoredConfig
            )

            val success = awaitApiStorage { Application.storageManager.connectorConfigStorage.replaceConnectorConfig(existing, connector) }
            if (success) {
                // Remove from factory cache to force recreation
                if (!existing.type.isRuleInput) ConnectorFactory.remove(id)
                logger.info("Connector updated: $id")
                ctx.response()
                    .putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("id", id)).encode())
            } else {
                ctx.response().setStatusCode(409).putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Connector changed during update", "Reload the configuration and retry").encode())
            }
        } catch (e: StorageQuotaExceededException) {
            ctx.respondStorageQuotaExceeded(e)
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error updating connector: ${ctx.pathParam("id")}", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleDeleteConnector(ctx: RoutingContext) {
        try {
            val id = ctx.pathParam("id")

            val existing = awaitApiStorage { Application.storageManager.connectorConfigStorage.getConnectorConfig(id) }
            if (existing == null) {
                ctx.response().setStatusCode(404).putHeader("content-type", "application/json")
                    .end(JsonResponse.notFound("Connector: $id").encode())
                return
            }

            // Failed reference reads must abort before any mutation.
            val referencingActions = awaitApiStorage { Application.storageManager.actionConfigStorage.getAllActionConfigs() }
                .filter { action -> action.connectorId == id }
                .map { it.id }
            if (referencingActions.isNotEmpty()) {
                ctx.response().setStatusCode(409).putHeader("content-type", "application/json")
                    .end(JsonObject()
                        .put("success", false)
                        .put("error", "Connector is referenced by actions")
                        .put("data", JsonObject().put("referencedBy", JsonArray(referencingActions)))
                        .encode())
                return
            }

            val success = awaitApiStorage { Application.storageManager.connectorConfigStorage.deleteConnectorConfig(id) }
            if (success) {
                // Remove from factory cache
                if (!existing.type.isRuleInput) ConnectorFactory.remove(id)
                logger.info("Connector deleted: $id")
                ctx.response()
                    .putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("id", id)).encode())
            } else {
                ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Failed to delete connector").encode())
            }
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error deleting connector: ${ctx.pathParam("id")}", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleTestConnector(ctx: RoutingContext, vertx: Vertx) {
        try {
            val id = ctx.pathParam("id")

            // First verify the connector config exists
            val existing = awaitApiStorage { Application.storageManager.connectorConfigStorage.getConnectorConfig(id) }
            if (existing == null) {
                ctx.response().setStatusCode(404).putHeader("content-type", "application/json")
                    .end(JsonResponse.notFound("Connector: $id").encode())
                return
            }

            // Enforce SSRF & allowlist policy before initiating outbound connection probes
            val policy = runCatching { Application.config.api.connectorTestPolicy }
                .getOrDefault(com.wind.taiyi.config.ConnectorTestPolicyConfig())
            val validation = awaitBlockingUnordered { ConnectorTargetValidator.validate(existing, policy) }
            if (!validation.allowed) {
                logger.warn("Blocked connector test for id={} ({}): {}", id, existing.type, validation.reason)
                ctx.response()
                    .setStatusCode(403)
                    .putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Connector test target blocked", validation.reason).encode())
                return
            }

            // Send test request via EventBus to RuleEngineVerticle
            try {
                val reply = vertx.eventBus().request<JsonObject>(
                    "rule.engine.connector.test",
                    JsonObject().put("connectorId", id)
                ).coAwait()

                val result = reply.body()
                ctx.response()
                    .putHeader("content-type", "application/json")
                    .end(JsonResponse.success(result).encode())
            } catch (e: ReplyException) {
                val statusCode = when (e.failureCode()) {
                    404 -> 404
                    in 400..499 -> e.failureCode()
                    else -> 504  // Timeout or other errors = Gateway Timeout
                }
                ctx.response()
                    .setStatusCode(statusCode)
                    .putHeader("content-type", "application/json")
                    .end(JsonResponse.error(e.message ?: "Connection test failed").encode())
            }
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error testing connector: ${ctx.pathParam("id")}", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private fun getTypeLabel(type: ConnectorType): String {
        return when (type) {
            ConnectorType.MONGODB -> "MongoDB"
            ConnectorType.MYSQL -> "MySQL"
            ConnectorType.POSTGRESQL -> "PostgreSQL"
            ConnectorType.KAFKA_PRODUCER -> "Apache Kafka"
            ConnectorType.REDIS -> "Redis"
            ConnectorType.HTTP -> "HTTP Client"
            ConnectorType.MQTT_FORWARD -> "MQTT Forward"
            ConnectorType.COAP -> "CoAP"
            ConnectorType.ROCKETMQ -> "Apache RocketMQ"
            ConnectorType.RABBITMQ -> "RabbitMQ"
            ConnectorType.PULSAR -> "Apache Pulsar"
            ConnectorType.NATS -> "NATS"
            ConnectorType.INFLUXDB2 -> "InfluxDB 2.x"
            ConnectorType.ELASTICSEARCH -> "Elasticsearch"
            ConnectorType.PROMETHEUS -> "Prometheus Remote Write"
            ConnectorType.KAFKA_CONSUMER -> "Apache Kafka Consumer"
            ConnectorType.RABBITMQ_CONSUMER -> "RabbitMQ Consumer"
            ConnectorType.ROCKETMQ_CONSUMER -> "Apache RocketMQ Consumer"
            ConnectorType.PULSAR_CONSUMER -> "Apache Pulsar Consumer"
            ConnectorType.NATS_CONSUMER -> "NATS Consumer"
        }
    }
}
