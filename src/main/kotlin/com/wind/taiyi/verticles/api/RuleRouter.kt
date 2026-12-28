package com.wind.taiyi.verticles.api

import com.wind.taiyi.exception.StorageQuotaExceededException
import com.wind.taiyi.exception.rethrowIfCancelledOrOverloaded
import com.wind.taiyi.Application
import com.wind.taiyi.verticles.api.handler.JsonResponse
import com.wind.taiyi.verticles.ruleengine.rule.EventType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConditionType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import io.vertx.core.Vertx
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.Router
import io.vertx.ext.web.RoutingContext
import io.vertx.kotlin.coroutines.coroutineRouter
import kotlinx.coroutines.CoroutineScope
import org.slf4j.LoggerFactory
import java.util.UUID

/**
 * Rule management API router
 * Provides CRUD operations for rule configurations with Action associations
 */
object RuleRouter {
    private val logger = LoggerFactory.getLogger(RuleRouter::class.java)

    fun create(vertx: Vertx, scope: CoroutineScope): Router {
        val router = Router.router(vertx)
        scope.coroutineRouter {
            // GET /event-types - List supported event types
            router.get("/event-types").coHandler { ctx -> handleListEventTypes(ctx) }

            // GET / - List all rules
            router.get("/").coHandler { ctx -> handleListRules(ctx) }

            // POST / - Create a new rule
            router.post("/").coHandler { ctx -> handleCreateRule(ctx) }

            // GET /:id - Get rule details with associated actions
            router.get("/:id").coHandler { ctx -> handleGetRule(ctx) }

            // PUT /:id - Update rule
            router.put("/:id").coHandler { ctx -> handleUpdateRule(ctx) }

            // DELETE /:id - Delete rule
            router.delete("/:id").coHandler { ctx -> handleDeleteRule(ctx) }

            // POST /:id/enable - Enable rule
            router.post("/:id/enable").coHandler { ctx -> handleEnableRule(ctx) }

            // POST /:id/disable - Disable rule
            router.post("/:id/disable").coHandler { ctx -> handleDisableRule(ctx) }
        }
        return router
    }

    private suspend fun handleListEventTypes(ctx: RoutingContext) {
        val types = JsonArray(EventType.values().map { type ->
            JsonObject()
                .put("value", type.name)
                .put("label", getEventTypeLabel(type))
        })

        ctx.response()
            .putHeader("content-type", "application/json")
            .end(JsonResponse.success(types).encode())
    }

    private suspend fun handleListRules(ctx: RoutingContext) {
        try {
            val rules = awaitApiStorage { Application.storageManager.ruleStorage.getAllRules() }
            val actions = awaitApiStorage { Application.storageManager.actionConfigStorage.getAllActionConfigs() }
            val connectors = awaitApiStorage { Application.storageManager.connectorConfigStorage.getAllConnectorConfigs() }

            val actionMap = actions.associateBy { it.id }
            val connectorMap = connectors.associateBy { it.id }

            val data = JsonArray(rules.map { rule ->
                val ruleActions = rule.actionIds.mapNotNull { actionId ->
                    actionMap[actionId]?.let { action ->
                        val connector = connectorMap[action.connectorId]
                        JsonObject()
                            .put("id", action.id)
                            .put("name", action.name)
                            .put("type", action.type.name)
                            .put("connectorName", connector?.name ?: "Unknown")
                    }
                }

                JsonObject()
                    .put("ruleId", rule.ruleId)
                    .put("name", rule.name)
                    .put("script", rule.script)
                    .put("topicFilter", rule.topicFilter)
                    .put("eventType", rule.eventType.name)
                    .put("eventTypeLabel", getEventTypeLabel(rule.eventType))
                    .put("conditionType", rule.conditionType.name)
                    .put("actions", JsonArray(ruleActions))
                    .put("actionIds", JsonArray(rule.actionIds))
                    .put("enabled", rule.enabled)
                    .put("priority", rule.priority)
                    .put("description", rule.description ?: "")
            })

            ctx.response()
                .putHeader("content-type", "application/json")
                .end(JsonResponse.success(data).encode())
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error listing rules", e)
            ctx.response()
                .setStatusCode(500)
                .putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleCreateRule(ctx: RoutingContext) {
        try {
            val body = ctx.body().asJsonObject()
            val name = body.getString("name")
            val script = body.getString("script")
            val topicFilter = body.getString("topicFilter") ?: "#"
            val eventTypeStr = body.getString("eventType", "MESSAGE_PUBLISH")
            val conditionTypeStr = body.getString("conditionType", "SQL")
            val actionIdsArray = body.getJsonArray("actionIds", JsonArray())
            val actionIds = actionIdsArray.map { it.toString() }
            val priority = body.getInteger("priority", 0)
            val description = body.getString("description", "")

            // Validation
            if (name.isNullOrBlank()) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("name", "Name is required").encode())
                return
            }
            if (script.isNullOrBlank()) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("script", "SQL condition is required").encode())
                return
            }

            val eventType = try {
                EventType.valueOf(eventTypeStr)
            } catch (e: IllegalArgumentException) {
                EventType.MESSAGE_PUBLISH
            }

            val conditionType = try {
                RuleConditionType.valueOf(conditionTypeStr)
            } catch (e: IllegalArgumentException) {
                RuleConditionType.SQL
            }

            // Validate actionIds exist
            val validActionIds = mutableListOf<String>()
            for (actionId in actionIds) {
                val action = awaitApiStorage { Application.storageManager.actionConfigStorage.getActionConfig(actionId) }
                if (action != null) {
                    validActionIds.add(actionId)
                } else {
                    logger.warn("Action not found, skipping: $actionId")
                }
            }

            val ruleId = UUID.randomUUID().toString()
            val rule = RuleConfig(
                ruleId = ruleId,
                name = name,
                script = script,
                topicFilter = topicFilter,
                eventType = eventType,
                conditionType = conditionType,
                actionIds = validActionIds,
                enabled = true,
                priority = priority,
                description = description.ifBlank { null }
            )

            val success = awaitApiStorage { Application.storageManager.ruleStorage.saveRule(rule) }
            if (success) {
                logger.info("Rule created: $ruleId ($name)")
                ctx.response()
                    .setStatusCode(201)
                    .putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("ruleId", ruleId).put("name", name)).encode())
            } else {
                ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Failed to create rule").encode())
            }
        } catch (e: StorageQuotaExceededException) {
            ctx.respondStorageQuotaExceeded(e)
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error creating rule", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleGetRule(ctx: RoutingContext) {
        try {
            val id = ctx.pathParam("id")
            
            // Handle special paths that should be handled by other routes
            // This happens because Vert.x matches /:id before /event-types in subRouters
            if (id == "event-types") {
                handleListEventTypes(ctx)
                return
            }
            
            val rule = awaitApiStorage { Application.storageManager.ruleStorage.getRule(id) }

            if (rule == null) {
                ctx.response().setStatusCode(404).putHeader("content-type", "application/json")
                    .end(JsonResponse.notFound("Rule: $id").encode())
                return
            }

            // Get associated actions
            val actions = rule.actionIds.mapNotNull { actionId ->
                awaitApiStorage {
                    Application.storageManager.actionConfigStorage.getActionConfig(actionId)
                }?.let { action ->
                    val connector = awaitApiStorage { Application.storageManager.connectorConfigStorage.getConnectorConfig(action.connectorId) }
                    JsonObject()
                        .put("id", action.id)
                        .put("name", action.name)
                        .put("type", action.type.name)
                        .put("connectorId", action.connectorId)
                        .put("connectorName", connector?.name ?: "Unknown")
                }
            }

            val data = JsonObject()
                .put("ruleId", rule.ruleId)
                .put("name", rule.name)
                .put("script", rule.script)
                .put("topicFilter", rule.topicFilter)
                .put("eventType", rule.eventType.name)
                .put("eventTypeLabel", getEventTypeLabel(rule.eventType))
                .put("conditionType", rule.conditionType.name)
                .put("actions", JsonArray(actions))
                .put("actionIds", JsonArray(rule.actionIds))
                .put("enabled", rule.enabled)
                .put("priority", rule.priority)
                .put("description", rule.description ?: "")

            ctx.response()
                .putHeader("content-type", "application/json")
                .end(JsonResponse.success(data).encode())
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error getting rule: ${ctx.pathParam("id")}", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleUpdateRule(ctx: RoutingContext) {
        try {
            val id = ctx.pathParam("id")
            val body = ctx.body().asJsonObject()
            val name = body.getString("name")
            val script = body.getString("script")
            val eventTypeStr = body.getString("eventType")
            val conditionTypeStr = body.getString("conditionType")
            val actionIdsArray = body.getJsonArray("actionIds", JsonArray())
            val actionIds = actionIdsArray.map { it.toString() }
            val priority = body.getInteger("priority", 0)
            val description = body.getString("description", "")

            // Check if rule exists
            val existing = awaitApiStorage { Application.storageManager.ruleStorage.getRule(id) }
            if (existing == null) {
                ctx.response().setStatusCode(404).putHeader("content-type", "application/json")
                    .end(JsonResponse.notFound("Rule: $id").encode())
                return
            }

            val topicFilter = body.getString("topicFilter") ?: existing.topicFilter

            // Validation
            if (name.isNullOrBlank()) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("name", "Name is required").encode())
                return
            }
            if (script.isNullOrBlank()) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("script", "SQL condition is required").encode())
                return
            }

            // Validate actionIds exist
            val validActionIds = mutableListOf<String>()
            for (actionId in actionIds) {
                val action = awaitApiStorage { Application.storageManager.actionConfigStorage.getActionConfig(actionId) }
                if (action != null) {
                    validActionIds.add(actionId)
                }
            }

            val eventType = eventTypeStr?.let {
                try { EventType.valueOf(it) } catch (e: Exception) { existing.eventType }
            } ?: existing.eventType

            val conditionType = conditionTypeStr?.let {
                try { RuleConditionType.valueOf(it) } catch (e: Exception) { existing.conditionType }
            } ?: existing.conditionType

            val rule = RuleConfig(
                ruleId = id,
                name = name,
                script = script,
                topicFilter = topicFilter,
                eventType = eventType,
                conditionType = conditionType,
                actionIds = validActionIds,
                enabled = existing.enabled,
                priority = priority,
                description = description.ifBlank { null }
            )

            val success = awaitApiStorage { Application.storageManager.ruleStorage.updateRule(id, rule) }
            if (success) {
                logger.info("Rule updated: $id")
                ctx.response()
                    .putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("ruleId", id)).encode())
            } else {
                ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Failed to update rule").encode())
            }
        } catch (e: StorageQuotaExceededException) {
            ctx.respondStorageQuotaExceeded(e)
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error updating rule: ${ctx.pathParam("id")}", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleDeleteRule(ctx: RoutingContext) {
        try {
            val id = ctx.pathParam("id")

            val existing = awaitApiStorage { Application.storageManager.ruleStorage.getRule(id) }
            if (existing == null) {
                ctx.response().setStatusCode(404).putHeader("content-type", "application/json")
                    .end(JsonResponse.notFound("Rule: $id").encode())
                return
            }

            val success = awaitApiStorage { Application.storageManager.ruleStorage.deleteRule(id) }
            if (success) {
                logger.info("Rule deleted: $id")
                ctx.response()
                    .putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("ruleId", id)).encode())
            } else {
                ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Failed to delete rule").encode())
            }
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error deleting rule: ${ctx.pathParam("id")}", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleEnableRule(ctx: RoutingContext) {
        try {
            val id = ctx.pathParam("id")
            val success = awaitApiStorage { Application.storageManager.ruleStorage.enableRule(id) }

            if (success) {
                logger.info("Rule enabled: $id")
                ctx.response()
                    .putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("ruleId", id)).encode())
            } else {
                ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Failed to enable rule").encode())
            }
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error enabling rule: ${ctx.pathParam("id")}", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleDisableRule(ctx: RoutingContext) {
        try {
            val id = ctx.pathParam("id")
            val success = awaitApiStorage { Application.storageManager.ruleStorage.disableRule(id) }

            if (success) {
                logger.info("Rule disabled: $id")
                ctx.response()
                    .putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("ruleId", id)).encode())
            } else {
                ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Failed to disable rule").encode())
            }
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error disabling rule: ${ctx.pathParam("id")}", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private fun getEventTypeLabel(type: EventType): String {
        return when (type) {
            EventType.MESSAGE_PUBLISH -> "Message Publish"
            EventType.MESSAGE_RECEIVE -> "Message Receive"
            EventType.MESSAGE_ACK -> "Message ACK"
            EventType.MESSAGE_DROP -> "Message Drop"
            EventType.CLIENT_CONNECT -> "Client Connect"
            EventType.CLIENT_DISCONNECT -> "Client Disconnect"
            EventType.CLIENT_SUBSCRIBE -> "Client Subscribe"
            EventType.CLIENT_UNSUBSCRIBE -> "Client Unsubscribe"
            EventType.CLIENT_AUTH -> "Client Auth"
            EventType.CLIENT_ACL -> "Client ACL"
        }
    }
}
