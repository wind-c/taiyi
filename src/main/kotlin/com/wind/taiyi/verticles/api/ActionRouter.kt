package com.wind.taiyi.verticles.api

import com.wind.taiyi.exception.StorageQuotaExceededException
import com.wind.taiyi.exception.rethrowIfCancelledOrOverloaded
import com.wind.taiyi.Application
import com.wind.taiyi.verticles.api.handler.JsonResponse
import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import com.wind.taiyi.verticles.ruleengine.action.ActionType
import com.wind.taiyi.verticles.ruleengine.action.ExecutionMode
import com.wind.taiyi.verticles.ruleengine.action.RetryConfig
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
 * Action management API router
 * Provides CRUD operations for action configurations
 */
object ActionRouter {
    private val logger = LoggerFactory.getLogger(ActionRouter::class.java)

    fun create(vertx: Vertx, scope: CoroutineScope): Router {
        val router = Router.router(vertx)
        scope.coroutineRouter {
            // GET /types - List supported action types
            router.get("/types").coHandler { ctx -> handleListTypes(ctx) }

            // GET /connectors - List connectors for dropdown selection
            router.get("/connectors").coHandler { ctx -> handleListConnectors(ctx) }

            // GET / - List all actions
            router.get("/").coHandler { ctx -> handleListActions(ctx) }

            // POST / - Create a new action
            router.post("/").coHandler { ctx -> handleCreateAction(ctx) }

            // GET /:id - Get action details
            router.get("/:id").coHandler { ctx -> handleGetAction(ctx) }

            // PUT /:id - Update action
            router.put("/:id").coHandler { ctx -> handleUpdateAction(ctx) }

            // DELETE /:id - Delete action
            router.delete("/:id").coHandler { ctx -> handleDeleteAction(ctx) }
        }
        return router
    }

    private suspend fun handleListTypes(ctx: RoutingContext) {
        val types = JsonArray(ActionType.values().map { type ->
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

    private suspend fun handleListActions(ctx: RoutingContext) {
        try {
            val actions = awaitApiStorage { Application.storageManager.actionConfigStorage.getAllActionConfigs() }
            val connectors = awaitApiStorage { Application.storageManager.connectorConfigStorage.getAllConnectorConfigs() }
            val connectorMap = connectors.associateBy { it.id }

            val data = JsonArray(actions.map { action ->
                val connector = connectorMap[action.connectorId]
                JsonObject()
                    .put("id", action.id)
                    .put("name", action.name)
                    .put("type", action.type.name)
                    .put("typeLabel", getTypeLabel(action.type))
                    .put("connectorId", action.connectorId)
                    .put("connectorName", connector?.name ?: "Unknown")
                    .put("connectorType", connector?.type?.name ?: "Unknown")
                    .put("config", JsonObject(maskSensitiveConfig(action.actionParams)))
                    .put("retrySupported", false)
                    .put("retry", legacyRetryJson(action.retry))
                    .put("executionMode", action.executionMode.name)
                    .put("enabled", action.enabled)
            })

            ctx.response()
                .putHeader("content-type", "application/json")
                .end(JsonResponse.success(data).encode())
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error listing actions", e)
            ctx.response()
                .setStatusCode(500)
                .putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleCreateAction(ctx: RoutingContext) {
        try {
            val body = ctx.body().asJsonObject()
            val name = body.getString("name")
            val typeStr = body.getString("type")
            val connectorId = body.getString("connectorId")
            // Accept both "config" (frontend) and "actionParams" (backend)
            val actionParamsObj = body.getJsonObject("config", body.getJsonObject("actionParams", JsonObject()))
            val executionModeStr = extractExecutionMode(body)

            // Validation
            if (name.isNullOrBlank()) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("name", "Name is required").encode())
                return
            }
            if (body.getValue("retry") != null) {
                rejectRetry(ctx)
                return
            }

            if (typeStr.isNullOrBlank()) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("type", "Type is required").encode())
                return
            }
            if (connectorId.isNullOrBlank()) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("connectorId", "Connector is required").encode())
                return
            }

            val type = try {
                ActionType.valueOf(typeStr)
            } catch (e: IllegalArgumentException) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("type", "Invalid action type").encode())
                return
            }

            val executionMode = try {
                ExecutionMode.valueOf(executionModeStr)
            } catch (e: IllegalArgumentException) {
                ExecutionMode.SEQUENTIAL
            }

            // Check if connector exists
            val connector = awaitApiStorage { Application.storageManager.connectorConfigStorage.getConnectorConfig(connectorId) }
            if (connector == null) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("connectorId", "Connector not found").encode())
                return
            }
            if (connector.type.isRuleInput) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("connectorId", "Rule input connectors cannot be used by actions").encode())
                return
            }

            // Convert actionParams
            val actionParams = mutableMapOf<String, String>()
            actionParamsObj.fieldNames().forEach { key ->
                actionParams[key] = actionParamsObj.getString(key, "")
            }

            val restoredConfig = restoreSensitiveConfig(actionParams, emptyMap())
            if (restoredConfig == null) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("config", "Masked credentials require an existing stored value").encode())
                return
            }

            val actionId = UUID.randomUUID().toString()
            val action = ActionConfig(
                id = actionId,
                name = name,
                type = type,
                connectorId = connectorId,
                actionParams = restoredConfig,
                executionMode = executionMode,
                enabled = true
            )

            val success = awaitApiStorage { Application.storageManager.actionConfigStorage.saveActionConfig(action) }
            if (success) {
                logger.info("Action created: $actionId ($name)")
                ctx.response()
                    .setStatusCode(201)
                    .putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("id", actionId).put("name", name)).encode())
            } else {
                ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Failed to create action").encode())
            }
        } catch (e: StorageQuotaExceededException) {
            ctx.respondStorageQuotaExceeded(e)
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error creating action", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleGetAction(ctx: RoutingContext) {
        try {
            val id = ctx.pathParam("id")
            val action = awaitApiStorage { Application.storageManager.actionConfigStorage.getActionConfig(id) }

            if (action == null) {
                ctx.response().setStatusCode(404).putHeader("content-type", "application/json")
                    .end(JsonResponse.notFound("Action: $id").encode())
                return
            }

            val connector = awaitApiStorage { Application.storageManager.connectorConfigStorage.getConnectorConfig(action.connectorId) }

            val data = JsonObject()
                .put("id", action.id)
                .put("name", action.name)
                .put("type", action.type.name)
                .put("typeLabel", getTypeLabel(action.type))
                .put("connectorId", action.connectorId)
                .put("connectorName", connector?.name ?: "Unknown")
                .put("connectorType", connector?.type?.name ?: "Unknown")
                .put("config", JsonObject(maskSensitiveConfig(action.actionParams)))
                .put("retrySupported", false)
                .put("retry", legacyRetryJson(action.retry))
                .put("executionMode", action.executionMode.name)
                .put("enabled", action.enabled)

            ctx.response()
                .putHeader("content-type", "application/json")
                .end(JsonResponse.success(data).encode())
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error getting action: ${ctx.pathParam("id")}", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleUpdateAction(ctx: RoutingContext) {
        try {
            val id = ctx.pathParam("id")
            val body = ctx.body().asJsonObject()
            val name = body.getString("name")
            val connectorId = body.getString("connectorId")
            // Accept both "config" (frontend) and "actionParams" (backend)
            val actionParamsObj = body.getJsonObject("config", body.getJsonObject("actionParams", JsonObject()))
            val executionModeStr = extractExecutionMode(body)
            val enabled = body.getBoolean("enabled", true)

            // Check if action exists
            val existing = awaitApiStorage { Application.storageManager.actionConfigStorage.getActionConfig(id) }
            if (existing == null) {
                ctx.response().setStatusCode(404).putHeader("content-type", "application/json")
                    .end(JsonResponse.notFound("Action: $id").encode())
                return
            }

            // Validation
            if (name.isNullOrBlank()) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("name", "Name is required").encode())
                return
            }

            // A detail-view round trip may echo the stored, inactive settings.
            val suppliedRetry = body.getValue("retry")
            if (suppliedRetry != null && suppliedRetry != legacyRetryJson(existing.retry)) {
                rejectRetry(ctx)
                return
            }

            // Check if connector exists
            val connector = awaitApiStorage { Application.storageManager.connectorConfigStorage.getConnectorConfig(connectorId ?: existing.connectorId) }
            if (connector == null) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("connectorId", "Connector not found").encode())
                return
            }
            if (connector.type.isRuleInput) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("connectorId", "Rule input connectors cannot be used by actions").encode())
                return
            }

            val executionMode = try {
                ExecutionMode.valueOf(executionModeStr)
            } catch (e: IllegalArgumentException) {
                existing.executionMode
            }

            // Convert actionParams
            val actionParams = mutableMapOf<String, String>()
            actionParamsObj.fieldNames().forEach { key ->
                actionParams[key] = actionParamsObj.getString(key, "")
            }

            val restoredConfig = restoreSensitiveConfig(actionParams, existing.actionParams)
            if (restoredConfig == null) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("config", "Masked credentials require an existing stored value").encode())
                return
            }

            val action = ActionConfig(
                id = id,
                name = name,
                type = existing.type, // Type cannot be changed
                connectorId = connectorId ?: existing.connectorId,
                actionParams = restoredConfig,
                retry = existing.retry,
                executionMode = executionMode,
                enabled = enabled
            )

            val success = awaitApiStorage { Application.storageManager.actionConfigStorage.replaceActionConfig(existing, action) }
            if (success) {
                logger.info("Action updated: $id")
                ctx.response()
                    .putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("id", id)).encode())
            } else {
                ctx.response().setStatusCode(409).putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Action changed during update", "Reload the configuration and retry").encode())
            }
        } catch (e: StorageQuotaExceededException) {
            ctx.respondStorageQuotaExceeded(e)
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error updating action: ${ctx.pathParam("id")}", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private fun legacyRetryJson(retry: RetryConfig?): JsonObject {
        val stored = retry ?: RetryConfig()
        return JsonObject()
            .put("maxAttempts", stored.maxAttempts)
            .put("initialDelayMs", stored.initialDelayMs)
            .put("delayMultiplier", stored.delayMultiplier)
    }

    private fun rejectRetry(ctx: RoutingContext) {
        ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
            .end(JsonResponse.validationError("retry", "Automatic action retries are unavailable").encode())
    }

    private suspend fun handleDeleteAction(ctx: RoutingContext) {
        try {
            val id = ctx.pathParam("id")

            val existing = awaitApiStorage { Application.storageManager.actionConfigStorage.getActionConfig(id) }
            if (existing == null) {
                ctx.response().setStatusCode(404).putHeader("content-type", "application/json")
                    .end(JsonResponse.notFound("Action: $id").encode())
                return
            }

            // Failed reference reads must abort before any mutation.
            val referencingRules = awaitApiStorage { Application.storageManager.ruleStorage.getAllRules() }
                .filter { rule -> rule.actionIds.contains(id) }
                .map { it.ruleId }
            if (referencingRules.isNotEmpty()) {
                ctx.response().setStatusCode(409).putHeader("content-type", "application/json")
                    .end(JsonObject()
                        .put("success", false)
                        .put("error", "Action is referenced by rules")
                        .put("data", JsonObject().put("referencedBy", JsonArray(referencingRules)))
                        .encode())
                return
            }

            val success = awaitApiStorage { Application.storageManager.actionConfigStorage.deleteActionConfig(id) }
            if (success) {
                logger.info("Action deleted: $id")
                ctx.response()
                    .putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("id", id)).encode())
            } else {
                ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Failed to delete action").encode())
            }
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error deleting action: ${ctx.pathParam("id")}", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private fun getTypeLabel(type: ActionType): String {
        return when (type) {
            ActionType.MESSAGE_FORWARD -> "Message Forward"
            ActionType.MESSAGE_TRANSFORM -> "Message Transform"
            ActionType.BATCH_SEND -> "Batch Send"
        }
    }

    private fun extractExecutionMode(body: JsonObject): String {
        val executionModeValue = body.getValue("executionMode")
        return when (executionModeValue) {
            is JsonObject -> executionModeValue.getString("mode", "SEQUENTIAL")
            is String -> executionModeValue
            else -> "SEQUENTIAL"
        }
    }
}
