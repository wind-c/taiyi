package com.wind.taiyi.verticles.api

import com.wind.taiyi.exception.StorageQuotaExceededException
import com.wind.taiyi.exception.rethrowIfCancelledOrOverloaded
import com.wind.taiyi.Application
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.storage.AuthDataManager
import com.wind.taiyi.storage.PublishAclRule
import com.wind.taiyi.storage.SubscribeAclRule
import com.wind.taiyi.verticles.api.handler.JsonResponse
import io.vertx.core.Vertx
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.Router
import io.vertx.ext.web.RoutingContext
import io.vertx.kotlin.coroutines.coroutineRouter
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import com.wind.taiyi.common.TimeConstant.STORAGE_ACCESS_TIMEOUT

/**
 * ACL management API router
 * Provides Publish and Subscribe ACL CRUD operations
 */
object AclRouter {
    private val logger = LoggerFactory.getLogger(AclRouter::class.java)

    fun create(vertx: Vertx, authDataManager: AuthDataManager, scope: CoroutineScope): Router {
        val router = Router.router(vertx)
        scope.coroutineRouter {
            router.get("/publish").coHandler { ctx -> handleListPublishAcl(ctx) }
            router.post("/publish").coHandler { ctx -> handleCreatePublishAcl(ctx, authDataManager, vertx) }
            router.put("/publish/:id").coHandler { ctx -> handleUpdatePublishAcl(ctx, vertx) }
            router.delete("/publish/:id").coHandler { ctx -> handleDeletePublishAcl(ctx, vertx) }
            router.get("/subscribe").coHandler { ctx -> handleListSubscribeAcl(ctx) }
            router.post("/subscribe").coHandler { ctx -> handleCreateSubscribeAcl(ctx, authDataManager) }
            router.put("/subscribe/:id").coHandler { ctx -> handleUpdateSubscribeAcl(ctx) }
            router.delete("/subscribe/:id").coHandler { ctx -> handleDeleteSubscribeAcl(ctx) }
        }
        return router
    }

    private suspend fun handleListPublishAcl(ctx: RoutingContext) {
        try {
            val rules = awaitApiStorage { Application.storageManager.publishAclStorage.getAllAclRules() }

            val data = JsonArray(rules.map { rule ->
                JsonObject()
                    .put("id", rule.id)
                    .put("clientId", rule.clientId)
                    .put("topicPattern", rule.topicPattern)
                    .put("allowed", rule.allowed)
                    .put("createdAt", rule.createdAt)
            })
            ctx.response().putHeader("content-type", "application/json")
                .end(JsonResponse.success(data).encode())
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error listing publish ACL", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleCreatePublishAcl(ctx: RoutingContext, authDataManager: AuthDataManager, vertx: Vertx) {
        try {
            val body = ctx.body().asJsonObject()
            val clientId = body.getString("clientId") ?: body.getString("username")
            val topicPattern = body.getString("topicPattern") ?: body.getString("topic")
            val allowed = body.getBoolean("allowed") ?: (body.getString("action") != "deny")

            if (clientId.isNullOrBlank()) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("clientId", "Client ID is required").encode())
                return
            }
            if (topicPattern.isNullOrBlank()) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("topicPattern", "Topic pattern is required").encode())
                return
            }
            val success = authDataManager.addPublishAclRule(clientId, topicPattern, allowed)
            if (success) {
                val ruleId = "$clientId:$topicPattern"
                logger.info("Publish ACL rule created: $ruleId")
                invalidatePublishAclCache(vertx, clientId)
                ctx.response().setStatusCode(201).putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("id", ruleId)).encode())
            } else {
                ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Failed to create ACL rule").encode())
            }
        } catch (e: StorageQuotaExceededException) {
            ctx.respondStorageQuotaExceeded(e)
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error creating publish ACL", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleUpdatePublishAcl(ctx: RoutingContext, vertx: Vertx) {
        try {
            val id = ctx.pathParam("id")
            val body = ctx.body().asJsonObject()
            val allowed = body.getBoolean("allowed") ?: (body.getString("action") != "deny")
            val success = withTimeoutOrNull(STORAGE_ACCESS_TIMEOUT) {
                awaitApiStorage { Application.storageManager.publishAclStorage.updateAclRuleById(id, allowed) }
            } ?: false
            if (success) {
                invalidatePublishAclCache(vertx, id.substringBefore(':'))
                ctx.response().putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("id", id)).encode())
            } else {
                ctx.response().setStatusCode(404).putHeader("content-type", "application/json")
                    .end(JsonResponse.notFound("ACL rule: $id").encode())
            }
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error updating publish ACL: ${ctx.pathParam("id")}", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleDeletePublishAcl(ctx: RoutingContext, vertx: Vertx) {
        try {
            val id = ctx.pathParam("id")
            val parts = id.split(":", limit = 2)
            if (parts.size != 2) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("id", "Invalid ACL rule ID format").encode())
                return
            }
            val success = withTimeoutOrNull(STORAGE_ACCESS_TIMEOUT) {
                awaitApiStorage { Application.storageManager.publishAclStorage.removeAclRule(parts[0], parts[1]) }
            } ?: false
            if (success) {
                logger.info("Publish ACL rule deleted: $id")
                invalidatePublishAclCache(vertx, parts[0])
                ctx.response().putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("id", id)).encode())
            } else {
                ctx.response().setStatusCode(404).putHeader("content-type", "application/json")
                    .end(JsonResponse.notFound("ACL rule: $id").encode())
            }
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error deleting publish ACL: ${ctx.pathParam("id")}", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    /**
     * Publish ACL rules are stored in the shared storage, so after a rule change the
     * permission cache of every node must be invalidated — otherwise stale allow/deny
     * decisions would be reused until the client reconnects.
     */
    private fun invalidatePublishAclCache(vertx: Vertx, clientId: String) {
        if (clientId.isBlank()) return
        vertx.eventBus().publish(EventBusAddress.ACL_CACHE_INVALIDATE, clientId)
    }

    private suspend fun handleListSubscribeAcl(ctx: RoutingContext) {
        try {
            val rules = awaitApiStorage { Application.storageManager.subscribeAclStorage.getAllAclRules() }

            val data = JsonArray(rules.map { rule ->
                JsonObject()
                    .put("id", rule.id)
                    .put("clientId", rule.clientId)
                    .put("topicPattern", rule.topicPattern)
                    .put("allowed", rule.allowed)
                    .put("createdAt", rule.createdAt)
            })
            ctx.response().putHeader("content-type", "application/json")
                .end(JsonResponse.success(data).encode())
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error listing subscribe ACL", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleCreateSubscribeAcl(ctx: RoutingContext, authDataManager: AuthDataManager) {
        try {
            val body = ctx.body().asJsonObject()
            val clientId = body.getString("clientId") ?: body.getString("username")
            val topicPattern = body.getString("topicPattern") ?: body.getString("topic")
            val allowed = body.getBoolean("allowed") ?: (body.getString("action") != "deny")

            if (clientId.isNullOrBlank()) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("clientId", "Client ID is required").encode())
                return
            }
            if (topicPattern.isNullOrBlank()) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("topicPattern", "Topic pattern is required").encode())
                return
            }
            val success = authDataManager.addSubscribeAclRule(clientId, topicPattern, allowed)
            if (success) {
                val ruleId = "$clientId:$topicPattern"
                logger.info("Subscribe ACL rule created: $ruleId")
                ctx.response().setStatusCode(201).putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("id", ruleId)).encode())
            } else {
                ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Failed to create ACL rule").encode())
            }
        } catch (e: StorageQuotaExceededException) {
            ctx.respondStorageQuotaExceeded(e)
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error creating subscribe ACL", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleUpdateSubscribeAcl(ctx: RoutingContext) {
        try {
            val id = ctx.pathParam("id")
            val body = ctx.body().asJsonObject()
            val allowed = body.getBoolean("allowed") ?: (body.getString("action") != "deny")
            val success = withTimeoutOrNull(STORAGE_ACCESS_TIMEOUT) {
                awaitApiStorage { Application.storageManager.subscribeAclStorage.updateAclRuleById(id, allowed) }
            } ?: false
            if (success) {
                ctx.response().putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("id", id)).encode())
            } else {
                ctx.response().setStatusCode(404).putHeader("content-type", "application/json")
                    .end(JsonResponse.notFound("ACL rule: $id").encode())
            }
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error updating subscribe ACL: ${ctx.pathParam("id")}", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleDeleteSubscribeAcl(ctx: RoutingContext) {
        try {
            val id = ctx.pathParam("id")
            val parts = id.split(":", limit = 2)
            if (parts.size != 2) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("id", "Invalid ACL rule ID format").encode())
                return
            }
            val success = withTimeoutOrNull(STORAGE_ACCESS_TIMEOUT) {
                awaitApiStorage { Application.storageManager.subscribeAclStorage.removeAclRule(parts[0], parts[1]) }
            } ?: false
            if (success) {
                logger.info("Subscribe ACL rule deleted: $id")
                ctx.response().putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("id", id)).encode())
            } else {
                ctx.response().setStatusCode(404).putHeader("content-type", "application/json")
                    .end(JsonResponse.notFound("ACL rule: $id").encode())
            }
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error deleting subscribe ACL: ${ctx.pathParam("id")}", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }
}
