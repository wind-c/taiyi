package com.wind.taiyi.verticles.api

import com.wind.taiyi.exception.rethrowIfCancelledOrOverloaded
import com.wind.taiyi.Application
import com.wind.taiyi.storage.ClientRecord
import com.wind.taiyi.verticles.api.handler.JsonResponse
import io.vertx.core.Vertx
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.Router
import io.vertx.ext.web.RoutingContext
import io.vertx.kotlin.coroutines.coroutineRouter
import kotlinx.coroutines.CoroutineScope
import org.slf4j.LoggerFactory

/**
 * Device management API router
 * Provides device list, device details, and forced disconnect endpoints
 */
object DevicesRouter {
    private val logger = LoggerFactory.getLogger(DevicesRouter::class.java)

    fun create(vertx: Vertx, scope: CoroutineScope): Router {
        val router = Router.router(vertx)
        scope.coroutineRouter {
            // GET / - List all online devices with pagination and search
            router.get("/").coHandler { ctx -> handleListDevices(ctx) }
            // GET /:clientId - Get device details with subscriptions
            router.get("/:clientId").coHandler { ctx -> handleGetDevice(ctx) }
            // POST /:clientId/kick - Force disconnect device
            router.post("/:clientId/kick").coHandler { ctx -> handleKickDevice(ctx, vertx) }
        }
        return router
    }

    private suspend fun handleListDevices(ctx: RoutingContext) {
        try {
            val page = ctx.queryParam("page").firstOrNull()?.toIntOrNull() ?: 1
            val size = ctx.queryParam("size").firstOrNull()?.toIntOrNull() ?: 20
            val search = ctx.queryParam("search").firstOrNull()
            val onlineOnly = ctx.queryParam("onlineOnly").firstOrNull()?.toBoolean() ?: false

            val allClients = awaitApiStorage { Application.storageManager.clientStorage.getAllClients() }

            val filtered = allClients.filter { client ->
                val matchOnline = if (onlineOnly) client.isConnected else true
                val matchSearch = search.isNullOrBlank() || client.id.contains(search, ignoreCase = true)
                matchOnline && matchSearch
            }

            val sorted = filtered.sortedByDescending { it.lastLoginAt }
            val total = sorted.size
            val paged = sorted.drop((page - 1) * size).take(size)

            val data = JsonArray(paged.map { client ->
                JsonObject()
                    .put("id", client.id)
                    .put("isConnected", client.isConnected)
                    .put("nodeId", client.nodeId)
                    .put("deviceType", client.deviceType)
                    .put("deviceModel", client.deviceModel)
                    .put("firmwareVersion", client.firmwareVersion)
                    .put("lastLoginAt", client.lastLoginAt)
                    .put("lastLeavedAt", client.lastLeavedAt)
                    .put("createdAt", client.createdAt)
            })

            ctx.response()
                .putHeader("content-type", "application/json")
                .end(JsonResponse.success(data, total, page, size).encode())
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error listing devices", e)
            ctx.response()
                .setStatusCode(500)
                .putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleGetDevice(ctx: RoutingContext) {
        try {
            val clientId = ctx.pathParam("clientId")
            val storageManager = Application.storageManager
            val client = awaitApiStorage { storageManager.clientStorage.getClient(clientId) }

            if (client == null) {
                ctx.response()
                    .setStatusCode(404)
                    .putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Not found", "Device not found: $clientId").encode())
                return
            }

            val subscriptions = awaitApiStorage { storageManager.subscriptionStorage.getSubscriptionsByClient(clientId) }
            val data = JsonObject()
                .put("client", JsonObject()
                    .put("id", client.id)
                    .put("isConnected", client.isConnected)
                    .put("nodeId", client.nodeId)
                    .put("deviceType", client.deviceType)
                    .put("deviceModel", client.deviceModel)
                    .put("firmwareVersion", client.firmwareVersion)
                    .put("lastLoginAt", client.lastLoginAt)
                    .put("lastLeavedAt", client.lastLeavedAt)
                    .put("createdAt", client.createdAt)
                )
                .put("subscriptions", JsonArray(subscriptions.map { sub ->
                    JsonObject()
                        .put("topicFilter", sub.topicFilter)
                        .put("qos", sub.qos)
                        .put("noLocal", sub.noLocal)
                        .put("retainAsPublished", sub.retainAsPublished)
                        .put("retainHandling", sub.retainHandling)
                        .put("createdAt", sub.createdAt)
                }))

            ctx.response()
                .putHeader("content-type", "application/json")
                .end(JsonResponse.success(data).encode())
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error getting device: ${ctx.pathParam("clientId")}", e)
            ctx.response()
                .setStatusCode(500)
                .putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleKickDevice(ctx: RoutingContext, vertx: Vertx) {
        val clientId = ctx.pathParam("clientId")
        ClientManagementRequests.kick(vertx, clientId)
        logger.info("Device kicked via API: {}", clientId)
        ctx.response().putHeader("content-type", "application/json")
            .end(JsonResponse.success(JsonObject().put("clientId", clientId)).encode())
    }
}
