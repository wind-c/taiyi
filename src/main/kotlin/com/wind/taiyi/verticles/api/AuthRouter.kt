package com.wind.taiyi.verticles.api

import com.wind.taiyi.exception.rethrowIfCancelledOrOverloaded
import com.wind.taiyi.Application
import com.wind.taiyi.auth.UserRoles
import com.wind.taiyi.auth.CredentialWritePolicy
import com.wind.taiyi.storage.AuthDataManager
import com.wind.taiyi.verticles.api.handler.JsonResponse
import io.vertx.core.Vertx
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.Router
import io.vertx.ext.web.RoutingContext
import io.vertx.kotlin.coroutines.coroutineRouter
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.withTimeout
import org.slf4j.LoggerFactory
import com.wind.taiyi.common.TimeConstant.STORAGE_ACCESS_TIMEOUT

/**
 * User authentication API router
 * Provides user CRUD operations for management
 */
object AuthRouter {
    private val logger = LoggerFactory.getLogger(AuthRouter::class.java)

    fun create(vertx: Vertx, authDataManager: AuthDataManager, scope: CoroutineScope): Router {
        val router = Router.router(vertx)
        scope.coroutineRouter {
            // GET /users - List all users
            router.get("/users").coHandler { ctx -> handleListUsers(ctx) }
            // POST /users - Create a new user
            router.post("/users").coHandler { ctx -> handleCreateUser(ctx, authDataManager) }
            // PUT /users/:username - Update user password or roles
            router.put("/users/:username").coHandler { ctx -> handleUpdateUser(ctx, authDataManager) }
            // DELETE /users/:username - Delete user
            router.delete("/users/:username").coHandler { ctx -> handleDeleteUser(ctx, authDataManager) }
        }
        return router
    }

    private suspend fun handleListUsers(ctx: RoutingContext) {
        try {
            val users = awaitApiStorage { Application.storageManager.loginAuthStorage.getAllUsers() }

            val data = JsonArray(users.sortedByDescending { it.createdAt }.map { user ->
                JsonObject()
                    .put("username", user.username)
                    .put("isActive", user.isActive)
                    .put("createdAt", user.createdAt)
                    .put("lastLoginAt", user.lastLoginAt)
                    .put("roles", JsonArray(user.roles.orEmpty().sorted()))
            })

            ctx.response()
                .putHeader("content-type", "application/json")
                .end(JsonResponse.success(data).encode())
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error listing users", e)
            ctx.response()
                .setStatusCode(500)
                .putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleCreateUser(ctx: RoutingContext, authDataManager: AuthDataManager) {
        try {
            val body = ctx.body().asJsonObject()
            val username = body.getValue("username") as? String ?: ""
            val password = body.getValue("password") as? String ?: ""
            val roles = parseRoles(ctx, body) ?: return

            if (!validateCredential(ctx, "username") { CredentialWritePolicy.requireUsername(username) }) return
            if (!validateCredential(ctx, "password") { CredentialWritePolicy.requirePassword(password) }) return

            val existingUser = withTimeout(STORAGE_ACCESS_TIMEOUT) {
                awaitApiStorage { Application.storageManager.loginAuthStorage.getUser(username) }
            }
            if (existingUser != null) {
                ctx.response().setStatusCode(409).putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Conflict", "User already exists: $username").encode())
                return
            }

            val success = authDataManager.createUser(username, password, roles)
            if (success) {
                logger.info("User created via API: $username")
                ctx.response().setStatusCode(201).putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("username", username)).encode())
            } else {
                ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Failed to create user").encode())
            }
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error creating user", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private suspend fun handleUpdateUser(ctx: RoutingContext, authDataManager: AuthDataManager) {
        try {
            val username = ctx.pathParam("username")
            val body = ctx.body().asJsonObject()
            val changesPassword = body.containsKey("password")
            val changesRoles = body.containsKey("roles")
            if (changesPassword == changesRoles) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("user", "Provide exactly one of password or roles").encode())
                return
            }
            val newPassword = body.getValue("password") as? String ?: ""
            val roles = if (changesRoles) parseRoles(ctx, body) ?: return else null

            if (changesPassword && !validateCredential(ctx, "password") {
                CredentialWritePolicy.requirePassword(newPassword)
            }) return

            val existingUser = withTimeout(STORAGE_ACCESS_TIMEOUT) {
                awaitApiStorage { Application.storageManager.loginAuthStorage.getUser(username) }
            }
            if (existingUser == null) {
                ctx.response().setStatusCode(404).putHeader("content-type", "application/json")
                    .end(JsonResponse.notFound("User: $username").encode())
                return
            }

            if (roles != null) {
                if (!authDataManager.updateUserRoles(existingUser, roles)) {
                    ctx.response().setStatusCode(409).putHeader("content-type", "application/json")
                        .end(JsonResponse.error("Conflict", "User changed during role update").encode())
                    return
                }
            } else {
                authDataManager.updateUserPassword(existingUser, newPassword)
            }

            logger.info("User {} updated via API: {}", if (changesRoles) "roles" else "password", username)
            ctx.response().putHeader("content-type", "application/json")
                .end(JsonResponse.success(JsonObject().put("username", username)).encode())
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error updating user: ${ctx.pathParam("username")}", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }

    private inline fun validateCredential(ctx: RoutingContext, field: String, validate: () -> Unit): Boolean =
        try {
            validate()
            true
        } catch (invalid: IllegalArgumentException) {
            ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                .end(JsonResponse.validationError(field, requireNotNull(invalid.message)).encode())
            false
        }

    private fun parseRoles(ctx: RoutingContext, body: JsonObject): Set<String>? {
        if (!body.containsKey("roles")) return setOf(UserRoles.CLIENT)
        return try {
            UserRoles.parse(body.getValue("roles"))
        } catch (invalid: IllegalArgumentException) {
            ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                .end(JsonResponse.validationError("roles", requireNotNull(invalid.message)).encode())
            null
        }
    }

    private suspend fun handleDeleteUser(ctx: RoutingContext, authDataManager: AuthDataManager) {
        try {
            val username = ctx.pathParam("username")
            val existingUser = withTimeout(STORAGE_ACCESS_TIMEOUT) {
                awaitApiStorage { Application.storageManager.loginAuthStorage.getUser(username) }
            }
            if (existingUser == null) {
                ctx.response().setStatusCode(404).putHeader("content-type", "application/json")
                    .end(JsonResponse.notFound("User: $username").encode())
                return
            }

            val success = authDataManager.deactivateUser(username)
            if (success) {
                logger.info("User deactivated via API: $username")
                ctx.response().putHeader("content-type", "application/json")
                    .end(JsonResponse.success(JsonObject().put("username", username)).encode())
            } else {
                ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Failed to deactivate user").encode())
            }
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error deleting user: ${ctx.pathParam("username")}", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Internal server error", e.message).encode())
        }
    }
}
