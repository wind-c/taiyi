package com.wind.taiyi.verticles

import com.wind.taiyi.Application
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.exception.ErrorCode
import com.wind.taiyi.exception.TaiyiException
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.utils.BlockingTaskRejectedException
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.api.ApiServerVerticle
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpMethod
import io.vertx.core.json.JsonObject
import io.vertx.ext.auth.JWTOptions
import io.vertx.ext.auth.PubSecKeyOptions
import io.vertx.ext.auth.jwt.JWTAuth
import io.vertx.ext.auth.jwt.JWTAuthOptions
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.net.ServerSocket
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class ApiBlockingOverloadTest {
    @ParameterizedTest
    @ValueSource(strings = ["/api/auth/users", "/api/devices/rejected", "/api/actions/rejected", "/api/bootstrap/admin",
        "/api/auth", "/api/acl/publish", "/api/acl/subscribe"])
    fun `saturated storage returns retryable errors without touching storage and recovers`(path: String) = runBlocking<Unit> {
        val vertx = Vertx.vertx()
        vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
        val client = WebClient.create(vertx)
        val port = ServerSocket(0).use { it.localPort }
        val storage = mockk<StorageManager>(relaxed = true)
        val users = storage.loginAuthStorage
        every { users.getUserById("authorization-admin-id") } returns LoginAuthRecord(
            "authorization-admin", "unused", id = "authorization-admin-id", roles = setOf("admin"))
        val devices = storage.clientStorage
        val actions = storage.actionConfigStorage
        val publishAcl = storage.publishAclStorage
        val subscribeAcl = storage.subscribeAclStorage
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        every { devices.getClient("holding") } answers {
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            null
        }
        every { users.getAllUsers() } returns emptyList()
        every { devices.getClient("rejected") } returns null
        every { actions.getActionConfig("rejected") } returns null
        every { users.getUser("existing-admin") } returns LoginAuthRecord("existing-admin", "unused")
        Application.storageManager = storage
        Application.config = TaiyiConfig.fromJson(JsonObject())
        try {
            val secret = "api-blocking-overload-test-secret"
            val token = JWTAuth.create(vertx, JWTAuthOptions().addPubSecKey(PubSecKeyOptions()
                .setAlgorithm("HS256").setBuffer(Buffer.buffer(secret))))
                .generateToken(JsonObject().put("sub", "authorization-admin-id")
                    .put("username", "authorization-admin"), JWTOptions()
                    .setAlgorithm("HS256").setIssuer("taiyi-mqtt-broker")
                    .setAudience(listOf("taiyi-clients")).setExpiresInSeconds(3600))
            vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(
                JsonObject().put("port", port).put("jwt", JsonObject().put("secret", secret))
            )).coAwait()

            val holdingRequest = async {
                runCatching {
                    client.get(port, "127.0.0.1", "/api/devices/holding")
                        .putHeader("authorization", "Bearer $token").send().coAwait()
                }
            }
            withTimeout(5_000) { entered.await() }

            suspend fun request(): HttpResponse<Buffer> {
                val post = path in listOf("/api/bootstrap/admin", "/api/auth", "/api/acl/publish", "/api/acl/subscribe")
                val request = client.request(
                    if (post) HttpMethod.POST else HttpMethod.GET,
                    port, "127.0.0.1", path
                ).putHeader("authorization", "Bearer $token")
                return if (post) {
                    request.sendJsonObject(JsonObject().put("username", "existing-admin")
                        .put("password", "valid-test-password").put("clientId", "rejected")
                        .put("topicPattern", "sensor/#").put("allowed", true)).coAwait()
                } else {
                    request.send().coAwait()
                }
            }

            val rejected = withTimeout(2_000) { request() }
            assertOverloaded(rejected)
            verify(exactly = 0) { users.getAllUsers() }
            verify(exactly = 0) { devices.getClient("rejected") }
            verify(exactly = 0) { actions.getActionConfig("rejected") }
            verify(exactly = 0) { users.getUser("existing-admin") }
            verify(exactly = 0) { users.saveUser(any()) }
            verify(exactly = 0) { users.createBootstrapUserIfEmpty(any()) }
            verify(exactly = 0) { publishAcl.saveAclRule(any()) }
            verify(exactly = 0) { subscribeAcl.saveAclRule(any()) }

            release.countDown()
            assertEquals(404, withTimeout(5_000) { holdingRequest.await() }.getOrThrow().statusCode())
            val recovered = withTimeout(5_000) { request() }
            val expectedStatus = when (path) {
                "/api/auth/users" -> 200
                "/api/bootstrap/admin" -> 409
                "/api/auth" -> 401
                "/api/acl/publish", "/api/acl/subscribe" -> 201
                else -> 404
            }
            assertEquals(expectedStatus, recovered.statusCode())
        } finally {
            release.countDown()
            client.close()
            vertx.close().coAwait()
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["actions", "connectors"])
    fun `wrapped rejection during a reference check prevents the subsequent delete`(resource: String) = runBlocking<Unit> {
        val vertx = Vertx.vertx()
        vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
        val client = WebClient.create(vertx)
        val port = ServerSocket(0).use { it.localPort }
        val storage = mockk<StorageManager>(relaxed = true)
        val actions = storage.actionConfigStorage
        val connectors = storage.connectorConfigStorage
        val rules = storage.ruleStorage
        val users = storage.loginAuthStorage
        every { users.getUserById("authorization-admin-id") } returns LoginAuthRecord(
            "authorization-admin", "unused", id = "authorization-admin-id", roles = setOf("admin"))
        every { actions.getActionConfig("target") } returns mockk(relaxed = true)
        every { connectors.getConnectorConfig("target") } returns mockk(relaxed = true)
        every { rules.getAllRules() } throws IllegalStateException("Wrapped rejection", BlockingTaskRejectedException())
        every { actions.getAllActionConfigs() } throws IllegalStateException("Wrapped rejection", BlockingTaskRejectedException())
        every { users.createBootstrapUserIfEmpty(any()) } throws TaiyiException(
            ErrorCode.STORAGE_ERROR, "Wrapped storage error",
            IllegalStateException("Wrapped rejection", BlockingTaskRejectedException())
        )
        Application.storageManager = storage
        Application.config = TaiyiConfig.fromJson(JsonObject())
        try {
            val secret = "api-blocking-overload-test-secret"
            val token = JWTAuth.create(vertx, JWTAuthOptions().addPubSecKey(PubSecKeyOptions()
                .setAlgorithm("HS256").setBuffer(Buffer.buffer(secret))))
                .generateToken(JsonObject().put("sub", "authorization-admin-id")
                    .put("username", "authorization-admin"), JWTOptions()
                    .setAlgorithm("HS256").setIssuer("taiyi-mqtt-broker")
                    .setAudience(listOf("taiyi-clients")).setExpiresInSeconds(3600))
            vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(
                JsonObject().put("port", port).put("jwt", JsonObject().put("secret", secret))
            )).coAwait()

            val response = withTimeout(5_000) {
                client.delete(port, "127.0.0.1", "/api/$resource/target")
                    .putHeader("authorization", "Bearer $token").send().coAwait()
            }
            assertOverloaded(response)
            verify(exactly = 0) { actions.deleteActionConfig(any()) }
            verify(exactly = 0) { connectors.deleteConnectorConfig(any()) }

            // Bootstrap has no local fallback catch, so the global handler must inspect the cause chain too.
            val bootstrap = withTimeout(5_000) {
                client.post(port, "127.0.0.1", "/api/bootstrap/admin")
                    .sendJsonObject(JsonObject().put("username", "wrapped-admin")
                        .put("password", "valid-test-password")).coAwait()
            }
            assertOverloaded(bootstrap)
            verify(exactly = 0) { users.saveUser(any()) }
        } finally {
            client.close()
            vertx.close().coAwait()
        }
    }

    private fun assertOverloaded(response: HttpResponse<Buffer>) {
        assertEquals(503, response.statusCode())
        assertEquals("1", response.getHeader("Retry-After"))
        val error = response.bodyAsJsonObject()
        assertFalse(error.getBoolean("success"))
        assertEquals(1005, error.getInteger("errorCode"))
        assertEquals("SERVICE_OVERLOADED", error.getString("errorType"))
        assertEquals("Service is overloaded, retry later", error.getString("message"))
        assertTrue(error.getLong("timestamp") > 0)
    }
}
