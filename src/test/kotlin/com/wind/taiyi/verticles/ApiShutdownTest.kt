package com.wind.taiyi.verticles

import com.wind.taiyi.Application
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.common.TimeConstant.STORAGE_ACCESS_TIMEOUT
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.verticles.api.ApiServerVerticle
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.Context
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpMethod
import io.vertx.core.json.JsonObject
import io.vertx.ext.auth.JWTOptions
import io.vertx.ext.auth.PubSecKeyOptions
import io.vertx.ext.auth.jwt.JWTAuth
import io.vertx.ext.auth.jwt.JWTAuthOptions
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.junit.jupiter.api.Test
import java.net.ServerSocket
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

class ApiShutdownTest {
    @ParameterizedTest
    @ValueSource(strings = ["/api/bootstrap/admin", "/api/auth/users", "/api/acl/publish", "/api/acl/subscribe"])
    fun `undeploy drains user and ACL writes without blocking the event loop`(path: String) = runBlocking<Unit> {
        val vertx = Vertx.vertx()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val client = WebClient.create(vertx)
        val port = ServerSocket(0).use { it.localPort }
        val storage = mockk<StorageManager>(relaxed = true)
        val users = storage.loginAuthStorage
        every { users.getUserById("authorization-admin-id") } returns administrator()
        val publishAcl = storage.publishAclStorage
        val subscribeAcl = storage.subscribeAclStorage
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val ranOnWorker = AtomicBoolean(false)
        val finished = AtomicBoolean(false)
        fun holdWrite() {
            ranOnWorker.set(Context.isOnWorkerThread())
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            finished.set(true)
        }
        every { users.getUser("new-admin") } returns null
        every { users.saveUser(any()) } answers { holdWrite() }
        every { users.createBootstrapUserIfEmpty(any()) } answers { holdWrite(); true }
        every { publishAcl.saveAclRule(any()) } answers { holdWrite() }
        every { subscribeAcl.saveAclRule(any()) } answers { holdWrite() }
        Application.storageManager = storage
        Application.config = TaiyiConfig.fromJson(JsonObject())
        try {
            val secret = "api-owned-write-test-secret"
            val token = JWTAuth.create(vertx, JWTAuthOptions().addPubSecKey(PubSecKeyOptions()
                .setAlgorithm("HS256").setBuffer(Buffer.buffer(secret))))
                .generateToken(administratorClaims(), JWTOptions()
                    .setAlgorithm("HS256").setIssuer("taiyi-mqtt-broker")
                    .setAudience(listOf("taiyi-clients")).setExpiresInSeconds(3600))
            val deployment = vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(
                JsonObject().put("port", port).put("jwt", JsonObject().put("secret", secret))
            )).coAwait()
            scope.async {
                runCatching {
                    client.post(port, "127.0.0.1", path).putHeader("authorization", "Bearer $token")
                        .sendJsonObject(JsonObject().put("username", "new-admin").put("password", "test-password")
                            .put("clientId", "new-client").put("topicPattern", "sensor/#").put("allowed", true)).coAwait()
                }
            }
            withTimeout(5_000) { entered.await() }
            assertTrue(ranOnWorker.get(), "User and ACL writes must run on a worker")
            val stopping = scope.async { vertx.undeploy(deployment).coAwait() }
            assertNull(withTimeoutOrNull(150) { stopping.await(); true },
                "An entered mutation remains owned until its physical completion")
            assertFalse(finished.get())
            release.countDown()
            withTimeout(5_000) { stopping.await() }
            assertTrue(finished.get())
            when (path) {
                "/api/bootstrap/admin" -> verify(exactly = 1) { users.createBootstrapUserIfEmpty(any()) }
                "/api/acl/publish" -> verify(exactly = 1) { publishAcl.saveAclRule(any()) }
                "/api/acl/subscribe" -> verify(exactly = 1) { subscribeAcl.saveAclRule(any()) }
                else -> verify(exactly = 1) { users.saveUser(any()) }
            }
        } finally {
            release.countDown()
            scope.cancel()
            client.close()
            vertx.close().coAwait()
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["actions", "connectors"])
    fun `shutdown during a reference check does not start the subsequent delete`(resource: String) = runBlocking<Unit> {
        val vertx = Vertx.vertx()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val client = vertx.createHttpClient()
        val port = ServerSocket(0).use { it.localPort }
        val storage = mockk<StorageManager>(relaxed = true)
        val actions = storage.actionConfigStorage
        every { storage.loginAuthStorage.getUserById("authorization-admin-id") } returns administrator()
        val connectors = storage.connectorConfigStorage
        val rules = storage.ruleStorage
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val deleted = AtomicBoolean(false)
        every { actions.getActionConfig("target") } returns mockk(relaxed = true)
        every { connectors.getConnectorConfig("target") } returns mockk(relaxed = true)
        every { rules.getAllRules() } answers {
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            emptyList()
        }
        every { actions.getAllActionConfigs() } answers {
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            emptyList()
        }
        every { actions.deleteActionConfig("target") } answers { deleted.set(true); false }
        every { connectors.deleteConnectorConfig("target") } answers { deleted.set(true); false }
        Application.storageManager = storage
        Application.config = TaiyiConfig.fromJson(JsonObject())
        try {
            val token = JWTAuth.create(vertx, JWTAuthOptions().addPubSecKey(PubSecKeyOptions()
                .setAlgorithm("HS256").setBuffer(Buffer.buffer("api-shutdown-test-secret"))))
                .generateToken(administratorClaims(), JWTOptions()
                    .setAlgorithm("HS256").setIssuer("taiyi-mqtt-broker")
                    .setAudience(listOf("taiyi-clients")).setExpiresInSeconds(3600))
            val deployment = vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(
                JsonObject().put("port", port).put("jwt", JsonObject().put("secret", "api-shutdown-test-secret"))
            )).coAwait()
            scope.async {
                runCatching {
                    client.request(HttpMethod.DELETE, port, "127.0.0.1", "/api/$resource/target").coAwait()
                        .putHeader("authorization", "Bearer $token").send().coAwait()
                }
            }
            withTimeout(5_000) { entered.await() }
            val stopping = scope.async { vertx.undeploy(deployment).coAwait() }
            assertNull(withTimeoutOrNull(200) { stopping.await(); true })
            release.countDown()
            withTimeout(5_000) { stopping.await() }
            assertFalse(deleted.get(), "Cancellation during reference checks must prevent starting a delete")
        } finally {
            release.countDown()
            scope.cancel()
            client.close().coAwait()
            vertx.close().coAwait()
        }
    }

    @Test
    fun `undeploy cancels a metrics request when Prometheus never responds`() = runBlocking<Unit> {
        val vertx = Vertx.vertx()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val client = vertx.createHttpClient()
        val entered = CompletableDeferred<Unit>()
        val respond = AtomicBoolean(false)
        val pending = java.util.concurrent.CopyOnWriteArrayList<io.vertx.core.http.HttpServerResponse>()
        val prometheus = vertx.createHttpServer().requestHandler { request ->
            pending += request.response()
            entered.complete(Unit)
            if (respond.get()) request.response().end()
        }.listen(0, "127.0.0.1").coAwait()
        val port = ServerSocket(0).use { it.localPort }
        val storage = mockk<StorageManager>(relaxed = true)
        every { storage.loginAuthStorage.getUserById("authorization-admin-id") } returns administrator()
        Application.storageManager = storage
        Application.config = TaiyiConfig.fromJson(JsonObject().put("metrics", JsonObject()
            .put("host", "127.0.0.1").put("port", prometheus.actualPort())))
        try {
            val token = JWTAuth.create(vertx, JWTAuthOptions().addPubSecKey(PubSecKeyOptions()
                .setAlgorithm("HS256").setBuffer(Buffer.buffer("api-shutdown-test-secret"))))
                .generateToken(administratorClaims(), JWTOptions()
                    .setAlgorithm("HS256").setIssuer("taiyi-mqtt-broker")
                    .setAudience(listOf("taiyi-clients")).setExpiresInSeconds(3600))
            val deployment = vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(
                JsonObject().put("port", port).put("jwt", JsonObject().put("secret", "api-shutdown-test-secret"))
            )).coAwait()
            scope.async {
                runCatching {
                    client.request(HttpMethod.GET, port, "127.0.0.1", "/api/metrics/summary").coAwait()
                        .putHeader("authorization", "Bearer $token").send().coAwait()
                }
            }
            withTimeout(5_000) { entered.await() }
            withTimeout(2_000) { vertx.undeploy(deployment).coAwait() }
            val rebound = vertx.createNetServer().connectHandler { it.close() }.listen(port, "127.0.0.1").coAwait()
            rebound.close().coAwait()
        } finally {
            respond.set(true)
            pending.forEach { it.end() }
            scope.cancel()
            client.close().coAwait()
            prometheus.close().coAwait()
            vertx.close().coAwait()
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `undeploy waits for an entered HTTP storage worker and releases the listening port`(timedRoute: Boolean) = runBlocking {
        val vertx = Vertx.vertx()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val client = vertx.createHttpClient()
        val port = ServerSocket(0).use { it.localPort }
        val storage = mockk<StorageManager>(relaxed = true)
        val userStorage = storage.loginAuthStorage
        every { userStorage.getUserById("authorization-admin-id") } returns administrator()
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val completed = AtomicBoolean(false)
        if (timedRoute) {
            every { userStorage.getUser("waiting-admin") } answers {
                entered.complete(Unit)
                check(release.await(10, TimeUnit.SECONDS))
                completed.set(true)
                null
            }
        } else {
            every { userStorage.createBootstrapUserIfEmpty(any()) } answers {
                entered.complete(Unit)
                check(release.await(10, TimeUnit.SECONDS))
                completed.set(true)
                true
            }
        }
        Application.storageManager = storage
        Application.config = TaiyiConfig.fromJson(JsonObject())
        try {
            val token = JWTAuth.create(vertx, JWTAuthOptions().addPubSecKey(PubSecKeyOptions()
                .setAlgorithm("HS256").setBuffer(Buffer.buffer("api-shutdown-test-secret"))))
                .generateToken(administratorClaims(), JWTOptions()
                    .setAlgorithm("HS256").setIssuer("taiyi-mqtt-broker")
                    .setAudience(listOf("taiyi-clients")).setExpiresInSeconds(3600))
            val deployment = vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(
                JsonObject().put("port", port).put("jwt", JsonObject().put("secret", "api-shutdown-test-secret"))
            )).coAwait()
            val request = scope.async {
                runCatching {
                    val path = if (timedRoute) "/api/auth/users" else "/api/bootstrap/admin"
                    client.request(HttpMethod.POST, port, "127.0.0.1", path).coAwait()
                        .putHeader("content-type", "application/json")
                        .putHeader("authorization", "Bearer $token")
                        .send(Buffer.buffer(JsonObject().put("username", "waiting-admin")
                            .put("password", "valid-test-password").encode())).coAwait()
                }
            }
            withTimeout(5_000) { entered.await() }
            if (timedRoute) delay(STORAGE_ACCESS_TIMEOUT + 200)
            val stopping = scope.async { vertx.undeploy(deployment).coAwait() }
            assertNull(withTimeoutOrNull(200) { stopping.await(); true },
                "HTTP shutdown must keep ownership of its physical storage worker")
            release.countDown()
            withTimeout(5_000) { stopping.await() }
            assertTrue(completed.get())
            if (timedRoute) verify(exactly = 0) { userStorage.saveUser(any()) }
            val rebound = vertx.createNetServer().connectHandler { it.close() }.listen(port, "127.0.0.1").coAwait()
            rebound.close().coAwait()
            request.cancel()
        } finally {
            release.countDown()
            scope.cancel()
            client.close().coAwait()
            vertx.close().coAwait()
        }
    }

    private fun administrator() = LoginAuthRecord("authorization-admin", "unused",
        id = "authorization-admin-id", roles = setOf("admin"))

    private fun administratorClaims() = JsonObject().put("sub", "authorization-admin-id")
        .put("username", "authorization-admin")
}
