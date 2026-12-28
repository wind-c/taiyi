package com.wind.taiyi.verticles

import com.wind.taiyi.Application
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.SessionOwnerHeaders
import com.wind.taiyi.common.TimeConstant
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.ClientRecord
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.ignite.IgniteClientStorage
import com.wind.taiyi.storage.ignite.IgniteLoginAuthStorage
import com.wind.taiyi.utils.BlockingTaskRejectedException
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.api.ApiServerVerticle
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.vertx.core.DeploymentOptions
import io.vertx.core.Context
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.apache.ignite.IgniteLock
import org.apache.ignite.configuration.CacheConfiguration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import org.junit.jupiter.params.provider.ValueSource
import java.net.ServerSocket
import java.util.Base64
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

class ClientManagementResultTest {
    @Test
    fun `kicking a client absent from storage returns not found instead of success`() = withApi {
        val response = kick("absent-client")

        assertEquals(404, response.statusCode())
        assertFalse(response.bodyAsJsonObject().getBoolean("success"))
    }

    @Test
    fun `kicking a stored online client without its connection handler returns unavailable`() = withApi {
        every { clientCache.get("unreachable-client") } returns ownedClient(
            "unreachable-client", true, "missing-node")

        val response = kick("unreachable-client")

        assertEquals(503, response.statusCode())
        assertFalse(response.bodyAsJsonObject().getBoolean("success"))
    }

    @Test
    fun `device kick alias returns not found for an absent client instead of success`() = withApi {
        val response = withTimeout(5_000) {
            client.post(port, "127.0.0.1", "/api/devices/absent-client/kick")
                .putHeader("Authorization", "Bearer ${administratorToken()}").send().coAwait()
        }

        assertEquals(404, response.statusCode())
        assertFalse(response.bodyAsJsonObject().getBoolean("success"))
    }

    @ParameterizedTest
    @MethodSource("failedKickRequests")
    fun `both kick routes preserve missing unavailable and storage failure outcomes`(
        prefix: String,
        scenario: String,
        expectedStatus: Int
    ) = withApi {
        arrangeClientLookup(scenario)

        val response = kick("managed-client", prefix)

        assertEquals(expectedStatus, response.statusCode(), "$prefix must preserve the $scenario outcome")
        assertFalse(response.bodyAsJsonObject().getBoolean("success"))
    }

    @Test
    fun `status for a client absent from storage returns not found instead of a server error`() = withApi {
        val response = withTimeout(5_000) {
            client.get(port, "127.0.0.1", "/api/user/absent-client/status")
                .putHeader("Authorization", "Bearer ${administratorToken()}").send().coAwait()
        }

        assertEquals(404, response.statusCode())
        assertFalse(response.bodyAsJsonObject().getBoolean("success"))
    }

    @ParameterizedTest
    @MethodSource("statusOutcomes")
    fun `status distinguishes offline clients from owner and storage failures`(
        scenario: String,
        expectedStatus: Int
    ) = withApi {
        arrangeClientLookup(scenario)

        val response = status("managed-client")

        assertEquals(expectedStatus, response.statusCode(), "Status must preserve the $scenario outcome")
        val body = response.bodyAsJsonObject()
        if (expectedStatus == 200) {
            assertEquals("managed-client", body.getString("clientId"))
            assertFalse(body.getBoolean("online"))
        } else {
            assertFalse(body.getBoolean("success"))
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["status", "user-kick", "device-kick"])
    fun `lookup timeout retains physical work and prevents late commands before recovering`(endpoint: String) = withApi {
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val physicalFinished = AtomicBoolean(false)
        val owner = "timed-out-owner"
        val commands = observeClientCommands(owner)
        every { clientCache.get("timed-out-client") } answers {
            entered.complete(Unit)
            try {
                check(release.await(10, TimeUnit.SECONDS))
                ownedClient("timed-out-client", true, owner)
            } finally {
                physicalFinished.set(true)
            }
        }
        coroutineScope {
            val pending = async { managementRequest(endpoint, "timed-out-client") }
            try {
                withTimeout(5_000) { entered.await() }
                assertNull(withTimeoutOrNull(TimeConstant.STORAGE_ACCESS_TIMEOUT + 200) { pending.await() },
                    "The caller must retain ownership until the native lookup physically finishes")
                assertFalse(physicalFinished.get())
                release.countDown()

                val response = withTimeout(5_000) { pending.await() }

                assertEquals(504, response.statusCode())
                assertFalse(response.bodyAsJsonObject().getBoolean("success"))
                assertTrue(physicalFinished.get())
                assertEquals(0, commands.get(), "An expired lookup must not dispatch a late kick or status command")
                verify(exactly = 0) { clientCache.put(any(), any()) }
                val recovered = managementRequest(endpoint, "absent-after-timeout")
                assertEquals(404, recovered.statusCode())
                assertFalse(recovered.bodyAsJsonObject().getBoolean("success"))
            } finally {
                release.countDown()
                withContext(NonCancellable) { withTimeout(10_000) { pending.await() } }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["status", "user-kick", "device-kick"])
    fun `shared storage saturation rejects management requests and recovers after physical lookup`(
        endpoint: String
    ) = withApi(maxConcurrent = 1) {
        assertEquals(404, managementRequest(endpoint, "warm-missing-client").statusCode())
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val onWorker = AtomicBoolean(false)
        val closedClient = closedRuntimeRecord("held-client")
        every { clientCache.get("held-client") } answers {
            onWorker.set(Context.isOnWorkerThread())
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            closedClient
        }
        coroutineScope {
            val pending = async { managementRequest(endpoint, "held-client") }
            try {
                withTimeout(5_000) { entered.await() }

                val rejected = managementRequest(endpoint, "rejected-client")

                assertEquals(503, rejected.statusCode())
                assertFalse(rejected.bodyAsJsonObject().getBoolean("success"))
                assertEquals("1", rejected.getHeader("Retry-After"))
                verify(exactly = 0) { clientCache.get("rejected-client") }
                assertTrue(onWorker.get())
                release.countDown()
                val completed = withTimeout(5_000) { pending.await() }
                assertEquals(if (endpoint == "status") 200 else 404, completed.statusCode())
                assertEquals(404, managementRequest(endpoint, "recovered-client").statusCode())
                verify(exactly = 1) { clientCache.get("recovered-client") }
                verify(exactly = 0) { clientCache.put(any(), any()) }
            } finally {
                release.countDown()
                withContext(NonCancellable) { withTimeout(10_000) { pending.await() } }
            }
        }
    }

    @Test
    fun `undeploy owns a physical client lookup and prevents late commands or successful status`() = withApi(maxConcurrent = 1) {
        assertEquals(404, status("warm-missing-client").statusCode())
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val physicalFinished = AtomicBoolean(false)
        val onWorker = AtomicBoolean(false)
        val context = vertx.orCreateContext
        val owner = "cancelled-owner"
        val commands = observeClientCommands(owner)
        every { clientCache.get("stopping-client") } answers {
            onWorker.set(Context.isOnWorkerThread())
            entered.complete(Unit)
            try {
                check(release.await(10, TimeUnit.SECONDS))
                ownedClient("stopping-client", true, owner)
            } finally {
                physicalFinished.set(true)
            }
        }
        coroutineScope {
            val pending = async { runCatching { status("stopping-client") } }
            var stopping: Deferred<Unit>? = null
            try {
                withTimeout(5_000) { entered.await() }
                val heartbeat = CompletableDeferred<Unit>()
                context.runOnContext { heartbeat.complete(Unit) }
                withTimeout(1_000) { heartbeat.await() }
                val stop = async { vertx.undeploy(deployment).coAwait(); Unit }
                stopping = stop

                assertNull(withTimeoutOrNull(150) { stop.await(); true })
                assertFalse(physicalFinished.get())
                assertTrue(onWorker.get())
                val rejected = withContext(context.dispatcher()) {
                    runCatching { context.awaitBlockingUnordered { 42 } }
                }
                assertTrue(rejected.exceptionOrNull() is BlockingTaskRejectedException,
                    "Cancelling the HTTP owner must not release the physical lookup's capacity")
                release.countDown()

                withTimeout(5_000) { stop.await() }

                assertTrue(physicalFinished.get())
                assertEquals(0, commands.get(), "A cancelled lookup must not send a command to the client owner")
                verify(exactly = 0) { clientCache.put(any(), any()) }
                val response = withTimeout(5_000) { pending.await() }.getOrNull()
                assertTrue(response == null || response.statusCode() != 200, "Stopped requests cannot return late success")
                assertEquals(42, withContext(context.dispatcher()) { context.awaitBlockingUnordered { 42 } })
            } finally {
                release.countDown()
                withContext(NonCancellable) {
                    withTimeout(10_000) {
                        stopping?.await()
                        pending.await()
                    }
                }
            }
        }
    }

    private fun withApi(maxConcurrent: Int = 2, test: suspend Fixture.() -> Unit) = runBlocking<Unit> {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousCluster = Application.isCluster
        val clientIgnite = mockk<Ignite>()
        val clientCache = mockk<IgniteCache<String, ClientRecord>>()
        every { clientIgnite.getOrCreateCache(any<CacheConfiguration<String, ClientRecord>>()) } returns clientCache
        every { clientCache.get(any<String>()) } returns null
        val clients = IgniteClientStorage(clientIgnite,
            CacheConfig.fromJson(JsonObject().put("name", CacheName.CLIENTS)))

        val authIgnite = mockk<Ignite>()
        val authCache = mockk<IgniteCache<String, LoginAuthRecord>>()
        every { authIgnite.getOrCreateCache(any<CacheConfiguration<String, LoginAuthRecord>>()) } answers {
            val configuration = firstArg<CacheConfiguration<String, LoginAuthRecord>>()
            every { authCache.getConfiguration(any<Class<CacheConfiguration<String, LoginAuthRecord>>>()) } returns configuration
            authCache
        }
        every { authIgnite.reentrantLock(any(), any(), any(), any()) } returns mockk<IgniteLock>()
        every { authCache.get("admin-id") } returns LoginAuthRecord(
            username = "operator", password = "unused", id = "admin-id", roles = setOf("admin"))
        val users = IgniteLoginAuthStorage(authIgnite,
            CacheConfig.fromJson(JsonObject().put("name", CacheName.LOGIN_AUTH)))
        val storageManager = mockk<StorageManager>()
        every { storageManager.clientStorage } returns clients
        every { storageManager.loginAuthStorage } returns users

        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(2))
        vertx.configureBlockingTasks(maxConcurrent = maxConcurrent, maxQueued = 0)
        val client = WebClient.create(vertx)
        Application.storageManager = storageManager
        Application.config = TaiyiConfig.fromJson(JsonObject())
        Application.nodeId = "client-management-result-test"
        Application.isCluster = false
        try {
            val port = ServerSocket(0).use { it.localPort }
            val config = JsonObject().put("port", port).put("jwt", JsonObject().put("secret", SECRET))
            val deployment = withTimeout(10_000) {
                vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(config)).coAwait()
            }
            Fixture(vertx, client, port, deployment, clientCache).test()
        } finally {
            try {
                withContext(NonCancellable) {
                    try {
                        client.close()
                    } finally {
                        withTimeout(10_000) { vertx.close().coAwait() }
                    }
                }
            } finally {
                previousStorage?.let { Application.storageManager = it }
                previousConfig?.let { Application.config = it }
                previousNode?.let { Application.nodeId = it }
                Application.isCluster = previousCluster
            }
        }
    }

    private class Fixture(
        val vertx: Vertx,
        val client: WebClient,
        val port: Int,
        val deployment: String,
        val clientCache: IgniteCache<String, ClientRecord>
    ) {
        fun observeClientCommands(owner: String): AtomicInteger {
            val commands = AtomicInteger()
            val addresses = setOf(EventBusAddress.clientKickAddr(owner), EventBusAddress.clientStatusAddr(owner))
            vertx.eventBus().addOutboundInterceptor<Any> { delivery ->
                if (delivery.message().address() in addresses) commands.incrementAndGet()
                delivery.next()
            }
            return commands
        }

        suspend fun arrangeClientLookup(scenario: String) {
            when (scenario) {
                "offline" -> {
                    val closed = closedRuntimeRecord("managed-client", "old-node")
                    every { clientCache.get("managed-client") } returns closed
                }
                "null-owner" -> every { clientCache.get("managed-client") } returns ClientRecord(
                    id = "managed-client", isConnected = true, nodeId = null)
                "blank-owner" -> every { clientCache.get("managed-client") } returns ClientRecord(
                    id = "managed-client", isConnected = true, nodeId = " \t ")
                "unreachable-owner" -> every { clientCache.get("managed-client") } returns ownedClient(
                    "managed-client", true, "missing-node")
                "illegal-argument" -> every { clientCache.get("managed-client") } throws
                    IllegalArgumentException("Native client lookup rejected")
                "illegal-state" -> every { clientCache.get("managed-client") } throws
                    IllegalStateException("Native client cache stopped")
                "ignite-failure" -> every { clientCache.get("managed-client") } throws
                    IgniteException("Native client storage unavailable")
            }
        }

        suspend fun closedRuntimeRecord(clientId: String, nodeId: String = "closed-owner-node"): ClientRecord {
            val record = ownedClient(clientId, false, nodeId)
            // Offline metadata can also describe a failed DRAINING runtime. Only the
            // exact connection owner may confirm that no runtime remains to retry.
            vertx.eventBus().localConsumer<String>(EventBusAddress.clientKickAddr(nodeId)) { message ->
                if (message.body() != clientId || !SessionOwnerHeaders.matches(message.headers(), record.sessionOwner)) {
                    message.fail(503, "Client owner does not match")
                } else {
                    message.fail(404, "Client runtime is absent")
                }
            }.completion().coAwait()
            return record
        }

        suspend fun kick(clientId: String, prefix: String = "/api/user"): HttpResponse<Buffer> = withTimeout(5_000) {
            client.post(port, "127.0.0.1", "$prefix/$clientId/kick")
                .putHeader("Authorization", "Bearer ${administratorToken()}").send().coAwait()
        }

        suspend fun status(clientId: String): HttpResponse<Buffer> = withTimeout(5_000) {
            client.get(port, "127.0.0.1", "/api/user/$clientId/status")
                .putHeader("Authorization", "Bearer ${administratorToken()}").send().coAwait()
        }

        suspend fun managementRequest(endpoint: String, clientId: String): HttpResponse<Buffer> = when (endpoint) {
            "status" -> status(clientId)
            "user-kick" -> kick(clientId)
            else -> kick(clientId, "/api/devices")
        }
    }

    private companion object {
        const val SECRET = "client-management-result-test-secret"

        fun ownedClient(clientId: String, connected: Boolean, nodeId: String): ClientRecord = ClientRecord(
            id = clientId, isConnected = connected, nodeId = nodeId,
            sessionOwner = SessionOwner(clientId, "session-$clientId", 1, nodeId,
                UUID.fromString("01234567-89ab-cdef-0123-456789abcdef"), "connection-$clientId"))

        @JvmStatic
        fun failedKickRequests() = listOf("/api/user", "/api/devices").flatMap { prefix ->
            listOf(
                "missing" to 404,
                "offline" to 404,
                "null-owner" to 503,
                "blank-owner" to 503,
                "unreachable-owner" to 503,
                "illegal-argument" to 500,
                "illegal-state" to 500,
                "ignite-failure" to 500
            ).map { (scenario, expectedStatus) -> Arguments.of(prefix, scenario, expectedStatus) }
        }

        @JvmStatic
        fun statusOutcomes() = listOf(
            "offline" to 200,
            "null-owner" to 503,
            "blank-owner" to 503,
            "unreachable-owner" to 503,
            "illegal-argument" to 500,
            "illegal-state" to 500,
            "ignite-failure" to 500
        ).map { (scenario, expectedStatus) -> Arguments.of(scenario, expectedStatus) }

        fun administratorToken(): String {
            val encoder = Base64.getUrlEncoder().withoutPadding()
            val header = encoder.encodeToString(JsonObject().put("alg", "HS256").encode().toByteArray(Charsets.UTF_8))
            val claims = JsonObject().put("sub", "admin-id").put("username", "operator")
                .put("iss", "taiyi-mqtt-broker").put("aud", "taiyi-clients")
                .put("exp", System.currentTimeMillis() / 1000 + 3600)
            val payload = encoder.encodeToString(claims.encode().toByteArray(Charsets.UTF_8))
            val input = "$header.$payload"
            val mac = Mac.getInstance("HmacSHA256")
            mac.init(SecretKeySpec(SECRET.toByteArray(Charsets.UTF_8), "HmacSHA256"))
            return "$input.${encoder.encodeToString(mac.doFinal(input.toByteArray(Charsets.UTF_8)))}"
        }
    }
}
