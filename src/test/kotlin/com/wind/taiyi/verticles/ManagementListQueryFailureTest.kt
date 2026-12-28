package com.wind.taiyi.verticles

import com.wind.taiyi.support.prepareEmptyOwnedSessionHeaderScan
import com.wind.taiyi.support.prepareEmptyOwnedSessionSchema
import com.wind.taiyi.Application
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.BlockingTaskRejectedException
import com.wind.taiyi.verticles.api.ApiServerVerticle
import io.mockk.every
import io.mockk.mockk
import io.vertx.core.Context
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.auth.JWTOptions
import io.vertx.ext.auth.PubSecKeyOptions
import io.vertx.ext.auth.jwt.JWTAuth
import io.vertx.ext.auth.jwt.JWTAuthOptions
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.apache.ignite.IgniteLock
import org.apache.ignite.cache.query.FieldsQueryCursor
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.net.ServerSocket
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

class ManagementListQueryFailureTest {
    @ParameterizedTest
    @CsvSource(
        "users, query", "users, materialization", "users, mapping", "users, generic",
        "publish, query", "publish, materialization", "publish, mapping", "publish, generic",
        "subscribe, query", "subscribe, materialization", "subscribe, mapping", "subscribe, generic"
    )
    fun `failed list reads return errors and recover with the same bounded storage owner`(resource: String, stage: String) = withApi(resource) {
        native.failureStage.set(stage)

        val response = get()

        assertEquals(500, response.statusCode())
        val body = response.bodyAsJsonObject()
        assertFalse(body.getBoolean("success"))
        assertFalse(body.containsKey("data"), "A failed read must not return an empty or partially mapped success list")

        // 共享容量只有一个permit；恢复后的真实HTTP读取同时验证额度已释放。
        native.failureStage.set(null)
        assertNormalList()
    }

    @ParameterizedTest
    @ValueSource(strings = ["users", "publish", "subscribe"])
    fun `successful empty lists remain distinct from failures and subsequent records are visible`(resource: String) = withApi(resource) {
        native.empty.set(true)

        val response = get()

        assertEquals(200, response.statusCode())
        assertEquals(true, response.bodyAsJsonObject().getBoolean("success"))
        assertEquals(JsonArray(), response.bodyAsJsonObject().getJsonArray("data"))
        native.empty.set(false)
        assertNormalList()
    }

    @ParameterizedTest
    @ValueSource(strings = ["users", "publish"])
    fun `saturated list reads return retryable errors without querying and recover`(resource: String) = withApi(resource) {
        coroutineScope {
            val entered = CompletableDeferred<Unit>()
            val release = CountDownLatch(1)
            val reads = native.reads.get()
            val holding = async {
                vertx.orCreateContext.awaitBlockingUnordered {
                    entered.complete(Unit)
                    check(release.await(15, TimeUnit.SECONDS))
                }
            }
            try {
                withTimeout(5_000) { entered.await() }

                val response = get()

                assertEquals(503, response.statusCode())
                assertEquals("1", response.getHeader("Retry-After"))
                assertFalse(response.bodyAsJsonObject().getBoolean("success"))
                assertEquals("SERVICE_OVERLOADED", response.bodyAsJsonObject().getString("errorType"))
                assertEquals(reads, native.reads.get(), "Rejected list reads must not enter native storage")
                release.countDown()
                withTimeout(5_000) { holding.await() }
                assertNormalList()
            } finally {
                release.countDown()
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["users", "publish"])
    fun `undeploy cancels list requests but retains physical read ownership until completion`(resource: String) = withApi(resource) {
        coroutineScope {
            val entered = CompletableDeferred<Unit>()
            val release = CountDownLatch(1)
            val finished = AtomicBoolean()
            native.beforeRead.set {
                entered.complete(Unit)
                check(release.await(15, TimeUnit.SECONDS))
                finished.set(true)
            }
            val request = async { runCatching { get() } }
            try {
                withTimeout(5_000) { entered.await() }
                val requestOwners = api.coroutineContext.job.children.toList()
                assertTrue(requestOwners.isNotEmpty())
                val stopping = async { vertx.undeploy(deployment).coAwait() }
                withTimeout(5_000) {
                    while (requestOwners.any { !it.isCancelled }) delay(10)
                }
                assertFalse(finished.get())
                assertNull(withTimeoutOrNull(150) { stopping.await(); true },
                    "Real caller cancellation must not detach an entered physical read")
                val competing = runCatching { vertx.orCreateContext.awaitBlockingUnordered { Unit } }
                assertInstanceOf(BlockingTaskRejectedException::class.java, competing.exceptionOrNull(),
                    "The cancelled list request must retain its physical storage permit")

                release.countDown()
                withTimeout(5_000) { stopping.await() }
                assertTrue(finished.get())
                assertTrue(requestOwners.all { it.isCompleted })
                val outcome = withTimeout(5_000) { request.await() }
                assertFalse(outcome.exceptionOrNull() is TimeoutCancellationException,
                    "A timed-out client is not evidence of completed request cancellation")
                assertTrue(outcome.isFailure || outcome.getOrThrow().statusCode() != 200,
                    "A cancelled list request must not publish a late success")
                assertEquals("recovered", vertx.orCreateContext.awaitBlockingUnordered { "recovered" })
            } finally {
                native.beforeRead.set { }
                release.countDown()
            }
        }
    }

    private fun withApi(resource: String, test: suspend Fixture.() -> Unit) = runBlocking<Unit> {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousConfig = runCatching { Application.config }.getOrNull()
        val native = NativeStorage(resource)
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(4))
        val client = WebClient.create(vertx)
        Application.storageManager = native.storage
        Application.config = TaiyiConfig.fromJson(JsonObject())
        vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
        try {
            val port = ServerSocket(0).use { it.localPort }
            val secret = "management-list-query-test-secret"
            val token = JWTAuth.create(vertx, JWTAuthOptions().addPubSecKey(PubSecKeyOptions()
                .setAlgorithm("HS256").setBuffer(Buffer.buffer(secret))))
                .generateToken(JsonObject().put("sub", "authorization-admin-id")
                    .put("username", "authorization-admin"), JWTOptions()
                    .setAlgorithm("HS256").setIssuer("taiyi-mqtt-broker")
                    .setAudience(listOf("taiyi-clients")).setExpiresInSeconds(3600))
            val api = ApiServerVerticle()
            val deployment = withTimeout(10_000) {
                vertx.deployVerticle(api, DeploymentOptions().setConfig(
                    JsonObject().put("port", port).put("jwt", JsonObject().put("secret", secret))
                )).coAwait()
            }
            Fixture(client, port, token, resource, native, vertx, api, deployment).test()
            assertFalse(native.readOnEventLoop.get(), "Native query and materialization must leave the event loop")
        } finally {
            try {
                client.close()
                withTimeout(10_000) { vertx.close().coAwait() }
            } finally {
                try {
                    native.storage.shutdown()
                } finally {
                    previousStorage?.let { Application.storageManager = it }
                    previousConfig?.let { Application.config = it }
                }
            }
        }
    }

    private class Fixture(
        val client: WebClient,
        val port: Int,
        val token: String,
        val resource: String,
        val native: NativeStorage,
        val vertx: Vertx,
        val api: ApiServerVerticle,
        val deployment: String
    ) {
        suspend fun get(): HttpResponse<Buffer> = withTimeout(5_000) {
            val path = if (resource == "users") "/api/auth/users" else "/api/acl/$resource"
            client.get(port, "127.0.0.1", path).putHeader("authorization", "Bearer $token").send().coAwait()
        }

        suspend fun assertNormalList() {
            val response = get()
            assertEquals(200, response.statusCode())
            val body = response.bodyAsJsonObject()
            assertEquals(true, body.getBoolean("success"))
            val expected = if (resource == "users") JsonArray()
                .add(JsonObject().put("username", "inactive-user").put("isActive", false)
                    .put("createdAt", 2_000L).put("lastLoginAt", null).put("roles", JsonArray()))
                .add(JsonObject().put("username", "active-user").put("isActive", true)
                    .put("createdAt", 1_000L).put("lastLoginAt", 1_500L).put("roles", JsonArray()))
            else JsonArray()
                .add(JsonObject().put("id", "acl-allow").put("clientId", "first-client")
                    .put("topicPattern", "allowed/+").put("allowed", true).put("createdAt", 1_000L))
                .add(JsonObject().put("id", "acl-deny").put("clientId", "second-client")
                    .put("topicPattern", "denied/#").put("allowed", false).put("createdAt", 2_000L))
            assertEquals(expected, body.getJsonArray("data"))
        }
    }

    private class NativeStorage(resource: String) {
        val failureStage = AtomicReference<String?>()
        val empty = AtomicBoolean()
        val beforeRead = AtomicReference<() -> Unit>({ })
        val reads = AtomicInteger()
        val readOnEventLoop = AtomicBoolean()
        private val cacheName = if (resource == "users") "LOGIN_AUTH" else "${resource.uppercase()}_ACL"
        private val rows: List<List<Any?>> = if (resource == "users") listOf(
            listOf("active-id", LoginAuthRecord("active-user", "unused-hash",
                createdAt = 1_000L, lastLoginAt = 1_500L)),
            listOf("inactive-id", LoginAuthRecord("inactive-user", "unused-inactive-hash",
                isActive = false, createdAt = 2_000L))
        ) else listOf(
            listOf("acl-allow", "first-client", "allowed/+", true, 1_000L),
            listOf("acl-deny", "second-client", "denied/#", false, 2_000L)
        )
        private val ignite = mockk<Ignite>()
        private val caches = mutableMapOf<String, IgniteCache<Any, Any>>()
        val storage: IgniteStorageManager

        init {
            every { ignite.getOrCreateCache(any<CacheConfiguration<Any, Any>>()) } answers {
                val configuration = firstArg<CacheConfiguration<Any, Any>>()
                val name = configuration.name
                caches.getOrPut(name) {
                    mockk<IgniteCache<Any, Any>>(relaxed = true).also { cache ->
                every { cache.get(any()) } returns null
                        every { cache.getConfiguration(any<Class<CacheConfiguration<Any, Any>>>()) } returns configuration
                        if (name == "LOGIN_AUTH") {
                            every { cache.get("authorization-admin-id") } returns LoginAuthRecord(
                                "authorization-admin", "unused", id = "authorization-admin-id", roles = setOf("admin"))
                        }
                        every { cache.query(any<SqlFieldsQuery>()) } answers {
                            if (Context.isOnEventLoopThread()) readOnEventLoop.set(true)
                            if (name == cacheName) {
                                reads.incrementAndGet()
                                beforeRead.get().invoke()
                                when (failureStage.get()) {
                                    "query" -> throw IgniteException("native list query failed")
                                    "generic" -> throw IllegalStateException("native list query unavailable")
                                }
                            }
                            mockk<FieldsQueryCursor<List<*>>>().also { cursor ->
                                every { cursor.close() } returns Unit
                                every { cursor.all } answers {
                                    if (Context.isOnEventLoopThread()) readOnEventLoop.set(true)
                                    if (name != cacheName) emptyList() else when (failureStage.get()) {
                                        "materialization" -> throw IgniteException("native list materialization failed")
                                        // 先有有效行再有坏行，不能把部分结果伪装为完整成功。
                                        "mapping" -> listOf(rows.first(), rows.last().toMutableList().apply { this[0] = 99 })
                                        else -> if (empty.get()) emptyList() else rows
                                    }
                                }
                            }
                        }
                        cache.prepareEmptyOwnedSessionHeaderScan(configuration.name)
                    }
                }
            }
            val creationLock = mockk<IgniteLock>()
            every { ignite.reentrantLock(any(), any(), any(), any()) } returns creationLock
            every { creationLock.tryLock(any(), TimeUnit.MILLISECONDS) } returns true
            every { creationLock.unlock() } returns Unit
            every { ignite.close() } returns Unit
            ignite.prepareEmptyOwnedSessionSchema()
            storage = IgniteStorageManager(ignite, CacheConfigurations.fromJson(JsonObject()))
        }
    }
}
