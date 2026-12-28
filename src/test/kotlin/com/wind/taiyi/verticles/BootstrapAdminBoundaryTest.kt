package com.wind.taiyi.verticles

import com.wind.taiyi.Application
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.ignite.IgniteLoginAuthStorage
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.api.ApiServerVerticle
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.vertx.core.Context
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.apache.ignite.IgniteLock
import org.apache.ignite.cache.CachePeekMode
import org.apache.ignite.cache.query.FieldsQueryCursor
import org.apache.ignite.cache.query.SqlFieldsQuery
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
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

class BootstrapAdminBoundaryTest {
    @ParameterizedTest
    @MethodSource("invalidCredentials")
    fun `invalid bootstrap credentials return bad request without entering storage`(username: String, password: String) = withApi {
        val response = bootstrap(username, password)

        assertEquals(400, response.statusCode())
        assertTrue(records.isEmpty())
        verify(exactly = 0) { lock.tryLock(any(), TimeUnit.MILLISECONDS) }
        verify(exactly = 0) { cache.putIfAbsent(any(), any()) }
    }

    @ParameterizedTest
    @ValueSource(strings = ["username-number", "username-object", "password-number", "password-object"])
    fun `bootstrap fields of the wrong JSON type return bad request`(scenario: String) = withApi {
        val body = JsonObject().put("username", "initial-admin").put("password", "bootstrap-password")
        val field = scenario.substringBefore('-')
        if (scenario.endsWith("number")) body.put(field, 42)
        else body.put(field, JsonObject().put("value", "invalid"))

        val response = client.post(port, "127.0.0.1", "/api/bootstrap/admin").sendJsonObject(body).coAwait()

        assertEquals(400, response.statusCode())
        assertTrue(records.isEmpty())
        verify(exactly = 0) { lock.tryLock(any(), TimeUnit.MILLISECONDS) }
    }

    @ParameterizedTest
    @ValueSource(strings = ["read", "write", "illegal-state"])
    fun `bootstrap storage failures remain server errors instead of initialization conflicts`(failure: String) = withApi {
        when (failure) {
            "read" -> every { cache.sizeLong(CachePeekMode.PRIMARY) } throws IgniteException("read unavailable")
            "write" -> every { cache.putIfAbsent(any(), any()) } throws IgniteException("unknown commit result")
            else -> every { cache.sizeLong(CachePeekMode.PRIMARY) } throws IllegalStateException("cache stopped")
        }

        val response = bootstrap()

        assertEquals(500, response.statusCode())
        assertTrue(records.isEmpty())
        verify(exactly = 1) { lock.unlock() }
    }

    @Test
    fun `bounded user creation lock timeout returns gateway timeout without writing`() = withApi {
        every { lock.tryLock(any(), TimeUnit.MILLISECONDS) } returns false

        assertEquals(504, bootstrap().statusCode())
        assertTrue(records.isEmpty())
        verify(exactly = 0) { cache.putIfAbsent(any(), any()) }
        verify(exactly = 0) { lock.unlock() }
    }

    @Test
    fun `an existing inactive user returns conflict without creating a new user`() = withApi {
        records["seed-id"] = LoginAuthRecord("seed", "historical-hash", isActive = false, id = "seed-id")

        assertEquals(409, bootstrap().statusCode())
        assertEquals(listOf("seed"), records.values.map { it.username })
        verify(exactly = 0) { cache.putIfAbsent(any(), any()) }
    }

    @Test
    fun `bootstrap preserves credentials hashes the password and permits normal login`() = withApi {
        val username = " initial-admin "
        val password = " bootstrap-password "

        val created = bootstrap(username, password)

        assertEquals(200, created.statusCode())
        assertTrue(created.bodyAsJsonObject().getBoolean("success"))
        assertEquals(username, created.bodyAsJsonObject().getString("username"))
        val record = records.values.single()
        assertEquals(username, record.username)
        assertTrue(record.password.startsWith("\$argon2id\$v=19\$m=19456,t=2,p=1\$"),
            "New passwords must use salted, versioned Argon2id storage")
        val login = client.post(port, "127.0.0.1", "/api/auth")
            .sendJsonObject(JsonObject().put("username", username).put("password", password)).coAwait()
        assertEquals(200, login.statusCode())
        assertFalse(login.bodyAsJsonObject().getString("token").isBlank())
        assertEquals(409, bootstrap("another-admin", password).statusCode())
        assertEquals(1, records.size)
    }

    @ParameterizedTest
    @MethodSource("validBounds")
    fun `supported bootstrap credential length boundaries are accepted`(username: String, password: String) = withApi {
        assertEquals(200, bootstrap(username, password).statusCode())
        assertEquals(username, records.values.single().username)
    }

    @Test
    fun `saturated bootstrap is rejected while shutdown owns the entered physical worker`() = withApi {
        vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val physicalFinished = AtomicBoolean(false)
        val workerThread = AtomicBoolean(false)
        every { cache.sizeLong(CachePeekMode.PRIMARY) } answers {
            workerThread.set(Context.isOnWorkerThread())
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            physicalFinished.set(true)
            0L
        }
        val first = scope.async { runCatching { bootstrap() } }
        try {
            withTimeout(5_000) { entered.await() }
            val rejected = bootstrap("another-admin")
            assertEquals(503, rejected.statusCode())
            assertEquals("1", rejected.getHeader("Retry-After"))
            assertTrue(workerThread.get())
            assertTrue(records.isEmpty())
            val stopping = scope.async { vertx.undeploy(deployment).coAwait() }
            assertNull(withTimeoutOrNull(150) { stopping.await(); true })
            assertFalse(physicalFinished.get())
            release.countDown()
            withTimeout(5_000) { stopping.await() }
            assertTrue(physicalFinished.get())
            assertEquals(1, records.size)
            verify(exactly = 1) { lock.unlock() }
            val rebound = vertx.createNetServer().connectHandler { it.close() }.listen(port, "127.0.0.1").coAwait()
            rebound.close().coAwait()
        } finally {
            release.countDown()
            first.cancel()
        }
    }

    private fun withApi(test: suspend Fixture.() -> Unit) = runBlocking<Unit> {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousCluster = Application.isCluster
        val ignite = mockk<Ignite>()
        val cache = mockk<IgniteCache<String, LoginAuthRecord>>()
        val lock = mockk<IgniteLock>()
        val records = ConcurrentHashMap<String, LoginAuthRecord>()
        every { ignite.getOrCreateCache(any<CacheConfiguration<String, LoginAuthRecord>>()) } answers {
            val configuration = firstArg<CacheConfiguration<String, LoginAuthRecord>>()
            every { cache.getConfiguration(any<Class<CacheConfiguration<String, LoginAuthRecord>>>()) } returns configuration
            cache
        }
        every { ignite.reentrantLock(any(), any(), any(), any()) } returns lock
        every { lock.tryLock(any(), TimeUnit.MILLISECONDS) } returns true
        every { lock.unlock() } returns Unit
        every { cache.sizeLong(CachePeekMode.PRIMARY) } answers { records.size.toLong() }
        every { cache.withNoRetries() } returns cache
        every { cache.putIfAbsent(any(), any()) } answers {
            records.putIfAbsent(firstArg(), secondArg()) == null
        }
        every { cache.get(any()) } answers { records[firstArg<String>()] }
        every { cache.query(any<SqlFieldsQuery>()) } answers {
            val username = firstArg<SqlFieldsQuery>().args?.firstOrNull()
            mockk<FieldsQueryCursor<List<*>>>().also { cursor ->
                every { cursor.all } answers {
                    records.entries.filter { it.value.username == username && it.value.isActive }.map { (key, user) ->
                        listOf(key, user)
                    }
                }
                every { cursor.close() } returns Unit
            }
        }
        val nativeStorage = IgniteLoginAuthStorage(ignite, CacheConfig.fromJson(JsonObject().put("name", CacheName.LOGIN_AUTH)))
        val storage = mockk<StorageManager>(relaxed = true)
        every { storage.loginAuthStorage } returns nativeStorage
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(2))
        val client = WebClient.create(vertx)
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        Application.storageManager = storage
        Application.config = TaiyiConfig.fromJson(JsonObject())
        Application.nodeId = "bootstrap-boundary-test"
        Application.isCluster = false
        try {
            val port = ServerSocket(0).use { it.localPort }
            val deployment = vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(JsonObject()
                .put("port", port).put("jwt", JsonObject().put("secret", "bootstrap-boundary-test-secret"))
            )).coAwait()
            Fixture(vertx, client, port, deployment, scope, cache, lock, records).test()
        } finally {
            scope.cancel()
            try {
                client.close()
                withTimeout(10_000) { vertx.close().coAwait() }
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
        val scope: CoroutineScope,
        val cache: IgniteCache<String, LoginAuthRecord>,
        val lock: IgniteLock,
        val records: ConcurrentHashMap<String, LoginAuthRecord>
    ) {
        suspend fun bootstrap(username: String = "initial-admin", password: String = "bootstrap-password") = withTimeout(8_000) {
            client.post(port, "127.0.0.1", "/api/bootstrap/admin")
                .sendJsonObject(JsonObject().put("username", username).put("password", password)).coAwait()
        }
    }

    private companion object {
        @JvmStatic
        fun invalidCredentials() = listOf(
            Arguments.of("", "valid-password"), Arguments.of("   ", "valid-password"),
            Arguments.of("u".repeat(129), "valid-password"), Arguments.of("admin\u0000", "valid-password"),
            Arguments.of("admin\u0085", "valid-password"), Arguments.of("admin", ""),
            Arguments.of("admin", "short-7"), Arguments.of("admin", "p".repeat(1025)),
            Arguments.of("admin", " ".repeat(8))
        )

        @JvmStatic
        fun validBounds() = listOf(
            Arguments.of("u".repeat(128), "12345678"), Arguments.of("admin", "p".repeat(1024))
        )
    }
}
