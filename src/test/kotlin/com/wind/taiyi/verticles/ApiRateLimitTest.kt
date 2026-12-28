package com.wind.taiyi.verticles

import com.wind.taiyi.Application
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.ignite.IgniteLoginAuthStorage
import com.wind.taiyi.storage.ignite.IgniteConnectorConfigStorage
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.api.ApiServerVerticle
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import io.mockk.every
import io.mockk.mockk
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpMethod
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteLock
import org.apache.ignite.cache.query.FieldsQueryCursor
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.cache.CachePeekMode
import org.apache.ignite.configuration.CacheConfiguration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import org.junit.jupiter.params.provider.ValueSource
import java.net.ServerSocket
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.ConcurrentHashMap
import java.util.Base64
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec
import javax.cache.processor.EntryProcessor

class ApiRateLimitTest {
    @Test
    fun `an exhausted login budget rejects before another credential query`() = withApi(holdFirstQuery = true) {
        coroutineScope {
            val holding = async { login() }
            try {
                withTimeout(5_000) { entered.await() }

                val rejected = withTimeout(5_000) { login() }

                assertEquals(429, rejected.statusCode())
                val body = rejected.bodyAsJsonObject()
                assertFalse(body.getBoolean("success"))
                assertEquals(1004, body.getInteger("errorCode"))
                assertEquals("RATE_LIMIT_EXCEEDED", body.getString("errorType"))
                assertTrue((rejected.getHeader("Retry-After")?.toLongOrNull() ?: 0L) > 0L)
                assertEquals(1, nativeQueries.get(), "Rejected requests must not query credentials")

                release.countDown()
                assertEquals(401, withTimeout(5_000) { holding.await() }.statusCode(),
                    "The already admitted login must retain its ordinary authentication outcome")
            } finally {
                release.countDown()
                withContext(NonCancellable) { withTimeout(10_000) { holding.await() } }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["omitted", "disabled", "disabled-invalid"])
    fun `disabled or absent rate limits retain ordinary authentication outcomes`(mode: String) = withApi(
        rateLimit = when (mode) {
            "omitted" -> null
            "disabled-invalid" -> policy(enabled = false, rate = -1, burst = 0)
            else -> policy(enabled = false)
        }
    ) {
        repeat(4) { assertEquals(401, login().statusCode()) }
        assertEquals(4, nativeQueries.get())
        assertEquals(0, nativeMutations.get())
    }

    @ParameterizedTest
    @MethodSource("limitedRoutes")
    fun `exhausted budgets cover public management and normalized API routes before native work`(
        method: HttpMethod, path: String
    ) = withApi {
        val token = administratorToken()
        val body = JsonObject().put("username", "new-admin").put("password", "valid-new-password")
            .put("roles", listOf("admin")).put("clientId", "target").put("topicPattern", "sensor/#")
        exhaust()
        val before = nativeWork()

        val rejected = request(method, path, token, if (method == HttpMethod.GET) null else body)

        assertRejected(rejected)
        assertEquals(before, nativeWork(), "Rate-limited requests must not read, write or dispatch native operations")
    }

    @ParameterizedTest
    @ValueSource(strings = ["malformed", "oversized"])
    fun `exhausted budgets reject request bodies before parsing or size handling`(kind: String) = withApi {
        val body = if (kind == "malformed") "{" else "x".repeat(1_048_577)
        exhaust()

        val response = client.post(port, "127.0.0.1", "/api/auth")
            .putHeader("content-type", "application/json").sendBuffer(Buffer.buffer(body)).coAwait()

        assertRejected(response)
        assertEquals(0, nativeWork())
    }

    @Test
    fun `an exhausted budget responds without waiting for an unfinished body`() = withApi {
        val slowClient = vertx.createHttpClient()
        val pending = slowClient.request(HttpMethod.POST, port, "127.0.0.1", "/api/auth").coAwait()
            .putHeader("content-type", "application/json").setChunked(true)
        // Register the body collector in the headers callback, before yielding to
        // the coroutine: a small rejection body may arrive with the headers.
        val responseAndBody = pending.response().compose { response ->
            response.body().map { body -> response to body }
        }
        try {
            exhaust()
            pending.sendHead().coAwait()

            val (response, body) = withTimeout(2_000) { responseAndBody.coAwait() }

            assertEquals(429, response.statusCode())
            assertTrue((response.getHeader("Retry-After")?.toLongOrNull() ?: 0L) > 0L)
            assertEquals(1004, body.toJsonObject().getInteger("errorCode"))
            assertEquals(0, nativeWork())
        } finally {
            withContext(NonCancellable) {
                pending.reset()
                slowClient.close().coAwait()
            }
        }
    }

    @Test
    fun `burst capacity is independent from refill rate and exhausted budgets recover`() = withApi(policy(rate = 1, burst = 3)) {
        repeat(3) { assertEquals(401, request(HttpMethod.GET, "/api/auth/users").statusCode()) }
        assertRejected(request(HttpMethod.GET, "/api/auth/users"))

        advanceNanos(1_000_000_000L)

        assertEquals(401, request(HttpMethod.GET, "/api/auth/users").statusCode())
        assertEquals(0, nativeWork())
    }

    @Test
    fun `the default system clock replenishes a consumed budget after elapsed time`() = withApi(controlledClock = false) {
        exhaust()

        delay(1_200)

        assertEquals(401, request(HttpMethod.GET, "/api/auth/users").statusCode())
        assertEquals(0, nativeWork())
    }

    @Test
    fun `CORS preflight and dashboard requests do not consume an API budget`() = withApi {
        suspend fun preflight() = client.request(HttpMethod.OPTIONS, port, "127.0.0.1", "/api/auth")
            .putHeader("Origin", "https://dashboard.example")
            .putHeader("Access-Control-Request-Method", "POST").send().coAwait()
        repeat(2) {
            assertEquals(204, preflight().statusCode())
            assertEquals(200, request(HttpMethod.GET, "/dashboard").statusCode())
        }
        exhaust()
        assertRejected(request(HttpMethod.GET, "/api/auth/users"))

        assertEquals(204, preflight().statusCode())
        assertEquals(200, request(HttpMethod.GET, "/dashboard/index.html").statusCode())
        assertRejected(request(HttpMethod.GET, "/api/auth/users"))
        assertEquals(0, nativeWork())
    }

    @Test
    fun `an admitted management reroute consumes only one token`() = withApi {
        val token = administratorToken()

        val response = request(HttpMethod.GET, "/api/connectors", token)

        assertEquals(200, response.statusCode())
        assertTrue(response.bodyAsJsonObject().getJsonArray("data").isEmpty)
        val before = nativeWork()
        assertRejected(request(HttpMethod.GET, "/api/auth/users", token))
        assertEquals(before, nativeWork())
    }

    @Test
    fun `concurrent requests across API deployments share one burst budget`() = withApi(policy(rate = 1, burst = 3)) {
        val second = deploy(policy(rate = 1, burst = 3))
        assertEquals(200, request(HttpMethod.GET, "/dashboard").statusCode())
        val targets = listOf(requireNotNull(primary), second)
        val responses = coroutineScope {
            val start = CompletableDeferred<Unit>()
            val pending = (0 until 12).map { index ->
                async {
                    start.await()
                    request(HttpMethod.GET, "/api/auth/users", target = targets[index % targets.size])
                }
            }
            start.complete(Unit)
            pending.awaitAll()
        }

        assertEquals(3, responses.count { it.statusCode() == 401 })
        assertEquals(9, responses.count { it.statusCode() == 429 })
        responses.filter { it.statusCode() == 429 }.forEach(::assertRejected)
        assertEquals(0, nativeWork())
    }

    @ParameterizedTest
    @MethodSource("conflictingPolicies")
    fun `a conflicting deployment fails without changing the existing policy`(
        original: JsonObject, conflicting: JsonObject
    ) = withApi(original) {
        val conflictPort = unusedPort()

        val result = runCatching { deploy(conflicting, requestedPort = conflictPort) }

        assertTrue(result.isFailure)
        assertTrue(generateSequence(result.exceptionOrNull()) { it.cause }
            .any { it.message.orEmpty().contains("already configured differently") })
        assertPortReleased(conflictPort)
        if (original.getBoolean("enabled")) {
            exhaust()
            assertRejected(request(HttpMethod.GET, "/api/auth/users"))
        } else {
            repeat(3) { assertEquals(401, request(HttpMethod.GET, "/api/auth/users").statusCode()) }
        }
        assertEquals(0, nativeWork())
    }

    @Test
    fun `undeploying all API instances does not restore their consumed budget`() = withApi {
        exhaust()
        vertx.undeploy(requireNotNull(primary).id).coAwait()
        primary = null

        primary = deploy(policy())

        assertRejected(request(HttpMethod.GET, "/api/auth/users"))
        assertEquals(0, nativeWork())
    }

    @Test
    fun `undeploying every API instance does not permit changing the owner policy`() = withApi {
        vertx.undeploy(requireNotNull(primary).id).coAwait()
        primary = null
        val conflictingPort = unusedPort()

        val changed = runCatching { deploy(policy(enabled = false), requestedPort = conflictingPort) }

        assertTrue(changed.isFailure)
        assertTrue(generateSequence(changed.exceptionOrNull()) { it.cause }
            .any { it.message.orEmpty().contains("already configured differently") })
        assertPortReleased(conflictingPort)
        primary = deploy(policy())
        exhaust()
        assertRejected(request(HttpMethod.GET, "/api/auth/users"))
        assertEquals(0, nativeWork())
    }

    @Test
    fun `different Vertx owners have independent request budgets`() = withApi {
        val anotherOwner = newOwner()
        val another = deploy(policy(), owner = anotherOwner)
        exhaust()

        assertEquals(401, request(HttpMethod.GET, "/api/auth/users", target = another).statusCode())
        assertRejected(request(HttpMethod.GET, "/api/auth/users", target = another))
        assertRejected(request(HttpMethod.GET, "/api/auth/users"))
        assertEquals(0, nativeWork())
    }

    @ParameterizedTest
    @MethodSource("invalidPolicies")
    fun `direct API deployment rejects invalid enabled limits before accepting traffic`(invalid: JsonObject) = withApi(start = false) {
        val rejectedPort = unusedPort()

        val result = runCatching { deploy(invalid, requestedPort = rejectedPort) }

        assertTrue(result.isFailure)
        assertTrue(generateSequence(result.exceptionOrNull()) { it.cause }
            .any { it.message.orEmpty().contains("must be greater than 0") })
        assertPortReleased(rejectedPort)
        primary = deploy(policy())
        exhaust()
        assertRejected(request(HttpMethod.GET, "/api/auth/users"))
        assertEquals(0, nativeWork())
    }

    @ParameterizedTest
    @MethodSource("largePolicies")
    fun `valid large limits do not overflow into immediate rejection`(large: JsonObject) = withApi(large) {
        repeat(8) {
            // At Int.MAX_VALUE requests/second, one nanosecond suffices to
            // replenish a one-token burst without depending on scheduler delay.
            advanceNanos(1L)
            assertEquals(401, request(HttpMethod.GET, "/api/auth/users").statusCode())
        }
        assertEquals(0, nativeWork())
    }

    private fun withApi(
        rateLimit: JsonObject? = policy(), start: Boolean = true, holdFirstQuery: Boolean = false,
        controlledClock: Boolean = true,
        test: suspend Fixture.() -> Unit
    ) = runBlocking<Unit> {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousCluster = Application.isCluster
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val nativeQueries = AtomicInteger()
        val nativeGets = AtomicInteger()
        val nativeMutations = AtomicInteger()
        val nativeChecks = AtomicInteger()
        val connectorQueries = AtomicInteger()
        val records = ConcurrentHashMap<String, LoginAuthRecord>().apply {
            put("admin-id", LoginAuthRecord("operator", "unused", id = "admin-id", roles = setOf("admin")))
        }
        val ignite = mockk<Ignite>()
        val cache = mockk<IgniteCache<String, LoginAuthRecord>>()
        val lock = mockk<IgniteLock>()
        every { ignite.getOrCreateCache(any<CacheConfiguration<String, LoginAuthRecord>>()) } answers {
            val configuration = firstArg<CacheConfiguration<String, LoginAuthRecord>>()
            every { cache.getConfiguration(any<Class<CacheConfiguration<String, LoginAuthRecord>>>()) } returns configuration
            cache
        }
        every { ignite.reentrantLock(any(), any(), any(), any()) } returns lock
        every { lock.tryLock(any(), TimeUnit.MILLISECONDS) } returns true
        every { lock.unlock() } returns Unit
        every { cache.get(any()) } answers { nativeGets.incrementAndGet(); records[firstArg<String>()] }
        every { cache.put(any(), any()) } answers {
            nativeMutations.incrementAndGet()
            records[firstArg<String>()] = secondArg()
        }
        every { cache.withNoRetries() } returns cache
        every { cache.putIfAbsent(any(), any()) } answers {
            nativeMutations.incrementAndGet()
            records.putIfAbsent(firstArg<String>(), secondArg<LoginAuthRecord>()) == null
        }
        every { cache.sizeLong(CachePeekMode.PRIMARY) } answers { nativeChecks.incrementAndGet(); records.size.toLong() }
        every { cache.invoke(any<String>(), any<EntryProcessor<String, LoginAuthRecord, Boolean>>(), *anyVararg()) } answers {
            nativeMutations.incrementAndGet()
            false
        }
        every { cache.query(any<SqlFieldsQuery>()) } answers {
            val query = firstArg<SqlFieldsQuery>()
            // Only the first native read waits. Without HTTP admission control, a
            // second read returns 401 immediately, producing a behavioural failure.
            val count = nativeQueries.incrementAndGet()
            if (holdFirstQuery && count == 1) {
                entered.complete(Unit)
                check(release.await(10, TimeUnit.SECONDS))
            }
            mockk<FieldsQueryCursor<List<*>>>().also { cursor ->
                every { cursor.all } answers {
                    if (!query.sql.startsWith("SELECT", ignoreCase = true)) {
                        nativeMutations.incrementAndGet()
                        emptyList()
                    } else {
                        val byUsername = query.sql.contains(" WHERE ", ignoreCase = true)
                        records.entries.filter { (_, user) ->
                            !byUsername || (user.username == query.args?.firstOrNull() && user.isActive)
                        }.map { (id, user) -> listOf(id, user) }
                    }
                }
                every { cursor.close() } returns Unit
            }
        }
        val users = IgniteLoginAuthStorage(ignite, CacheConfig.fromJson(JsonObject().put("name", CacheName.LOGIN_AUTH)))
        val connectorIgnite = mockk<Ignite>()
        val connectorCache = mockk<IgniteCache<String, ConnectorConfig>>()
        every { connectorIgnite.getOrCreateCache(any<CacheConfiguration<String, ConnectorConfig>>()) } returns connectorCache
        every { connectorCache.query(any<SqlFieldsQuery>()) } answers {
            connectorQueries.incrementAndGet()
            mockk<FieldsQueryCursor<List<*>>>().also { cursor ->
                every { cursor.all } returns emptyList()
                every { cursor.close() } returns Unit
            }
        }
        val connectors = IgniteConnectorConfigStorage(connectorIgnite,
            CacheConfig.fromJson(JsonObject().put("name", CacheName.CONNECTOR_CONFIGS)))
        val storageManager = mockk<StorageManager>()
        every { storageManager.loginAuthStorage } returns users
        every { storageManager.connectorConfigStorage } returns connectors
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(2))
        vertx.configureBlockingTasks(maxConcurrent = 2, maxQueued = 0)
        val client = WebClient.create(vertx)
        Application.storageManager = storageManager
        Application.config = TaiyiConfig.fromJson(JsonObject())
        Application.nodeId = "api-rate-limit-test"
        Application.isCluster = false
        val fixture = Fixture(vertx, client, entered, release, nativeQueries, nativeGets, nativeMutations,
            nativeChecks, connectorQueries, controlledClock)
        try {
            if (start) fixture.primary = fixture.deploy(rateLimit)
            fixture.test()
        } finally {
            release.countDown()
            try {
                withContext(NonCancellable) {
                    client.close()
                    fixture.owners.asReversed().forEach { owner -> withTimeout(10_000) { owner.close().coAwait() } }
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
        val entered: CompletableDeferred<Unit>,
        val release: CountDownLatch,
        val nativeQueries: AtomicInteger,
        val nativeGets: AtomicInteger,
        val nativeMutations: AtomicInteger,
        val nativeChecks: AtomicInteger,
        val connectorQueries: AtomicInteger,
        private val controlledClock: Boolean
    ) {
        private val clock = AtomicLong()
        val owners = mutableListOf(vertx)
        var primary: Deployment? = null
        val port: Int get() = requireNotNull(primary).port

        fun nativeWork() = nativeQueries.get() + nativeGets.get() + nativeMutations.get() + nativeChecks.get() + connectorQueries.get()

        fun advanceNanos(nanos: Long) {
            require(nanos >= 0L)
            clock.addAndGet(nanos)
        }

        fun newOwner(): Vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(2)).also {
            it.configureBlockingTasks(maxConcurrent = 2, maxQueued = 0)
            owners.add(it)
        }

        suspend fun deploy(rateLimit: JsonObject?, owner: Vertx = vertx, requestedPort: Int = unusedPort()): Deployment {
            val config = JsonObject().put("port", requestedPort).put("jwt", JsonObject().put("secret", SECRET))
            rateLimit?.let { config.put("rateLimit", it) }
            val id = withTimeout(10_000) {
                val api = if (controlledClock) ApiServerVerticle(clock::get) else ApiServerVerticle()
                owner.deployVerticle(api, DeploymentOptions().setConfig(config)).coAwait()
            }
            return Deployment(id, requestedPort)
        }

        suspend fun assertPortReleased(releasedPort: Int) {
            val server = vertx.createNetServer().connectHandler { it.close() }.listen(releasedPort, "127.0.0.1").coAwait()
            server.close().coAwait()
        }

        suspend fun exhaust() {
            assertEquals(401, request(HttpMethod.GET, "/api/auth/users").statusCode())
        }

        suspend fun request(
            method: HttpMethod, path: String, token: String? = null, body: JsonObject? = null,
            target: Deployment = requireNotNull(primary)
        ): HttpResponse<Buffer> {
            val request = client.request(method, target.port, "127.0.0.1", path)
            token?.let { request.putHeader("Authorization", "Bearer $it") }
            return if (body == null) request.send().coAwait() else request.sendJsonObject(body).coAwait()
        }

        suspend fun login(): HttpResponse<Buffer> = client.post(port, "127.0.0.1", "/api/auth")
            .sendJsonObject(JsonObject().put("username", "missing-user").put("password", "valid-password")).coAwait()
    }

    private data class Deployment(val id: String, val port: Int)

    private companion object {
        const val SECRET = "api-rate-limit-test-secret"

        fun unusedPort() = ServerSocket(0).use { it.localPort }

        fun policy(rate: Int = 1, burst: Int = 1, enabled: Boolean = true) = JsonObject()
            .put("enabled", enabled).put("requestsPerSecond", rate).put("burstSize", burst)

        fun assertRejected(response: HttpResponse<Buffer>) {
            assertEquals(429, response.statusCode())
            val body = response.bodyAsJsonObject()
            assertFalse(body.getBoolean("success"))
            assertEquals(1004, body.getInteger("errorCode"))
            assertEquals("RATE_LIMIT_EXCEEDED", body.getString("errorType"))
            assertTrue((response.getHeader("Retry-After")?.toLongOrNull() ?: 0L) > 0L)
        }

        @JvmStatic
        fun limitedRoutes() = listOf(
            Arguments.of(HttpMethod.POST, "/api/auth"),
            Arguments.of(HttpMethod.POST, "/api/bootstrap/admin"),
            Arguments.of(HttpMethod.GET, "/api/auth/users"),
            Arguments.of(HttpMethod.POST, "/api/auth/users"),
            Arguments.of(HttpMethod.PUT, "/api/auth/users/operator"),
            Arguments.of(HttpMethod.GET, "/api/devices/target"),
            Arguments.of(HttpMethod.GET, "/api/metrics/summary"),
            Arguments.of(HttpMethod.GET, "/api/cluster/nodes"),
            Arguments.of(HttpMethod.POST, "/api/user/target/kick"),
            Arguments.of(HttpMethod.POST, "/api/acl/publish"),
            Arguments.of(HttpMethod.GET, "/api/connectors/types"),
            Arguments.of(HttpMethod.GET, "/api/actions/types"),
            Arguments.of(HttpMethod.GET, "/api/rules/event-types"),
            Arguments.of(HttpMethod.GET, "/api/%61uth/users"),
            Arguments.of(HttpMethod.GET, "/api/auth/./users"),
            Arguments.of(HttpMethod.GET, "/api/rules/../auth/users"),
            Arguments.of(HttpMethod.GET, "/api//auth/users")
        )

        @JvmStatic
        fun conflictingPolicies() = listOf(
            Arguments.of(policy(), policy(rate = 2)),
            Arguments.of(policy(), policy(burst = 2)),
            Arguments.of(policy(), policy(enabled = false)),
            Arguments.of(policy(enabled = false), policy())
        )

        @JvmStatic
        fun invalidPolicies() = listOf(
            Arguments.of(policy(rate = 0)), Arguments.of(policy(rate = -1)),
            Arguments.of(policy(burst = 0)), Arguments.of(policy(burst = -1))
        )

        @JvmStatic
        fun largePolicies() = listOf(
            Arguments.of(policy(rate = Int.MAX_VALUE, burst = Int.MAX_VALUE)),
            Arguments.of(policy(rate = 1, burst = Int.MAX_VALUE)),
            Arguments.of(policy(rate = Int.MAX_VALUE, burst = 1))
        )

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
