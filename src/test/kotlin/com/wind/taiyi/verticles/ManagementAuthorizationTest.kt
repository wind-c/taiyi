package com.wind.taiyi.verticles

import com.wind.taiyi.Application
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.ignite.IgniteLoginAuthStorage
import com.wind.taiyi.utils.BlockingTaskRejectedException
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.api.ApiServerVerticle
import io.mockk.every
import io.mockk.mockk
import io.vertx.core.DeploymentOptions
import io.vertx.core.Context
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpMethod
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.client.HttpResponse
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteLock
import org.apache.ignite.cache.CachePeekMode
import org.apache.ignite.cache.query.FieldsQueryCursor
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import org.junit.jupiter.params.provider.ValueSource
import java.net.ServerSocket
import java.util.Base64
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec
import javax.cache.processor.EntryProcessor
import javax.cache.processor.MutableEntry

class ManagementAuthorizationTest {
    @Test
    fun `an ordinary authenticated user cannot list users`() = withApi {
        val login = client.post(port, "127.0.0.1", "/api/auth")
            .sendJsonObject(JsonObject().put("username", "ordinary-user").put("password", "password")).coAwait()
        assertEquals(200, login.statusCode())
        val token = login.bodyAsJsonObject().getString("token")

        val response = client.get(port, "127.0.0.1", "/api/auth/users")
            .putHeader("Authorization", "Bearer $token").send().coAwait()

        assertEquals(403, response.statusCode())
        assertEquals(0, protectedReads.get(), "Rejected access must not enter the protected users query")
    }

    @Test
    fun `bootstrap assigns the server controlled admin role and permits user management`() = withApi {
        records.clear()
        val username = "first-operator"
        val bootstrap = client.post(port, "127.0.0.1", "/api/bootstrap/admin")
            .sendJsonObject(JsonObject().put("username", username).put("password", "bootstrap-password")
                .put("roles", JsonArray(listOf("client")))).coAwait()
        assertEquals(200, bootstrap.statusCode())
        assertEquals("taiyi-bootstrap-admin", storage.getUser(username)?.id)
        val login = client.post(port, "127.0.0.1", "/api/auth")
            .sendJsonObject(JsonObject().put("username", username).put("password", "bootstrap-password")).coAwait()
        assertEquals(200, login.statusCode())
        val token = login.bodyAsJsonObject().getString("token")

        val users = client.get(port, "127.0.0.1", "/api/auth/users")
            .putHeader("Authorization", "Bearer $token").send().coAwait()

        assertEquals(200, users.statusCode())
        val data = users.bodyAsJsonObject().getJsonArray("data")
        assertEquals(1, data.size())
        assertEquals(username, data.getJsonObject(0).getString("username"))
        assertEquals(listOf("admin"), data.getJsonObject(0).getJsonArray("roles").list)
    }

    @Test
    fun `an administrator can delegate and revoke management access without changing the password`() = withApi {
        records["actor-admin-id"] = LoginAuthRecord(
            "actor-admin", PASSWORD_VECTOR, id = "actor-admin-id", roles = setOf("admin")
        )
        val actorLogin = client.post(port, "127.0.0.1", "/api/auth")
            .sendJsonObject(JsonObject().put("username", "actor-admin").put("password", "password")).coAwait()
        assertEquals(200, actorLogin.statusCode())
        val actorToken = actorLogin.bodyAsJsonObject().getString("token")
        val created = client.post(port, "127.0.0.1", "/api/auth/users")
            .putHeader("Authorization", "Bearer $actorToken")
            .sendJsonObject(JsonObject().put("username", "delegated-user").put("password", "delegated-password")
                .put("roles", JsonArray(listOf("admin")))).coAwait()
        assertEquals(201, created.statusCode())
        val delegatedLogin = client.post(port, "127.0.0.1", "/api/auth")
            .sendJsonObject(JsonObject().put("username", "delegated-user").put("password", "delegated-password")).coAwait()
        assertEquals(200, delegatedLogin.statusCode())
        val delegatedToken = delegatedLogin.bodyAsJsonObject().getString("token")
        val delegatedAccess = client.get(port, "127.0.0.1", "/api/auth/users")
            .putHeader("Authorization", "Bearer $delegatedToken").send().coAwait()
        assertEquals(200, delegatedAccess.statusCode())
        val original = requireNotNull(storage.getUser("delegated-user"))

        val revoked = client.put(port, "127.0.0.1", "/api/auth/users/delegated-user")
            .putHeader("Authorization", "Bearer $actorToken")
            .sendJsonObject(JsonObject().put("roles", JsonArray(listOf("client")))).coAwait()

        assertEquals(200, revoked.statusCode())
        assertEquals(original.copy(roles = setOf("client")), storage.getUser("delegated-user"))
        val staleTokenAccess = client.get(port, "127.0.0.1", "/api/auth/users")
            .putHeader("Authorization", "Bearer $delegatedToken").send().coAwait()
        assertEquals(403, staleTokenAccess.statusCode())
        val afterRevocationLogin = client.post(port, "127.0.0.1", "/api/auth")
            .sendJsonObject(JsonObject().put("username", "delegated-user").put("password", "delegated-password")).coAwait()
        assertEquals(200, afterRevocationLogin.statusCode())
        assertEquals(0, afterRevocationLogin.bodyAsJsonObject().getJsonArray("clusterNodes").size())
    }

    @ParameterizedTest
    @MethodSource("validRoles")
    fun `created users default to client or retain explicit nonadmin roles`(roles: JsonArray?, expected: Set<String>) = withApi {
        val token = adminToken()
        val body = JsonObject().put("username", "new-client").put("password", "client-password")
        roles?.let { body.put("roles", it) }

        val response = request(HttpMethod.POST, "/api/auth/users", token, body)

        assertEquals(201, response.statusCode())
        assertEquals(expected, storage.getUser("new-client")?.roles)
        val login = login("new-client", "client-password")
        assertEquals(200, login.statusCode())
        assertEquals(0, login.bodyAsJsonObject().getJsonArray("clusterNodes").size())
        assertEquals(403, request(HttpMethod.GET, "/api/auth/users", login.bodyAsJsonObject().getString("token")).statusCode())
    }

    @ParameterizedTest
    @MethodSource("invalidRoles")
    fun `invalid role input is rejected before creation or update mutates users`(roles: Any?) = withApi {
        val token = adminToken()
        val original = records.toMap()
        val create = JsonObject().put("username", "rejected-user").put("password", "valid-password").put("roles", roles)

        assertEquals(400, request(HttpMethod.POST, "/api/auth/users", token, create).statusCode())
        assertEquals(400, request(HttpMethod.PUT, "/api/auth/users/ordinary-user", token,
            JsonObject().put("roles", roles)).statusCode())

        assertEquals(original, records.toMap())
        assertEquals(0, nativeMutations.get())
    }

    @ParameterizedTest
    @ValueSource(strings = ["both", "neither", "unrelated"])
    fun `user updates require exactly one of password or roles`(shape: String) = withApi {
        val token = adminToken()
        val original = records.toMap()
        val body = when (shape) {
            "both" -> JsonObject().put("password", "replacement-password").put("roles", JsonArray(listOf("admin")))
            "unrelated" -> JsonObject().put("isActive", true)
            else -> JsonObject()
        }

        assertEquals(400, request(HttpMethod.PUT, "/api/auth/users/ordinary-user", token, body).statusCode())

        assertEquals(original, records.toMap())
        assertEquals(0, nativeMutations.get())
    }

    @Test
    fun `password only update preserves roles and metadata`() = withApi {
        val actor = adminToken()
        val original = LoginAuthRecord("target-admin", PASSWORD_VECTOR, createdAt = 123, lastLoginAt = 456,
            id = "target-admin-id", roles = setOf("admin", "sensor-client"))
        records["target-admin-id"] = original

        val reset = request(HttpMethod.PUT, "/api/auth/users/target-admin", actor,
            JsonObject().put("password", "replacement-password"))

        assertEquals(200, reset.statusCode())
        val updated = requireNotNull(storage.getUser("target-admin"))
        assertNotEquals(original.password, updated.password)
        assertEquals(original.copy(password = updated.password), updated)
        assertEquals(401, login("target-admin", "password").statusCode())
        val login = login("target-admin", "replacement-password")
        assertEquals(200, login.statusCode())
        assertEquals(200, request(HttpMethod.GET, "/api/auth/users", login.bodyAsJsonObject().getString("token")).statusCode())
    }

    @ParameterizedTest
    @MethodSource("managementRoutes")
    fun `ordinary users cannot enter management routers or perform writes`(method: HttpMethod, path: String) = withApi {
        val token = tokenFor("ordinary-user")
        val original = records.toMap()
        val response = request(method, path, token, if (method in listOf(HttpMethod.POST, HttpMethod.PUT)) {
            JsonObject().put("username", "injected-user").put("password", "injected-password")
                .put("roles", JsonArray(listOf("admin"))).put("clientId", "target").put("topicPattern", "sensor/#")
        } else null)

        assertEquals(403, response.statusCode(), "$method $path")
        assertEquals(0, protectedReads.get())
        assertEquals(0, nativeMutations.get())
        assertEquals(0, protectedOperations.get())
        assertEquals(original, records.toMap())
    }

    @Test
    fun `a signed admin role claim cannot elevate an ordinary stored user`() = withApi {
        val token = sign(identity("ordinary-user-id", "ordinary-user").put("roles", JsonArray(listOf("admin"))))

        assertEquals(403, request(HttpMethod.GET, "/api/auth/users", token).statusCode())
        assertEquals(0, protectedReads.get())
    }

    @ParameterizedTest
    @MethodSource("invalidIdentities")
    fun `missing or malformed token identity cannot enter management`(claims: JsonObject) = withApi {
        val token = sign(claims)

        assertEquals(401, request(HttpMethod.GET, "/api/auth/users", token).statusCode())
        assertEquals(0, protectedReads.get())
    }

    @ParameterizedTest
    @ValueSource(strings = ["deactivated", "deleted", "recreated"])
    fun `old tokens cannot authorize a deactivated deleted or recreated identity`(change: String) = withApi {
        val token = adminToken()
        assertEquals(200, request(HttpMethod.GET, "/api/auth/users", token).statusCode())
        protectedReads.set(0)
        val current = requireNotNull(records["actor-admin-id"])
        when (change) {
            "deactivated" -> records["actor-admin-id"] = current.copy(isActive = false)
            "deleted" -> records.remove("actor-admin-id")
            else -> {
                records.remove("actor-admin-id")
                records["replacement-admin-id"] = current.copy(id = "replacement-admin-id")
            }
        }

        assertEquals(401, request(HttpMethod.GET, "/api/auth/users", token).statusCode())
        assertEquals(0, protectedReads.get())
        if (change == "recreated") {
            val newToken = tokenFor("actor-admin")
            assertEquals(200, request(HttpMethod.GET, "/api/auth/users", newToken).statusCode())
        }
    }

    @Test
    fun `authorization storage failures remain server errors and do not enter the protected handler`() = withApi {
        val token = adminToken()
        beforeGet = { throw IllegalStateException("native identity cache unavailable") }

        assertEquals(500, request(HttpMethod.GET, "/api/auth/users", token).statusCode())
        assertEquals(0, protectedReads.get())
        assertEquals(0, nativeMutations.get())
    }

    @Test
    fun `ordinary EventBus credential authentication remains available`() = withApi {
        val authenticated = vertx.eventBus().request<Boolean>("api.auth",
            mapOf("username" to "ordinary-user", "password" to "password")).coAwait().body()

        assertTrue(authenticated)
        assertEquals(0, nativeMutations.get())
    }

    @Test
    fun `authorization saturation returns retryable errors and recovers after physical completion`() = withApi(maxConcurrent = 1) {
        val token = adminToken()
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val nativeReads = AtomicInteger()
        val worker = AtomicBoolean(false)
        beforeGet = {
            nativeReads.incrementAndGet()
            worker.set(Context.isOnWorkerThread())
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
        }
        coroutineScope {
            val holding = async { request(HttpMethod.GET, "/api/auth/users", token) }
            try {
                withTimeout(5_000) { entered.await() }
                val rejected = withTimeout(5_000) { request(HttpMethod.GET, "/api/auth/users", token) }

                assertEquals(503, rejected.statusCode())
                assertEquals("1", rejected.getHeader("Retry-After"))
                assertEquals(1, nativeReads.get(), "Rejected authorization must not enter the native cache")
                assertEquals(0, protectedReads.get())
                assertTrue(worker.get())
                release.countDown()
                assertEquals(200, withTimeout(5_000) { holding.await() }.statusCode())
                assertEquals(200, request(HttpMethod.GET, "/api/auth/users", token).statusCode())
            } finally {
                release.countDown()
                withContext(NonCancellable) { withTimeout(10_000) { holding.await() } }
            }
        }
    }

    @Test
    fun `undeploy owns the physical authorization read and prevents late protected work`() = withApi(maxConcurrent = 1) {
        val token = adminToken()
        val context = vertx.orCreateContext
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val finished = AtomicBoolean(false)
        val worker = AtomicBoolean(false)
        beforeGet = {
            worker.set(Context.isOnWorkerThread())
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            finished.set(true)
        }
        coroutineScope {
            val pending = async { runCatching { request(HttpMethod.GET, "/api/auth/users", token) } }
            var stopping: Deferred<Unit>? = null
            try {
                withTimeout(5_000) { entered.await() }
                val heartbeat = CompletableDeferred<Unit>()
                context.runOnContext { heartbeat.complete(Unit) }
                withTimeout(1_000) { heartbeat.await() }
                val stop = async { vertx.undeploy(deployment).coAwait(); Unit }
                stopping = stop

                assertNull(withTimeoutOrNull(150) { stop.await(); true })
                assertFalse(finished.get())
                assertTrue(worker.get())
                val rejected = withContext(context.dispatcher()) {
                    runCatching { context.awaitBlockingUnordered { 42 } }
                }
                assertTrue(rejected.exceptionOrNull() is BlockingTaskRejectedException,
                    "The physical authorization read must retain its capacity during stop")
                release.countDown()
                withTimeout(5_000) { stop.await() }
                assertTrue(finished.get())
                assertEquals(0, protectedReads.get(), "Cancelled authorization must not enter the users handler")
                val response = withTimeout(5_000) { pending.await() }.getOrNull()
                assertTrue(response == null || response.statusCode() != 200, "Stopped requests cannot return a late success")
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

    private fun withApi(maxConcurrent: Int? = null, test: suspend Fixture.() -> Unit) = runBlocking<Unit> {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousCluster = Application.isCluster
        val ignite = mockk<Ignite>()
        val cache = mockk<IgniteCache<String, LoginAuthRecord>>()
        val lock = mockk<IgniteLock>()
        val records = ConcurrentHashMap<String, LoginAuthRecord>().apply {
            put("ordinary-user-id", LoginAuthRecord("ordinary-user", PASSWORD_VECTOR, id = "ordinary-user-id"))
        }
        val protectedReads = AtomicInteger()
        lateinit var fixture: Fixture
        every { ignite.getOrCreateCache(any<CacheConfiguration<String, LoginAuthRecord>>()) } answers {
            val configuration = firstArg<CacheConfiguration<String, LoginAuthRecord>>()
            every { cache.getConfiguration(any<Class<CacheConfiguration<String, LoginAuthRecord>>>()) } returns configuration
            cache
        }
        every { ignite.reentrantLock(any(), any(), any(), any()) } returns lock
        every { lock.tryLock(any(), TimeUnit.MILLISECONDS) } returns true
        every { lock.unlock() } returns Unit
        every { cache.get(any()) } answers {
            val key = firstArg<String>()
            fixture.beforeGet(key)
            records[key]
        }
        every { cache.put(any(), any()) } answers {
            fixture.nativeMutations.incrementAndGet()
            records[firstArg<String>()] = secondArg()
        }
        every { cache.sizeLong(CachePeekMode.PRIMARY) } answers { records.size.toLong() }
        every { cache.withNoRetries() } returns cache
        every { cache.putIfAbsent(any(), any()) } answers {
            fixture.nativeMutations.incrementAndGet()
            records.putIfAbsent(firstArg<String>(), secondArg<LoginAuthRecord>()) == null
        }
        every { cache.invoke(any<String>(), any<EntryProcessor<String, LoginAuthRecord, Boolean>>(), *anyVararg()) } answers {
            fixture.nativeMutations.incrementAndGet()
            val key = firstArg<String>()
            val processor = secondArg<EntryProcessor<String, LoginAuthRecord, Boolean>>()
            val arguments = thirdArg<Array<out Any?>>()
            synchronized(records) {
                val entry = object : MutableEntry<String, LoginAuthRecord> {
                    override fun getKey() = key
                    override fun getValue(): LoginAuthRecord? = records[key]
                    override fun exists() = records.containsKey(key)
                    override fun remove() { records.remove(key) }
                    override fun setValue(value: LoginAuthRecord) { records[key] = value }
                    override fun <T : Any?> unwrap(type: Class<T>): T {
                        require(type.isInstance(this)) { "Unsupported entry unwrap: ${type.name}" }
                        return type.cast(this)
                    }
                }
                processor.process(entry, *arguments)
            }
        }
        every { cache.query(any<SqlFieldsQuery>()) } answers {
            val query = firstArg<SqlFieldsQuery>()
            mockk<FieldsQueryCursor<List<*>>>().also { cursor ->
                every { cursor.close() } returns Unit
                every { cursor.all } answers {
                    if (query.sql.startsWith("UPDATE ") && query.sql.contains(" SET password = ?")) {
                        fixture.nativeMutations.incrementAndGet()
                        val password = query.args[0] as String
                        val username = query.args[1] as String
                        val keys = records.entries.filter { it.value.username == username }.map { it.key }
                        keys.forEach { key -> records.computeIfPresent(key) { _, user -> user.copy(password = password) } }
                        listOf(listOf(keys.size.toLong()))
                    } else {
                        val byUsername = query.sql.contains(" WHERE ", ignoreCase = true)
                        if (!byUsername) protectedReads.incrementAndGet()
                        records.entries.filter { (_, user) ->
                            !byUsername || (user.username == query.args?.firstOrNull() && user.isActive)
                        }.map { (key, user) ->
                            listOf(key, user)
                        }
                    }
                }
            }
        }
        val nativeStorage = IgniteLoginAuthStorage(ignite, CacheConfig.fromJson(JsonObject().put("name", CacheName.LOGIN_AUTH)))
        val storageManager = mockk<StorageManager>(relaxed = true)
        every { storageManager.loginAuthStorage } returns nativeStorage
        every { storageManager.clientStorage } answers { fixture.rejectProtectedStorageAccess() }
        every { storageManager.publishAclStorage } answers { fixture.rejectProtectedStorageAccess() }
        every { storageManager.subscribeAclStorage } answers { fixture.rejectProtectedStorageAccess() }
        every { storageManager.ruleStorage } answers { fixture.rejectProtectedStorageAccess() }
        every { storageManager.actionConfigStorage } answers { fixture.rejectProtectedStorageAccess() }
        every { storageManager.connectorConfigStorage } answers { fixture.rejectProtectedStorageAccess() }
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(2))
        maxConcurrent?.let { vertx.configureBlockingTasks(it, maxQueued = 0) }
        val client = WebClient.create(vertx)
        Application.storageManager = storageManager
        Application.config = TaiyiConfig.fromJson(JsonObject())
        Application.nodeId = "management-authorization-test"
        Application.isCluster = false
        try {
            val port = ServerSocket(0).use { it.localPort }
            val deployment = vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(JsonObject()
                .put("port", port).put("jwt", JsonObject().put("secret", SECRET))
            )).coAwait()
            fixture = Fixture(vertx, client, port, deployment, nativeStorage, records, protectedReads)
            listOf("conn.user.status", "conn.kick.client").forEach { address ->
                vertx.eventBus().consumer<String>(address) { message ->
                    fixture.protectedOperations.incrementAndGet()
                    message.reply(JsonObject().put("online", true))
                }.completion().coAwait()
            }
            fixture.test()
        } finally {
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
        val storage: IgniteLoginAuthStorage,
        val records: ConcurrentHashMap<String, LoginAuthRecord>,
        val protectedReads: AtomicInteger
    ) {
        val nativeMutations = AtomicInteger()
        val protectedOperations = AtomicInteger()
        var beforeGet: (String) -> Unit = {}

        suspend fun login(username: String, password: String = "password"): HttpResponse<Buffer> =
            request(HttpMethod.POST, "/api/auth", body = JsonObject().put("username", username).put("password", password))

        suspend fun tokenFor(username: String): String {
            val response = login(username)
            assertEquals(200, response.statusCode())
            return response.bodyAsJsonObject().getString("token")
        }

        suspend fun adminToken(): String {
            records["actor-admin-id"] = LoginAuthRecord("actor-admin", PASSWORD_VECTOR,
                id = "actor-admin-id", roles = setOf("admin"))
            return tokenFor("actor-admin")
        }

        suspend fun request(method: HttpMethod, path: String, token: String? = null, body: JsonObject? = null): HttpResponse<Buffer> {
            val request = client.request(method, port, "127.0.0.1", path)
            token?.let { request.putHeader("Authorization", "Bearer $it") }
            return if (body == null) request.send().coAwait() else request.sendJsonObject(body).coAwait()
        }

        fun rejectProtectedStorageAccess(): Nothing {
            protectedOperations.incrementAndGet()
            error("Unauthorized request reached another management storage")
        }
    }

    private companion object {
        const val SECRET = "management-authorization-test-secret"
        // Independent OpenSSL Argon2id vector for plaintext "password" and salt 000102...0f.
        const val PASSWORD_VECTOR = "\$argon2id\$v=19\$m=19456,t=2,p=1\$AAECAwQFBgcICQoLDA0ODw\$OZA6NM05OHZDbmcc1pDf6Kuc57E0WafgTsDk8GlN2w0"

        @JvmStatic
        fun validRoles() = listOf(
            Arguments.of(null, setOf("client")),
            Arguments.of(JsonArray(), emptySet<String>()),
            Arguments.of(JsonArray(listOf("sensor-client", "reader_2")), setOf("sensor-client", "reader_2")),
            (listOf("a".repeat(64)) + (1..15).map { "role-$it" }).let {
                Arguments.of(JsonArray(it), it.toSet())
            }
        )

        @JvmStatic
        fun invalidRoles() = listOf(
            Arguments.of(null as Any?),
            Arguments.of("admin"),
            Arguments.of(JsonObject().put("admin", true)),
            Arguments.of(JsonArray().add(null)),
            Arguments.of(JsonArray(listOf(1))),
            Arguments.of(JsonArray(listOf("Admin"))),
            Arguments.of(JsonArray(listOf(" admin"))),
            Arguments.of(JsonArray(listOf("admin "))),
            Arguments.of(JsonArray(listOf(""))),
            Arguments.of(JsonArray(listOf("1admin"))),
            Arguments.of(JsonArray(listOf("admin!"))),
            Arguments.of(JsonArray(listOf("a".repeat(65)))),
            Arguments.of(JsonArray((1..17).map { "role-$it" })),
            Arguments.of(JsonArray((1..17).map { "admin" }))
        )

        @JvmStatic
        fun managementRoutes(): List<Arguments> {
            val reads = listOf(
                "/api/auth/users", "/api/devices/", "/api/devices/target", "/api/acl/publish", "/api/acl/subscribe",
                "/api/metrics/summary", "/api/metrics/timeseries?metric=cpu", "/api/metrics/nodes",
                "/api/rules", "/api/rules/", "/api/rules/event-types", "/api/rules/target",
                "/api/actions", "/api/actions/types", "/api/actions/connectors", "/api/actions/target",
                "/api/connectors", "/api/connectors/types", "/api/connectors/target",
                "/api/cluster/nodes", "/api/user/target/status",
                "/api/%61uth/users", "/api/auth/%75sers", "/api/auth/./users", "/api/rules/../auth/users",
                "/api//auth/users", "/api/auth/users/", "/api/auth/users?roles=admin", "/api/auth", "/api/bootstrap/admin"
            ).map { Arguments.of(HttpMethod.GET, it) }
            val posts = listOf(
                "/api/auth/users", "/api/acl/publish", "/api/acl/subscribe", "/api/devices/target/kick", "/api/user/target/kick",
                "/api/rules/", "/api/rules/target/enable", "/api/rules/target/disable", "/api/actions/",
                "/api/connectors/", "/api/connectors/target/test"
            ).map { Arguments.of(HttpMethod.POST, it) }
            val puts = listOf(
                "/api/auth/users/ordinary-user", "/api/acl/publish/target", "/api/acl/subscribe/target",
                "/api/rules/target", "/api/actions/target", "/api/connectors/target", "/api/auth"
            ).map { Arguments.of(HttpMethod.PUT, it) }
            val deletes = listOf(
                "/api/auth/users/ordinary-user", "/api/acl/publish/target", "/api/acl/subscribe/target",
                "/api/rules/target", "/api/actions/target", "/api/connectors/target"
            ).map { Arguments.of(HttpMethod.DELETE, it) }
            return reads + posts + puts + deletes
        }

        @JvmStatic
        fun invalidIdentities(): List<Arguments> {
            val missing = listOf("sub", "username").map { key -> Arguments.of(identity().apply { remove(key) }) }
            val malformed = listOf(null, "", " ", 123, JsonArray(listOf("ordinary-user-id")), JsonObject())
                .flatMap { value -> listOf(
                    Arguments.of(identity().put("sub", value)),
                    Arguments.of(identity().put("username", value))
                ) }
            return missing + malformed + Arguments.of(identity().put("username", "different-user"))
        }

        fun identity(id: String = "ordinary-user-id", username: String = "ordinary-user") = JsonObject()
            .put("sub", id).put("username", username).put("iss", "taiyi-mqtt-broker").put("aud", "taiyi-clients")
            .put("exp", System.currentTimeMillis() / 1000 + 3600)

        // Independent JDK HMAC signer; production JWT issuance is not this test's oracle.
        fun sign(claims: JsonObject): String {
            val encoder = Base64.getUrlEncoder().withoutPadding()
            val header = encoder.encodeToString(JsonObject().put("alg", "HS256").put("typ", "JWT").encode().toByteArray(Charsets.UTF_8))
            val payload = encoder.encodeToString(claims.encode().toByteArray(Charsets.UTF_8))
            val input = "$header.$payload"
            val mac = Mac.getInstance("HmacSHA256")
            mac.init(SecretKeySpec(SECRET.toByteArray(Charsets.UTF_8), "HmacSHA256"))
            return "$input.${encoder.encodeToString(mac.doFinal(input.toByteArray(Charsets.UTF_8)))}"
        }
    }
}
