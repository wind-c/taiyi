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
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.apache.ignite.IgniteLock
import org.apache.ignite.cache.query.FieldsQueryCursor
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import org.junit.jupiter.params.provider.ValueSource
import java.net.ServerSocket
import java.net.URLEncoder
import java.util.Base64
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

class CredentialWriteValidationTest {
    @Test
    fun `creating a user rejects a control character username before credential storage`() = withApi {
        val username = "rejected\u0001user"

        val response = withTimeout(10_000) {
            client.post(port, "127.0.0.1", "/api/auth/users")
                .putHeader("Authorization", "Bearer ${administratorToken()}")
                .sendJsonObject(JsonObject().put("username", username).put("password", "valid-new-password"))
                .coAwait()
        }

        assertEquals(400, response.statusCode())
        assertEquals(0, credentialQueries.get(), "Invalid new credentials must not query user storage")
        assertEquals(0, nativeWrites.get(), "Invalid new credentials must not create a user")
        assertNull(storage.getUser(username))
    }

    @Test
    fun `creating a user rejects a seven character password before credential storage`() = withApi {
        val username = "short-password-user"

        val response = withTimeout(10_000) {
            client.post(port, "127.0.0.1", "/api/auth/users")
                .putHeader("Authorization", "Bearer ${administratorToken()}")
                .sendJsonObject(JsonObject().put("username", username).put("password", "1234567"))
                .coAwait()
        }

        assertEquals(400, response.statusCode())
        assertEquals(0, credentialQueries.get(), "Invalid new credentials must not query user storage")
        assertEquals(0, nativeWrites.get(), "Invalid new credentials must not create a user")
        assertNull(storage.getUser(username))
    }

    @Test
    fun `resetting a password rejects seven characters before credential storage`() = withApi {
        val response = withTimeout(10_000) {
            client.put(port, "127.0.0.1", "/api/auth/users/operator")
                .putHeader("Authorization", "Bearer ${administratorToken()}")
                .sendJsonObject(JsonObject().put("password", "1234567"))
                .coAwait()
        }

        assertEquals(400, response.statusCode())
        assertEquals(0, credentialQueries.get(), "Invalid new passwords must not query user storage")
        assertEquals(0, nativeWrites.get(), "Invalid new passwords must not change credentials")
        assertEquals("unused", storage.getUser("operator")?.password)
    }

    @ParameterizedTest
    @MethodSource("invalidCreateCredentials")
    fun `creating a user reports the invalid field without querying or writing credentials`(
        field: String,
        value: Any?,
        missing: Boolean
    ) = withApi {
        val body = JsonObject().put("username", "new-user").put("password", "new-password")
        if (missing) body.remove(field) else body.put(field, value)

        val response = create(body)

        assertEquals(400, response.statusCode())
        assertEquals(field, response.bodyAsJsonObject().getString("field"))
        assertEquals(0, credentialQueries.get(), "Validation must precede the duplicate-user lookup")
        assertEquals(0, nativeWrites.get())
        assertEquals(setOf("operator"), records.values.map { it.username }.toSet())
    }

    @ParameterizedTest
    @MethodSource("invalidResetPasswords")
    fun `resetting a password reports invalid input without querying or changing credentials`(value: Any?) = withApi {
        val original = records["admin-id"]

        val response = reset("operator", JsonObject().put("password", value))

        assertEquals(400, response.statusCode())
        assertEquals("password", response.bodyAsJsonObject().getString("field"))
        assertEquals(0, credentialQueries.get())
        assertEquals(0, nativeWrites.get())
        assertEquals(original, records["admin-id"])
    }

    @Test
    fun `resetting a password without a changed field remains a bad request`() = withApi {
        val response = reset("operator", JsonObject())

        assertEquals(400, response.statusCode())
        assertEquals("user", response.bodyAsJsonObject().getString("field"))
        assertEquals(0, credentialQueries.get())
        assertEquals(0, nativeWrites.get())
    }

    @ParameterizedTest
    @MethodSource("validCredentials")
    fun `creating users accepts supported bounds whitespace and Unicode without changing credentials`(
        username: String,
        password: String
    ) = withApi {
        val created = create(JsonObject().put("username", username).put("password", password))

        assertEquals(201, created.statusCode())
        assertEquals(username, created.bodyAsJsonObject().getJsonObject("data").getString("username"))
        val stored = requireNotNull(storage.getUser(username))
        assertEquals(username, stored.username)
        assertTrue(stored.password.startsWith("\$argon2id\$"))
        assertNotEquals(password, stored.password)
        assertEquals(200, login(username, password).statusCode())
        if (username != username.trim()) assertEquals(401, login(username.trim(), password).statusCode())
        if (password != password.trim()) assertEquals(401, login(username, password.trim()).statusCode())
    }

    @ParameterizedTest
    @MethodSource("validCredentials")
    fun `reset accepts supported bounds whitespace and Unicode and replaces the login password`(
        username: String,
        password: String
    ) = withApi {
        val original = LoginAuthRecord(username, "unused", id = "reset-id", roles = setOf("client"))
        records["reset-id"] = original

        val reset = reset(username, JsonObject().put("password", password))

        assertEquals(200, reset.statusCode())
        assertEquals(username, reset.bodyAsJsonObject().getJsonObject("data").getString("username"))
        val updated = requireNotNull(storage.getUser(username))
        assertEquals(original.copy(password = updated.password), updated)
        assertTrue(updated.password.startsWith("\$argon2id\$"))
        assertNotEquals(password, updated.password)
        assertEquals(1, nativeWrites.get())
        assertEquals(200, login(username, password).statusCode())
        assertEquals(401, login(username, "unused").statusCode())
        if (password != password.trim()) assertEquals(401, login(username, password.trim()).statusCode())
    }

    @ParameterizedTest
    @MethodSource("historicalUsernames")
    fun `resetting historical usernames validates only the new password`(username: String) = withApi {
        val original = LoginAuthRecord(username, "historical-password-hash", id = "historical-id", roles = setOf("client"))
        records["historical-id"] = original

        val response = reset(username, JsonObject().put("password", "replacement-password"))

        assertEquals(200, response.statusCode())
        val updated = requireNotNull(storage.getUser(username))
        assertEquals(original.copy(password = updated.password), updated)
        assertEquals(200, login(username, "replacement-password").statusCode())
    }

    @ParameterizedTest
    @ValueSource(strings = ["read", "write", "read-illegal-argument", "write-illegal-argument"])
    fun `valid reset keeps native storage failures as server errors`(scenario: String) = withApi {
        val original = records["admin-id"]
        val failure = if (scenario.endsWith("illegal-argument")) IllegalArgumentException("Native operation rejected")
            else IgniteException("Native operation unavailable")
        val sqlPrefix = if (scenario.startsWith("read")) "SELECT " else "UPDATE "
        every { cache.query(match<SqlFieldsQuery> { it.sql.startsWith(sqlPrefix) }) } throws failure

        val response = reset("operator", JsonObject().put("password", "replacement-password"))

        assertEquals(500, response.statusCode(), "Native IllegalArgumentException must not become a validation error")
        assertEquals(original, records["admin-id"])
        assertEquals(0, nativeWrites.get())
    }

    @Test
    fun `valid password reset for a missing user remains not found`() = withApi {
        val response = reset("missing-user", JsonObject().put("password", "replacement-password"))

        assertEquals(404, response.statusCode())
        assertEquals(1, credentialQueries.get())
        assertEquals(0, nativeWrites.get())
        assertNull(storage.getUser("missing-user"))
    }

    private fun withApi(test: suspend Fixture.() -> Unit) = runBlocking<Unit> {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousCluster = Application.isCluster
        val records = ConcurrentHashMap<String, LoginAuthRecord>().apply {
            put("admin-id", LoginAuthRecord("operator", "unused", id = "admin-id", roles = setOf("admin")))
        }
        val credentialQueries = AtomicInteger()
        val nativeWrites = AtomicInteger()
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
        every { cache.get(any()) } answers { records[firstArg<String>()] }
        every { cache.put(any(), any()) } answers {
            nativeWrites.incrementAndGet()
            records[firstArg<String>()] = secondArg()
        }
        every { cache.query(any<SqlFieldsQuery>()) } answers {
            credentialQueries.incrementAndGet()
            val query = firstArg<SqlFieldsQuery>()
            mockk<FieldsQueryCursor<List<*>>>().also { cursor ->
                every { cursor.all } answers {
                    if (query.sql.startsWith("UPDATE ") && query.sql.contains(" SET password = ?")) {
                        val password = query.args[0] as String
                        val username = query.args[1] as String
                        val ids = records.entries.filter { it.value.username == username }.map { it.key }
                        nativeWrites.incrementAndGet()
                        ids.forEach { id -> records.computeIfPresent(id) { _, user -> user.copy(password = password) } }
                        listOf(listOf(ids.size.toLong()))
                    } else {
                        val username = query.args?.firstOrNull()
                        records.entries.filter { (_, user) -> user.username == username && user.isActive }
                            .map { (id, user) -> listOf(id, user) }
                    }
                }
                every { cursor.close() } returns Unit
            }
        }
        val storage = IgniteLoginAuthStorage(ignite,
            CacheConfig.fromJson(JsonObject().put("name", CacheName.LOGIN_AUTH)))
        val storageManager = mockk<StorageManager>()
        every { storageManager.loginAuthStorage } returns storage
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(2))
        vertx.configureBlockingTasks(maxConcurrent = 2, maxQueued = 0)
        val client = WebClient.create(vertx)
        Application.storageManager = storageManager
        Application.config = TaiyiConfig.fromJson(JsonObject())
        Application.nodeId = "credential-write-validation-test"
        Application.isCluster = false
        try {
            val port = ServerSocket(0).use { it.localPort }
            val config = JsonObject().put("port", port).put("jwt", JsonObject().put("secret", SECRET))
            withTimeout(10_000) {
                vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(config)).coAwait()
            }
            Fixture(client, port, storage, cache, records, credentialQueries, nativeWrites).test()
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
        val client: WebClient,
        val port: Int,
        val storage: IgniteLoginAuthStorage,
        val cache: IgniteCache<String, LoginAuthRecord>,
        val records: ConcurrentHashMap<String, LoginAuthRecord>,
        val credentialQueries: AtomicInteger,
        val nativeWrites: AtomicInteger
    ) {
        suspend fun create(body: JsonObject): HttpResponse<Buffer> = withTimeout(10_000) {
            client.post(port, "127.0.0.1", "/api/auth/users")
                .putHeader("Authorization", "Bearer ${administratorToken()}")
                .sendJsonObject(body).coAwait()
        }

        suspend fun reset(username: String, body: JsonObject): HttpResponse<Buffer> = withTimeout(10_000) {
            val encodedUsername = URLEncoder.encode(username, Charsets.UTF_8).replace("+", "%20")
            client.put(port, "127.0.0.1", "/api/auth/users/$encodedUsername")
                .putHeader("Authorization", "Bearer ${administratorToken()}")
                .sendJsonObject(body).coAwait()
        }

        suspend fun login(username: String, password: String): HttpResponse<Buffer> = withTimeout(10_000) {
            client.post(port, "127.0.0.1", "/api/auth")
                .sendJsonObject(JsonObject().put("username", username).put("password", password)).coAwait()
        }
    }

    private companion object {
        const val SECRET = "credential-write-validation-test-secret"

        @JvmStatic
        fun invalidCreateCredentials() = buildList {
            add(Arguments.of("username", null, true))
            listOf("", "   ", "u".repeat(129), "before\u007fafter", "before\u0085after", "before\nafter",
                null, 42, true, JsonObject().put("value", "user"), JsonArray().add("user")).forEach {
                add(Arguments.of("username", it, false))
            }
            add(Arguments.of("password", null, true))
            listOf("", "        ", "123456", "p".repeat(1025), null, 42, true,
                JsonObject().put("value", "password"), JsonArray().add("password")).forEach {
                add(Arguments.of("password", it, false))
            }
        }

        @JvmStatic
        fun invalidResetPasswords() = listOf("", "        ", "p".repeat(1025), null, 42, true,
            JsonObject().put("value", "password"), JsonArray().add("password")).map { Arguments.of(it) }

        @JvmStatic
        fun validCredentials() = listOf(
            Arguments.of("u", "12345678"),
            Arguments.of("u".repeat(128), "p".repeat(1024)),
            Arguments.of(" padded-user ", " padded-password "),
            Arguments.of("用户名🙂", " Unicode密码🙂 ")
        )

        @JvmStatic
        fun historicalUsernames() = listOf("u".repeat(129), "historical\u0001user").map { Arguments.of(it) }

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
