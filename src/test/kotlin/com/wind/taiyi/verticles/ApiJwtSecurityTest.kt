package com.wind.taiyi.verticles

import com.wind.taiyi.support.prepareEmptyOwnedSessionHeaderScan
import com.wind.taiyi.support.prepareEmptyOwnedSessionSchema
import com.wind.taiyi.Application
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.ConfigValidator
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.AuthDataManager
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.ClientRecord
import com.wind.taiyi.storage.ClientStorage
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.verticles.api.ApiServerVerticle
import io.mockk.every
import io.mockk.mockk
import io.mockk.spyk
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.json.JsonObject
import io.vertx.core.json.JsonArray
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteLock
import org.apache.ignite.cache.query.FieldsQueryCursor
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.fail
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.MethodSource
import java.net.ServerSocket
import java.util.Base64
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

class ApiJwtSecurityTest {
    @Test
    fun `token from another issuer cannot reach a protected handler`() = withApi {
        val token = sign(claims().put("iss", "another-issuer"))

        assertEquals(401, status(token))
        assertEquals(0, protectedCalls.get())
        assertEquals(200, status(sign(claims())))
        assertEquals(1, protectedCalls.get())
    }

    @ParameterizedTest
    @ValueSource(strings = ["wrong", "missing", "empty"])
    fun `token without the intended audience cannot reach a protected handler`(scenario: String) = withApi {
        val claims = claims().apply {
            when (scenario) {
                "wrong" -> put("aud", "another-api")
                "missing" -> remove("aud")
                "empty" -> put("aud", emptyList<String>())
            }
        }

        assertEquals(401, status(sign(claims)))
        assertEquals(0, protectedCalls.get())
        assertEquals(200, status(sign(claims())))
        assertEquals(1, protectedCalls.get())
    }

    @Test
    fun `token without expiration cannot reach a protected handler`() = withApi {
        val claims = claims().apply { remove("exp") }

        assertEquals(401, status(sign(claims)))
        assertEquals(0, protectedCalls.get())
        assertEquals(200, status(sign(claims())))
        assertEquals(1, protectedCalls.get())
    }

    @ParameterizedTest
    @ValueSource(strings = ["exp-fraction", "iat-fraction", "nbf-fraction", "iat-overflow", "nbf-overflow"])
    fun `non integral or overflowing time claims are rejected`(scenario: String) = withApi {
        val claims = claims().apply {
            when (scenario) {
                "exp-fraction" -> put("exp", System.currentTimeMillis() / 1000 + 3600.5)
                "iat-fraction" -> put("iat", 0.5)
                "nbf-fraction" -> put("nbf", 0.5)
                "iat-overflow" -> put("iat", java.math.BigInteger("18446744073709551616"))
                "nbf-overflow" -> put("nbf", java.math.BigInteger("18446744073709551616"))
            }
        }

        assertEquals(401, status(sign(claims)))
        assertEquals(0, protectedCalls.get())
    }

    @ParameterizedTest
    @ValueSource(strings = ["HS256", "HS384", "HS512"])
    fun `login issues a token using the configured signing algorithm and claims`(algorithm: String) = withApi(algorithm) {
        val response = client.post(port, "127.0.0.1", "/api/auth")
            .sendJsonObject(JsonObject().put("username", "operator").put("password", PASSWORD)).coAwait()

        assertEquals(200, response.statusCode())
        val token = response.bodyAsJsonObject().getString("token")
        val parts = token.split('.')
        val header = JsonObject(String(Base64.getUrlDecoder().decode(parts[0]), Charsets.UTF_8))
        val payload = JsonObject(String(Base64.getUrlDecoder().decode(parts[1]), Charsets.UTF_8))
        assertEquals(algorithm, header.getString("alg"))
        assertEquals(ISSUER, payload.getString("iss"))
        // Vert.x encodes a single audience as a string; both JWT forms are valid.
        assertEquals(AUDIENCE, payload.getString("aud"))
        assertEquals("operator", payload.getString("username"))
        assertEquals("operator-id", payload.getString("sub"))
        assertEquals(120L, payload.getLong("exp") - payload.getLong("iat"))
        assertEquals(signature("${parts[0]}.${parts[1]}", algorithm, SECRET), parts[2])
        assertEquals(200, status(token))
        val otherAlgorithm = if (algorithm == "HS256") "HS512" else "HS256"
        assertEquals(401, status(sign(claims(), otherAlgorithm)))
        assertEquals(1, protectedCalls.get())
    }

    @ParameterizedTest
    @ValueSource(strings = ["blank-issuer", "blank-audience", "none", "unsupported", "zero", "sub-second", "overflow"])
    fun `invalid JWT policy is rejected by validation and direct deployment`(scenario: String) {
        val overrides = when (scenario) {
            "blank-issuer" -> JsonObject().put("issuer", " ")
            "blank-audience" -> JsonObject().put("audience", "")
            "none" -> JsonObject().put("algorithm", "none")
            "unsupported" -> JsonObject().put("algorithm", "RS256")
            "zero" -> JsonObject().put("expirationTime", 0L)
            "sub-second" -> JsonObject().put("expirationTime", 999L)
            else -> JsonObject().put("expirationTime", 2_147_483_648_000L)
        }
        val jwt = JsonObject().put("secret", SECRET).mergeIn(overrides)
        val result = ConfigValidator().validate(TaiyiConfig.fromJson(JsonObject().put("api", JsonObject().put("jwt", jwt))))
        val field = when (scenario) {
            "blank-issuer" -> "issuer"
            "blank-audience" -> "audience"
            "none", "unsupported" -> "algorithm"
            else -> "expiration"
        }

        assertTrue(result.errors.any { it.contains("JWT") && it.contains(field, ignoreCase = true) },
            "Expected JWT $field rejection, got ${result.errors}")
        assertThrows(IllegalArgumentException::class.java) {
            withApi(jwtOverrides = overrides) { fail<Unit>("Invalid JWT policy must fail before serving requests") }
        }
    }

    @ParameterizedTest
    @CsvSource("iss, missing", "iss, null", "iss, number", "iss, array", "aud, null", "aud, number",
        "aud, object", "exp, null", "exp, string", "exp, array", "iat, string", "nbf, string")
    fun `malformed claims return unauthorized instead of server errors`(field: String, kind: String) = withApi {
        val claims = claims().apply {
            when (kind) {
                "missing" -> remove(field)
                "null" -> putNull(field)
                "number" -> put(field, 7)
                "array" -> put(field, JsonArray().add("unexpected"))
                "object" -> put(field, JsonObject().put("value", AUDIENCE))
                "string" -> put(field, "1234567890")
            }
        }

        assertEquals(401, status(sign(claims)))
        assertEquals(0, protectedCalls.get())
        assertEquals(200, status(sign(claims())))
        assertEquals(1, protectedCalls.get())
    }

    @ParameterizedTest
    @ValueSource(strings = ["expired", "future-iat", "future-nbf"])
    fun `time validity is enforced with zero clock tolerance`(scenario: String) = withApi {
        val now = System.currentTimeMillis() / 1000
        val claims = claims().apply {
            when (scenario) {
                "expired" -> put("exp", now - 1)
                "future-iat" -> put("iat", now + 60)
                "future-nbf" -> put("nbf", now + 60)
            }
        }

        assertEquals(401, status(sign(claims)))
        assertEquals(0, protectedCalls.get())
    }

    @Test
    fun `valid audience arrays and optional time claims are accepted`() = withApi {
        val now = System.currentTimeMillis() / 1000
        val claims = claims().put("aud", JsonArray().add("other-api").add(AUDIENCE))
            .put("iat", now - 60).put("nbf", now - 30)

        assertEquals(200, status(sign(claims)))
        assertEquals(1, protectedCalls.get())
    }

    @ParameterizedTest
    @ValueSource(strings = ["none", "wrong-key", "tampered-signature", "embedded-key"])
    fun `untrusted signatures and header keys cannot authorize requests`(scenario: String) = withApi {
        val token = when (scenario) {
            "none" -> sign(claims(), "none")
            "wrong-key" -> sign(claims(), secret = "attacker-controlled-secret")
            "embedded-key" -> sign(claims(), secret = "attacker-controlled-secret", header = JsonObject()
                .put("jwk", JsonObject().put("kty", "oct").put("alg", "HS256")
                    .put("k", Base64.getUrlEncoder().withoutPadding()
                        .encodeToString("attacker-controlled-secret".toByteArray(Charsets.UTF_8)))))
            else -> sign(claims()).let { token ->
                val prefix = token.substringBeforeLast('.')
                val signature = token.substringAfterLast('.')
                "$prefix.${if (signature[0] == 'A') 'B' else 'A'}${signature.drop(1)}"
            }
        }

        assertEquals(401, status(token))
        assertEquals(0, protectedCalls.get())
        assertEquals(200, status(sign(claims())))
    }

    @Test
    fun `token header URLs do not become a key source`() = withApi {
        val fetches = AtomicInteger()
        val keyServer = vertx.createHttpServer().requestHandler { request ->
            fetches.incrementAndGet()
            request.response().end(JsonObject().put("keys", JsonArray()).encode())
        }.listen(0, "127.0.0.1").coAwait()
        try {
            val header = JsonObject().put("jku", "http://127.0.0.1:${keyServer.actualPort()}/keys")

            assertEquals(200, status(sign(claims(), header = header)))
            assertEquals(401, status(sign(claims(), secret = "untrusted-key", header = header)))
            assertEquals(0, fetches.get())
            assertEquals(1, protectedCalls.get())
        } finally {
            keyServer.close().coAwait()
        }
    }

    @ParameterizedTest
    @MethodSource("expirationBounds")
    fun `supported expiration boundaries issue finite tokens`(expiration: Long) = withApi(
        jwtOverrides = JsonObject().put("expirationTime", expiration)
    ) {
        val response = client.post(port, "127.0.0.1", "/api/auth")
            .sendJsonObject(JsonObject().put("username", "operator").put("password", PASSWORD)).coAwait()

        assertEquals(200, response.statusCode())
        val token = response.bodyAsJsonObject().getString("token")
        val payload = JsonObject(String(Base64.getUrlDecoder().decode(token.split('.')[1]), Charsets.UTF_8))
        assertEquals(expiration / 1000, payload.getLong("exp") - payload.getLong("iat"))
    }

    @Test
    fun `missing bearer token remains unauthorized`() = withApi {
        val response = client.get(port, "127.0.0.1", "/api/user/client/status").send().coAwait()

        assertEquals(401, response.statusCode())
        assertEquals(0, protectedCalls.get())
    }

    private fun withApi(algorithm: String = "HS256", jwtOverrides: JsonObject = JsonObject(),
                        test: suspend Fixture.() -> Unit) = runBlocking<Unit> {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousCluster = Application.isCluster
        val storedPassword = AuthDataManager.hashPassword(PASSWORD)
        val operator = LoginAuthRecord("operator", storedPassword, createdAt = 1_000L,
            id = "operator-id", roles = setOf("admin"))
        val ignite = mockk<Ignite>()
        every { ignite.getOrCreateCache(any<CacheConfiguration<Any, Any>>()) } answers {
            val configuration = firstArg<CacheConfiguration<Any, Any>>()
            mockk<IgniteCache<Any, Any>>(relaxed = true).also { cache ->
                every { cache.get(any()) } returns null
                every { cache.getConfiguration(any<Class<CacheConfiguration<Any, Any>>>()) } returns configuration
                if (configuration.name == "LOGIN_AUTH") {
                    every { cache.get("operator-id") } returns operator
                }
                every { cache.query(any<SqlFieldsQuery>()) } answers {
                    val query = firstArg<SqlFieldsQuery>()
                    mockk<FieldsQueryCursor<List<*>>>().also { cursor ->
                        every { cursor.close() } returns Unit
                        every { cursor.all } returns if (query.args?.firstOrNull() == "operator") {
                            listOf(listOf("operator-id", operator))
                        } else emptyList()
                    }
                }
                cache.prepareEmptyOwnedSessionHeaderScan(configuration.name)
            }
        }
        val creationLock = mockk<IgniteLock>()
        every { ignite.reentrantLock(any(), any(), any(), any()) } returns creationLock
        every { creationLock.tryLock(any(), TimeUnit.MILLISECONDS) } returns true
        every { creationLock.unlock() } returns Unit
        every { ignite.close() } returns Unit
        ignite.prepareEmptyOwnedSessionSchema()
        val storage = spyk(IgniteStorageManager(ignite, CacheConfigurations.fromJson(JsonObject())))
        val owner = SessionOwner("client", "jwt-session", 1, "jwt-test-node", UUID.randomUUID(), "jwt-connection")
        val clients = mockk<ClientStorage>()
        every { clients.getClient("client") } returns ClientRecord(
            "client", true, nodeId = owner.nodeId, sessionOwner = owner)
        every { storage.clientStorage } returns clients
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(2))
        val client = WebClient.create(vertx)
        Application.storageManager = storage
        Application.config = TaiyiConfig.fromJson(JsonObject())
        Application.nodeId = "jwt-test-node"
        Application.isCluster = false
        try {
            val calls = AtomicInteger()
            val consumer = vertx.eventBus().consumer<String>(EventBusAddress.clientStatusAddr("jwt-test-node")) { message ->
                calls.incrementAndGet()
                message.reply(JsonObject().put("clientId", message.body()).put("online", true))
            }
            consumer.completion().coAwait()
            val port = ServerSocket(0).use { it.localPort }
            vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(JsonObject()
                .put("port", port).put("jwt", JsonObject()
                    .put("secret", SECRET).put("issuer", ISSUER).put("audience", AUDIENCE)
                    .put("algorithm", algorithm).put("expirationTime", 120_000L).mergeIn(jwtOverrides))
            )).coAwait()
            Fixture(vertx, client, port, calls).test()
        } finally {
            try {
                client.close()
                withTimeout(10_000) { vertx.close().coAwait() }
            } finally {
                storage.shutdown()
                previousStorage?.let { Application.storageManager = it }
                previousConfig?.let { Application.config = it }
                previousNode?.let { Application.nodeId = it }
                Application.isCluster = previousCluster
            }
        }
    }

    private class Fixture(val vertx: Vertx, val client: WebClient, val port: Int, val protectedCalls: AtomicInteger) {
        suspend fun status(token: String): Int = withTimeout(5_000) {
            client.get(port, "127.0.0.1", "/api/user/client/status")
                .putHeader("Authorization", "Bearer $token").send().coAwait().statusCode()
        }
    }

    private companion object {
        const val SECRET = "jwt-security-test-secret-with-64-characters-for-all-hmac-algorithms!"
        const val ISSUER = "test-taiyi-issuer"
        const val AUDIENCE = "test-management-api"
        const val PASSWORD = "jwt-login-password"

        @JvmStatic
        fun expirationBounds() = listOf(1_000L, 2_147_483_647_000L)

        fun claims(): JsonObject = JsonObject().put("iss", ISSUER).put("aud", AUDIENCE)
            .put("sub", "operator-id").put("username", "operator")
            .put("exp", System.currentTimeMillis() / 1000 + 3600)

        // Independent JDK signer: production token generation is not the test oracle.
        fun sign(claims: JsonObject, algorithm: String = "HS256", secret: String = SECRET,
                 header: JsonObject = JsonObject()): String {
            val encoder = Base64.getUrlEncoder().withoutPadding()
            val encodedHeader = encoder.encodeToString(header.copy().put("alg", algorithm).put("typ", "JWT")
                .encode().toByteArray(Charsets.UTF_8))
            val payload = encoder.encodeToString(claims.encode().toByteArray(Charsets.UTF_8))
            val input = "$encodedHeader.$payload"
            return "$input.${if (algorithm == "none") "" else signature(input, algorithm, secret)}"
        }

        fun signature(input: String, algorithm: String, secret: String): String {
            val macAlgorithm = "HmacSHA" + algorithm.removePrefix("HS")
            val mac = Mac.getInstance(macAlgorithm)
            mac.init(SecretKeySpec(secret.toByteArray(Charsets.UTF_8), macAlgorithm))
            return Base64.getUrlEncoder().withoutPadding().encodeToString(mac.doFinal(input.toByteArray(Charsets.UTF_8)))
        }
    }
}
