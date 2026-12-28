package com.wind.taiyi.verticles

import com.wind.taiyi.Application
import com.wind.taiyi.auth.PasswordHasher
import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.ignite.IgniteLoginAuthStorage
import com.wind.taiyi.verticles.api.ApiServerVerticle
import io.mockk.every
import io.mockk.mockk
import io.mockk.mockkConstructor
import io.mockk.mockkObject
import io.mockk.unmockkConstructor
import io.mockk.unmockkObject
import io.mockk.verify
import io.vertx.core.Context
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import io.vertx.mqtt.MqttAuth
import io.vertx.mqtt.MqttEndpoint
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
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
import org.bouncycastle.crypto.generators.Argon2BytesGenerator
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import org.junit.jupiter.params.provider.ValueSource
import java.net.ServerSocket
import java.security.MessageDigest
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import javax.cache.processor.EntryProcessor
import javax.cache.processor.MutableEntry

class PasswordMigrationTest {
    @ParameterizedTest
    @ValueSource(strings = ["short", " short "])
    fun `historical passwords outside the new write policy still log in and migrate over HTTP`(password: String) = withApi {
        val legacyHash = MessageDigest.getInstance("SHA-256").digest(password.toByteArray(Charsets.UTF_8))
            .joinToString("") { "%02x".format(it) }
        val original = seed("historical-policy-user", legacyHash)

        val firstLogin = withTimeout(10_000) { login(original.username, password) }

        assertEquals(200, firstLogin.statusCode())
        val migrated = requireNotNull(storage.getUser(original.username))
        assertTrue(migrated.password.startsWith(PHC_PREFIX))
        assertEquals(original.copy(password = migrated.password), migrated)
        assertEquals(200, withTimeout(10_000) { login(original.username, password) }.statusCode())
        assertEquals(401, withTimeout(10_000) { login(original.username, "wrong-password") }.statusCode())
    }

    @Test
    fun `HTTP login upgrades a legacy SHA-256 password without changing user metadata`() = withApi {
        val original = LoginAuthRecord(
            username = "legacy-user",
            password = LEGACY_HASH,
            isActive = true,
            createdAt = 1_700_000_000_000,
            lastLoginAt = 1_700_000_100_000,
            id = "legacy-user"
        )
        records["legacy-user"] = original

        val response = client.post(port, "127.0.0.1", "/api/auth")
            .sendJsonObject(JsonObject().put("username", "legacy-user").put("password", "password")).coAwait()

        assertEquals(200, response.statusCode())
        val migrated = requireNotNull(storage.getUser("legacy-user"))
        assertTrue(migrated.password.startsWith(PHC_PREFIX),
            "Successful legacy login must replace the SHA-256 password with Argon2id")
        assertEquals(original.id, migrated.id)
        assertEquals(original.username, migrated.username)
        assertEquals(original.createdAt, migrated.createdAt)
        assertEquals(original.lastLoginAt, migrated.lastLoginAt)
    }

    @Test
    fun `HTTP password reset performs KDF on a worker and replaces the login password`() = withApi {
        records["reset-user"] = LoginAuthRecord(
            username = "reset-user",
            password = LEGACY_HASH,
            id = "reset-user",
            roles = setOf("admin")
        )
        val login = client.post(port, "127.0.0.1", "/api/auth")
            .sendJsonObject(JsonObject().put("username", "reset-user").put("password", "password")).coAwait()
        assertEquals(200, login.statusCode())
        val token = login.bodyAsJsonObject().getString("token")
        val kdfWorkerThreads = CopyOnWriteArrayList<Boolean>()

        mockkObject(PasswordHasher)
        try {
            every {
                PasswordHasher.hash("replacement-password")
            } answers {
                kdfWorkerThreads.add(Context.isOnWorkerThread())
                callOriginal()
            }
            val reset = client.put(port, "127.0.0.1", "/api/auth/users/reset-user")
                .putHeader("Authorization", "Bearer $token")
                .sendJsonObject(JsonObject().put("password", "replacement-password")).coAwait()
            assertEquals(200, reset.statusCode())
        } finally {
            unmockkObject(PasswordHasher)
        }

        val updated = requireNotNull(storage.getUser("reset-user"))
        assertTrue(updated.password.startsWith(PHC_PREFIX))
        assertNotEquals("replacement-password", updated.password)
        val newLogin = client.post(port, "127.0.0.1", "/api/auth")
            .sendJsonObject(JsonObject().put("username", "reset-user").put("password", "replacement-password")).coAwait()
        val oldLogin = client.post(port, "127.0.0.1", "/api/auth")
            .sendJsonObject(JsonObject().put("username", "reset-user").put("password", "password")).coAwait()
        assertEquals(200, newLogin.statusCode())
        assertEquals(401, oldLogin.statusCode())
        assertTrue(kdfWorkerThreads.isNotEmpty(), "The real reset request must execute Argon2")
        assertTrue(kdfWorkerThreads.all { it }, "Password reset must execute Argon2 on a worker thread")
    }

    @ParameterizedTest
    @MethodSource("invalidCredentials")
    fun `wrong passwords and unsupported stored hashes remain unauthorized without migration`(
        storedHash: String,
        suppliedPassword: String
    ) = withApi {
        val original = seed("invalid-user", storedHash)

        assertEquals(401, login("invalid-user", suppliedPassword).statusCode())
        assertEquals(original, records["invalid-user"])
        verify(exactly = 0) { storage.cache.withNoRetries() }
    }

    @ParameterizedTest
    @ValueSource(strings = ["eventbus", "mqtt"])
    fun `EventBus and MQTT authentication upgrade the same legacy credentials`(entryPoint: String) = withApi {
        val original = seed("shared-user")

        val authenticated = when (entryPoint) {
            "eventbus" -> vertx.eventBus().request<Boolean>(
                "api.auth", mapOf("username" to "shared-user", "password" to "password")
            ).coAwait().body()
            else -> {
                val endpoint = mockk<MqttEndpoint>()
                every { endpoint.auth() } returns MqttAuth("shared-user", "password")
                every { endpoint.clientIdentifier() } returns "migration-client"
                every { endpoint.protocolVersion() } returns 5
                withContext(vertx.orCreateContext.dispatcher()) {
                    AuthManager(storageManager).authenticateUser(endpoint).first
                }
            }
        }

        assertTrue(authenticated)
        val migrated = requireNotNull(storage.getUser("shared-user"))
        assertTrue(migrated.password.startsWith(PHC_PREFIX))
        assertEquals(original.copy(password = migrated.password), migrated)
    }

    @ParameterizedTest
    @ValueSource(strings = ["password-reset", "deactivation", "another-login"])
    fun `migration rechecks the current credentials and preserves the concurrent winner`(winner: String) = withApi {
        val original = seed("racing-user")
        val current = when (winner) {
            "password-reset" -> original.copy(password = PasswordHasher.hash("replacement-password"))
            "deactivation" -> original.copy(isActive = false)
            else -> original.copy(password = PASSWORD_VECTOR)
        }
        beforeInvoke = { key -> records[key] = current }

        val response = login("racing-user")

        assertEquals(if (winner == "another-login") 200 else 401, response.statusCode())
        assertEquals(current, records["racing-user"], "Migration must preserve the entire winning record")
        if (winner == "password-reset") {
            assertEquals(200, login("racing-user", "replacement-password").statusCode())
        }
        verify(exactly = 1) { storage.cache.withNoRetries() }
    }

    @Test
    fun `unknown native migration outcome remains a server error without retry or authorization`() = withApi {
        val original = seed("unavailable-user")
        beforeInvoke = { throw IgniteException("Unknown migration commit outcome") }

        assertEquals(500, login("unavailable-user").statusCode())
        assertEquals(original, records["unavailable-user"])
        verify(exactly = 1) { storage.cache.withNoRetries() }
        verify(exactly = 1) {
            storage.cache.invoke(any<String>(), any<EntryProcessor<String, LoginAuthRecord, Boolean>>(), *anyVararg())
        }
    }

    @Test
    fun `HTTP user creation stores Argon2id and the created user can log in`() = withApi {
        seed("admin", PASSWORD_VECTOR, roles = setOf("admin"))
        val adminLogin = login("admin")
        assertEquals(200, adminLogin.statusCode())
        val token = adminLogin.bodyAsJsonObject().getString("token")

        val created = client.post(port, "127.0.0.1", "/api/auth/users")
            .putHeader("Authorization", "Bearer $token")
            .sendJsonObject(JsonObject().put("username", "created-user").put("password", "created-password")).coAwait()

        assertEquals(201, created.statusCode())
        val user = requireNotNull(storage.getUser("created-user"))
        assertTrue(user.password.startsWith(PHC_PREFIX))
        assertNotEquals("created-password", user.password)
        assertEquals(200, login("created-user", "created-password").statusCode())
        verify(exactly = 1) { storage.cache.put(any(), any()) }
    }

    @Test
    fun `two running KDF operations reject the third HTTP login and recover after physical completion`() = withApi(workerPoolSize = 4) {
        listOf("busy-one", "busy-two", "third-user").forEach { username ->
            seed(username, PASSWORD_VECTOR, roles = if (username == "third-user") setOf("admin") else null)
        }
        val initialLogin = login("third-user")
        assertEquals(200, initialLogin.statusCode())
        val token = initialLogin.bodyAsJsonObject().getString("token")
        val original = records["third-user"]
        val entered = CountDownLatch(2)
        val release = CountDownLatch(1)
        val finished = CountDownLatch(2)
        mockkConstructor(Argon2BytesGenerator::class)
        try {
            every {
                anyConstructed<Argon2BytesGenerator>().generateBytes(any<ByteArray>(), any<ByteArray>())
            } answers {
                entered.countDown()
                try {
                    check(release.await(20, TimeUnit.SECONDS)) { "Timed out waiting to release the HTTP KDF" }
                    callOriginal()
                } finally {
                    finished.countDown()
                }
            }
            coroutineScope {
                val running = listOf("busy-one", "busy-two").map { username ->
                    async(Dispatchers.Default) { login(username) }
                }
                try {
                    assertTrue(entered.await(5, TimeUnit.SECONDS), "Both physical KDF slots must be occupied")

                    val rejected = withTimeout(5_000) { login("third-user") }
                    assertEquals(503, rejected.statusCode())
                    assertEquals("1", rejected.getHeader("Retry-After"))
                    val rejectedReset = withTimeout(5_000) {
                        client.put(port, "127.0.0.1", "/api/auth/users/third-user")
                            .putHeader("Authorization", "Bearer $token")
                            .sendJsonObject(JsonObject().put("password", "replacement-password")).coAwait()
                    }
                    assertEquals(503, rejectedReset.statusCode())
                    assertEquals("1", rejectedReset.getHeader("Retry-After"))
                    assertEquals(original, records["third-user"], "Rejected reset must not change the stored hash")
                    release.countDown()
                    running.forEach { request -> assertEquals(200, withTimeout(5_000) { request.await() }.statusCode()) }
                    assertTrue(finished.await(5, TimeUnit.SECONDS))
                    assertEquals(200, login("third-user").statusCode())
                } finally {
                    release.countDown()
                    withContext(NonCancellable) {
                        withTimeout(10_000) { running.forEach { runCatching { it.await() } } }
                    }
                }
            }
        } finally {
            release.countDown()
            try {
                withContext(NonCancellable) {
                    withTimeout(10_000) { vertx.close().coAwait() }
                }
            } finally {
                unmockkConstructor(Argon2BytesGenerator::class)
            }
        }
    }

    private fun withApi(workerPoolSize: Int = 2, test: suspend Fixture.() -> Unit) = runBlocking<Unit> {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousCluster = Application.isCluster
        val ignite = mockk<Ignite>()
        val cache = mockk<IgniteCache<String, LoginAuthRecord>>()
        val lock = mockk<IgniteLock>()
        val records = ConcurrentHashMap<String, LoginAuthRecord>()
        lateinit var fixture: Fixture
        every { ignite.getOrCreateCache(any<CacheConfiguration<String, LoginAuthRecord>>()) } answers {
            val configuration = firstArg<CacheConfiguration<String, LoginAuthRecord>>()
            every { cache.getConfiguration(any<Class<CacheConfiguration<String, LoginAuthRecord>>>()) } returns configuration
            cache
        }
        every { ignite.reentrantLock(any(), any(), any(), any()) } returns lock
        every { lock.tryLock(any(), TimeUnit.MILLISECONDS) } returns true
        every { lock.unlock() } returns Unit
        every { cache.get(any()) } answers { records[firstArg<String>()] }
        every { cache.put(any(), any()) } answers { records[firstArg<String>()] = secondArg() }
        every { cache.withNoRetries() } returns cache
        every { cache.invoke(any<String>(), any<EntryProcessor<String, LoginAuthRecord, Boolean>>(), *anyVararg()) } answers {
            val key = firstArg<String>()
            val processor = secondArg<EntryProcessor<String, LoginAuthRecord, Boolean>>()
            val arguments = thirdArg<Array<out Any?>>()
            fixture.beforeInvoke(key)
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
                every { cursor.all } answers {
                    if (query.sql.startsWith("UPDATE ") && query.sql.contains(" SET password = ?")) {
                        val password = query.args[0] as String
                        val username = query.args[1] as String
                        val matchingKeys = records.entries.filter { it.value.username == username }.map { it.key }
                        matchingKeys.forEach { key -> records.computeIfPresent(key) { _, user -> user.copy(password = password) } }
                        listOf(listOf(matchingKeys.size.toLong()))
                    } else {
                        val username = query.args?.firstOrNull()
                        // QueryEntity maps SQL id to the cache key, even when the stored value has a null id.
                        records.entries.filter { it.value.username == username && it.value.isActive }.map { (key, user) ->
                            listOf(key, user)
                        }
                    }
                }
                every { cursor.close() } returns Unit
            }
        }
        val nativeStorage = IgniteLoginAuthStorage(ignite, CacheConfig.fromJson(JsonObject().put("name", CacheName.LOGIN_AUTH)))
        val storageManager = mockk<StorageManager>(relaxed = true)
        every { storageManager.loginAuthStorage } returns nativeStorage
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(workerPoolSize))
        val client = WebClient.create(vertx)
        Application.storageManager = storageManager
        Application.config = TaiyiConfig.fromJson(JsonObject())
        Application.nodeId = "password-migration-test"
        Application.isCluster = false
        try {
            val port = ServerSocket(0).use { it.localPort }
            fixture = Fixture(vertx, client, port, nativeStorage, storageManager, records)
            vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(JsonObject()
                .put("port", port).put("jwt", JsonObject().put("secret", "password-migration-test-secret"))
            )).coAwait()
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
        val storage: IgniteLoginAuthStorage,
        val storageManager: StorageManager,
        val records: ConcurrentHashMap<String, LoginAuthRecord>
    ) {
        var beforeInvoke: (String) -> Unit = {}

        fun seed(username: String, passwordHash: String = LEGACY_HASH, roles: Set<String>? = null) = LoginAuthRecord(
            username = username, password = passwordHash,
            createdAt = 1_700_000_000_000, lastLoginAt = 1_700_000_100_000, id = username, roles = roles
        ).also { records[username] = it }

        suspend fun login(username: String, password: String = "password") = client.post(port, "127.0.0.1", "/api/auth")
            .sendJsonObject(JsonObject().put("username", username).put("password", password)).coAwait()
    }

    private companion object {
        private const val LEGACY_HASH = "5e884898da28047151d0e56f8dc6292773603d0d6aabbdd62a11ef721d1542d8"
        private const val PHC_PREFIX = "\$argon2id\$v=19\$m=19456,t=2,p=1\$"
        // Independent OpenSSL Argon2id vector for plaintext "password" and salt 000102...0f.
        private const val PASSWORD_VECTOR = PHC_PREFIX + "AAECAwQFBgcICQoLDA0ODw\$OZA6NM05OHZDbmcc1pDf6Kuc57E0WafgTsDk8GlN2w0"

        @JvmStatic
        fun invalidCredentials() = listOf(
            Arguments.of(LEGACY_HASH, "wrong-password"),
            Arguments.of("not-a-hash", "password"),
            Arguments.of(PASSWORD_VECTOR.dropLast(1) + "?", "password"),
            Arguments.of(PASSWORD_VECTOR.replace("m=19456", "m=2147483647"), "password")
        )
    }
}
