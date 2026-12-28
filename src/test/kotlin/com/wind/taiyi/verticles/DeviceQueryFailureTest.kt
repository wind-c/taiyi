package com.wind.taiyi.verticles

import com.wind.taiyi.Application
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.ClientRecord
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.ignite.IgniteClientStorage
import com.wind.taiyi.storage.ignite.IgniteLoginAuthStorage
import com.wind.taiyi.verticles.api.ApiServerVerticle
import io.mockk.every
import io.mockk.mockk
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.ext.auth.JWTOptions
import io.vertx.ext.auth.PubSecKeyOptions
import io.vertx.ext.auth.jwt.JWTAuth
import io.vertx.ext.auth.jwt.JWTAuthOptions
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.apache.ignite.IgniteLock
import org.apache.ignite.cache.query.FieldsQueryCursor
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.net.ServerSocket

class DeviceQueryFailureTest {
    @ParameterizedTest
    @ValueSource(strings = ["lookup", "query", "materialization"])
    fun `device storage failures return HTTP errors instead of missing or empty results`(stage: String) = withApi {
        val failure = IgniteException("device storage unavailable at $stage")
        val path = if (stage == "lookup") "/api/devices/failed-device" else "/api/devices/"
        when (stage) {
            "lookup" -> every { cache.get("failed-device") } throws failure
            "query" -> every { cache.query(any<SqlFieldsQuery>()) } throws failure
            else -> every { cursor.all } throws failure
        }

        val response = get(path)

        assertEquals(500, response.statusCode())
        val body = response.bodyAsJsonObject()
        assertFalse(body.getBoolean("success"))
        assertEquals("Internal server error", body.getString("error"))
        assertNull(body.getValue("data"), "A failed query must not be represented as a successful device result")
    }

    @Test
    fun `a successful lookup of an absent device still returns HTTP not found`() = withApi {
        val response = get("/api/devices/absent-device")

        assertEquals(404, response.statusCode())
        val body = response.bodyAsJsonObject()
        assertFalse(body.getBoolean("success"))
        assertEquals("Not found", body.getString("error"))
        assertEquals("Device not found: absent-device", body.getString("detail"))
    }

    @Test
    fun `a successful empty device query still returns an empty HTTP list`() = withApi {
        val response = get("/api/devices/")

        assertEquals(200, response.statusCode())
        val body = response.bodyAsJsonObject()
        assertTrue(body.getBoolean("success"))
        assertTrue(body.getJsonArray("data").isEmpty)
        assertEquals(0, body.getInteger("total"))
    }

    private fun withApi(test: suspend Fixture.() -> Unit) = runBlocking<Unit> {
        val vertx = Vertx.vertx()
        val client = WebClient.create(vertx)
        try {
            val ignite = mockk<Ignite>()
            val cache = mockk<IgniteCache<String, ClientRecord>>()
            val cursor = mockk<FieldsQueryCursor<List<*>>>()
            every { cache.get(any<String>()) } returns null
            every { cache.query(any<SqlFieldsQuery>()) } returns cursor
            every { cursor.all } returns emptyList()
            every { ignite.getOrCreateCache(any<CacheConfiguration<String, ClientRecord>>()) } returns cache
            val devices = IgniteClientStorage(ignite, CacheConfig.fromJson(JsonObject().put("name", "CLIENTS")))
            val authIgnite = mockk<Ignite>()
            val authCache = mockk<IgniteCache<String, LoginAuthRecord>>()
            every { authIgnite.getOrCreateCache(any<CacheConfiguration<String, LoginAuthRecord>>()) } answers {
                val configuration = firstArg<CacheConfiguration<String, LoginAuthRecord>>()
                every { authCache.getConfiguration(any<Class<CacheConfiguration<String, LoginAuthRecord>>>()) } returns configuration
                authCache
            }
            every { authIgnite.reentrantLock(any(), any(), any(), any()) } returns mockk<IgniteLock>()
            every { authCache.get("authorization-admin-id") } returns LoginAuthRecord(
                "authorization-admin", "unused", id = "authorization-admin-id", roles = setOf("admin"))
            val users = IgniteLoginAuthStorage(authIgnite, CacheConfig.fromJson(JsonObject().put("name", "LOGIN_AUTH")))
            val storage = mockk<StorageManager>(relaxed = true)
            every { storage.clientStorage } returns devices
            every { storage.loginAuthStorage } returns users
            Application.storageManager = storage
            Application.config = TaiyiConfig.fromJson(JsonObject())

            val port = ServerSocket(0).use { it.localPort }
            val secret = "device-query-failure-test-secret"
            val token = JWTAuth.create(vertx, JWTAuthOptions().addPubSecKey(PubSecKeyOptions()
                .setAlgorithm("HS256").setBuffer(Buffer.buffer(secret))))
                .generateToken(JsonObject().put("sub", "authorization-admin-id")
                    .put("username", "authorization-admin"), JWTOptions()
                    .setAlgorithm("HS256").setIssuer("taiyi-mqtt-broker")
                    .setAudience(listOf("taiyi-clients")).setExpiresInSeconds(3600))
            vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(
                JsonObject().put("port", port).put("jwt", JsonObject().put("secret", secret))
            )).coAwait()

            Fixture(client, port, token, cache, cursor).test()
        } finally {
            client.close()
            vertx.close().coAwait()
        }
    }

    private class Fixture(
        val client: WebClient,
        val port: Int,
        val token: String,
        val cache: IgniteCache<String, ClientRecord>,
        val cursor: FieldsQueryCursor<List<*>>
    ) {
        suspend fun get(path: String): HttpResponse<Buffer> = withTimeout(5_000) {
            client.get(port, "127.0.0.1", path)
                .putHeader("authorization", "Bearer $token").send().coAwait()
        }
    }
}
