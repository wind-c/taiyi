package com.wind.taiyi.verticles

import com.wind.taiyi.support.prepareEmptyOwnedSessionHeaderScan
import com.wind.taiyi.support.prepareEmptyOwnedSessionSchema
import com.wind.taiyi.Application
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.verticles.api.ApiServerVerticle
import com.wind.taiyi.verticles.ruleengine.ConnectorFactory
import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import com.wind.taiyi.verticles.ruleengine.action.ActionType
import com.wind.taiyi.verticles.ruleengine.action.ExecutionMode
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import com.wind.taiyi.verticles.ruleengine.rule.EventType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConditionType
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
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
import org.apache.camel.impl.DefaultCamelContext
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.apache.ignite.IgniteLock
import org.apache.ignite.cache.query.FieldsQueryCursor
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.net.ServerSocket
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit

class ConfigReferenceDeleteFailureTest {
    @ParameterizedTest // 引用查询、物化或转换失败均须返回错误并保留目标，普通异常也不能被忽略。
    @CsvSource(
        "actions, query", "actions, materialization", "actions, mapping", "actions, generic",
        "connectors, query", "connectors, materialization", "connectors, mapping", "connectors, generic"
    )
    fun `failed reference reads prevent deleting configuration`(resource: String, stage: String) = withApi(resource) {
        when (stage) {
            "query" -> every { referenceCache.query(any<SqlFieldsQuery>()) } throws IgniteException("references unavailable")
            "materialization" -> every { referenceCursor.all } throws IgniteException("reference rows unavailable")
            "mapping" -> every { referenceCursor.all } returns listOf(referenceRow(resource).toMutableList().apply { this[0] = 99 })
            else -> every { referenceCache.query(any<SqlFieldsQuery>()) } throws IllegalStateException("reference query failed")
        }

        val response = delete()

        assertEquals(500, response.statusCode())
        assertFalse(response.bodyAsJsonObject().getBoolean("success"))
        assertEquals(200, get().statusCode(), "The target must remain accessible after failed reference checks")
        verify(exactly = 0) { targetCache.remove(any()) }
    }

    @ParameterizedTest // 查询成功且确无引用时，保持正常删除语义。
    @ValueSource(strings = ["actions", "connectors"])
    fun `configuration without references can still be deleted`(resource: String) = withApi(resource) {
        val response = delete()

        assertEquals(200, response.statusCode())
        assertEquals(404, get().statusCode())
        verify(exactly = 1) { targetCache.remove("target") }
    }

    @ParameterizedTest // 存在引用时继续返回明确冲突和引用方，不触发任何删除。
    @ValueSource(strings = ["actions", "connectors"])
    fun `referenced configuration still returns conflict`(resource: String) = withApi(resource) {
        every { referenceCursor.all } returns listOf(referenceRow(resource))

        val response = delete()

        assertEquals(409, response.statusCode())
        val expectedReference = if (resource == "actions") "referencing-rule" else "referencing-action"
        assertEquals(listOf(expectedReference), response.bodyAsJsonObject().getJsonObject("data").getJsonArray("referencedBy").list)
        assertEquals(200, get().statusCode())
        verify(exactly = 0) { targetCache.remove(any()) }
    }

    @ParameterizedTest // 目标正常缺失仍返回404，并且无须查询引用或执行删除。
    @ValueSource(strings = ["actions", "connectors"])
    fun `absent configuration remains not found without checking references`(resource: String) = withApi(resource) {
        every { targetCache.get("target") } returns null
        every { referenceCache.query(any<SqlFieldsQuery>()) } throws IgniteException("must not query absent target")

        assertEquals(404, delete().statusCode())
        verify(exactly = 0) { referenceCache.query(any<SqlFieldsQuery>()) }
        verify(exactly = 0) { targetCache.remove(any()) }
    }

    @Test // 删除被引用查询故障阻止时，也必须保留真实工厂内的连接器运行态。
    fun `failed reference checks retain the live connector`() = withApi("connectors") {
        val camel = DefaultCamelContext()
        try {
            camel.start()
            val config = ConnectorConfig("target", "target connector", ConnectorType.HTTP,
                mapOf("url" to "http://127.0.0.1:9/unused"))
            val connector = ConnectorFactory.create(config, camel).getOrThrow()
            connector.registerToCamelRegistry()
            every { referenceCache.query(any<SqlFieldsQuery>()) } throws IgniteException("actions unavailable")

            assertEquals(500, delete().statusCode())
            assertSame(connector, ConnectorFactory.get("target"))
            verify(exactly = 0) { targetCache.remove(any()) }
        } finally {
            try {
                ConnectorFactory.remove("target")
            } finally {
                camel.stop()
            }
        }
    }

    private fun referenceRow(resource: String): List<Any?> = if (resource == "actions") {
        listOf("referencing-rule", "Referenced rule", "SELECT * FROM messages", listOf("target"),
            "sensors/+", EventType.MESSAGE_PUBLISH, RuleConditionType.SQL, true, 1, null)
    } else {
        listOf(ActionConfig("referencing-action", "Referenced action", ActionType.MESSAGE_FORWARD, "target",
            emptyMap(), executionMode = ExecutionMode.SEQUENTIAL, enabled = true))
    }

    private fun withApi(resource: String, test: suspend Fixture.() -> Unit) = runBlocking<Unit> {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousConfig = runCatching { Application.config }.getOrNull()
        val ignite = mockk<Ignite>()
        val caches = mutableMapOf<String, IgniteCache<Any, Any>>()
        val cursors = mutableMapOf<String, FieldsQueryCursor<List<*>>>()
        val entries = mutableMapOf<String, ConcurrentHashMap<String, Any>>()
        every { ignite.getOrCreateCache(any<CacheConfiguration<Any, Any>>()) } answers {
            val configuration = firstArg<CacheConfiguration<Any, Any>>()
            val name = configuration.name
            caches.getOrPut(name) {
                val values = ConcurrentHashMap<String, Any>()
                entries[name] = values
                val cursor = mockk<FieldsQueryCursor<List<*>>>()
                cursors[name] = cursor
                every { cursor.all } returns emptyList()
                every { cursor.close() } returns Unit
                mockk<IgniteCache<Any, Any>>(relaxed = true).also { cache ->
                every { cache.get(any()) } returns null
                    every { cache.getConfiguration(any<Class<CacheConfiguration<Any, Any>>>()) } returns configuration
                    every { cache.name } returns name
                    every { cache.get(any()) } answers { values[firstArg<Any>().toString()] }
                    every { cache.remove(any()) } answers { values.remove(firstArg<Any>().toString()) != null }
                    every { cache.query(any<SqlFieldsQuery>()) } returns cursor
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
        val storage = IgniteStorageManager(ignite, CacheConfigurations.fromJson(JsonObject()))
        entries.getValue("LOGIN_AUTH")["authorization-admin-id"] = LoginAuthRecord(
            "authorization-admin", "unused", id = "authorization-admin-id", roles = setOf("admin"))
        val targetName = if (resource == "actions") "ACTION_CONFIGS" else "CONNECTOR_CONFIGS"
        val referenceName = if (resource == "actions") "RULES" else "ACTION_CONFIGS"
        entries.getValue(targetName)["target"] = if (resource == "actions") {
            ActionConfig("target", "target action", ActionType.MESSAGE_FORWARD, "connector", emptyMap(),
                executionMode = ExecutionMode.SEQUENTIAL)
        } else {
            ConnectorConfig("target", "target connector", ConnectorType.HTTP,
                mapOf("url" to "http://127.0.0.1:9/unused"))
        }
        Application.storageManager = storage
        Application.config = TaiyiConfig.fromJson(JsonObject())
        val vertx = Vertx.vertx()
        val client = WebClient.create(vertx)
        try {
            val port = ServerSocket(0).use { it.localPort }
            val secret = "config-reference-delete-test-secret"
            val token = JWTAuth.create(vertx, JWTAuthOptions().addPubSecKey(PubSecKeyOptions()
                .setAlgorithm("HS256").setBuffer(Buffer.buffer(secret))))
                .generateToken(JsonObject().put("sub", "authorization-admin-id")
                    .put("username", "authorization-admin"), JWTOptions()
                    .setAlgorithm("HS256").setIssuer("taiyi-mqtt-broker")
                    .setAudience(listOf("taiyi-clients")).setExpiresInSeconds(3600))
            withTimeout(10_000) {
                vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(
                    JsonObject().put("port", port).put("jwt", JsonObject().put("secret", secret))
                )).coAwait()
            }
            Fixture(client, port, token, resource, caches.getValue(targetName),
                caches.getValue(referenceName), cursors.getValue(referenceName)).test()
        } finally {
            try {
                client.close()
                withTimeout(10_000) { vertx.close().coAwait() }
            } finally {
                try {
                    storage.shutdown()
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
        val targetCache: IgniteCache<Any, Any>,
        val referenceCache: IgniteCache<Any, Any>,
        val referenceCursor: FieldsQueryCursor<List<*>>
    ) {
        suspend fun delete(): HttpResponse<Buffer> = withTimeout(5_000) {
            client.delete(port, "127.0.0.1", "/api/$resource/target")
                .putHeader("authorization", "Bearer $token").send().coAwait()
        }

        suspend fun get(): HttpResponse<Buffer> = withTimeout(5_000) {
            client.get(port, "127.0.0.1", "/api/$resource/target")
                .putHeader("authorization", "Bearer $token").send().coAwait()
        }
    }
}
