package com.wind.taiyi.verticles

import com.wind.taiyi.Application
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.ignite.IgniteActionConfigStorage
import com.wind.taiyi.storage.ignite.IgniteConnectorConfigStorage
import com.wind.taiyi.storage.ignite.IgniteLoginAuthStorage
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.api.ApiServerVerticle
import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import com.wind.taiyi.verticles.ruleengine.action.ActionType
import com.wind.taiyi.verticles.ruleengine.action.ExecutionMode
import com.wind.taiyi.verticles.ruleengine.action.RetryConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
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
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.net.ServerSocket
import java.util.Base64
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

class ApiSensitiveConfigRoundTripTest {
    @Test
    fun `editing a connector from its masked listing preserves the stored credential`() = withApi {
        val created = request(HttpMethod.POST, "/api/connectors", JsonObject()
            .put("name", "Original connector").put("type", "HTTP")
            .put("config", JsonObject().put("url", "http://example.invalid/original")
                .put("password", "original-connector-password")))
        assertEquals(201, created.statusCode())
        val id = created.bodyAsJsonObject().getJsonObject("data").getString("id")
        val listing = request(HttpMethod.GET, "/api/connectors")
        assertEquals(200, listing.statusCode())
        val edit = listing.bodyAsJsonObject().getJsonArray("data").getJsonObject(0)
        assertEquals("******", edit.getJsonObject("config").getString("password"))
        edit.put("name", "Edited connector")
        edit.getJsonObject("config").put("url", "http://example.invalid/edited")

        val updated = request(HttpMethod.PUT, "/api/connectors/$id", edit)

        assertEquals(200, updated.statusCode())
        // The HTTP GET masks both real and accidentally overwritten credentials;
        // the agreed public storage boundary distinguishes these two outcomes.
        val persisted = requireNotNull(connectors.getConnectorConfig(id))
        assertEquals("original-connector-password", persisted.configParams["password"])
        assertEquals("Edited connector", persisted.name)
        assertEquals("http://example.invalid/edited", persisted.configParams["url"])
        val retrieved = request(HttpMethod.GET, "/api/connectors/$id")
        assertEquals(200, retrieved.statusCode())
        assertEquals("******", retrieved.bodyAsJsonObject().getJsonObject("data")
            .getJsonObject("config").getString("password"))
    }

    @Test
    fun `a concurrent credential rotation defeats a stale masked connector update`() = withApi {
        val created = request(HttpMethod.POST, "/api/connectors", JsonObject()
            .put("name", "Original connector").put("type", "HTTP")
            .put("config", JsonObject().put("url", "http://example.invalid/original")
                .put("password", "original-connector-password")))
        assertEquals(201, created.statusCode())
        val id = created.bodyAsJsonObject().getJsonObject("data").getString("id")
        val detail = request(HttpMethod.GET, "/api/connectors/$id")
        assertEquals(200, detail.statusCode())
        val staleEdit = detail.bodyAsJsonObject().getJsonObject("data").put("name", "Stale connector edit")
        assertEquals("******", staleEdit.getJsonObject("config").getString("password"))
        val rotation = staleEdit.copy().put("name", "Rotated connector")
        rotation.getJsonObject("config").put("password", "rotated-connector-password")
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val first = AtomicBoolean(true)
        beforeConnectorUpdate.set {
            if (first.compareAndSet(true, false)) {
                entered.complete(Unit)
                check(release.await(10, TimeUnit.SECONDS))
            }
        }

        coroutineScope {
            val pending = async { request(HttpMethod.PUT, "/api/connectors/$id", staleEdit) }
            try {
                withTimeout(5_000) { entered.await() }
                val rotated = withTimeout(5_000) { request(HttpMethod.PUT, "/api/connectors/$id", rotation) }
                assertEquals(200, rotated.statusCode())

                release.countDown()

                assertEquals(409, withTimeout(5_000) { pending.await() }.statusCode())
                val persisted = requireNotNull(connectors.getConnectorConfig(id))
                assertEquals("rotated-connector-password", persisted.configParams["password"])
                assertEquals("Rotated connector", persisted.name)
            } finally {
                release.countDown()
                withContext(NonCancellable) { withTimeout(10_000) { pending.await() } }
            }
        }
    }

    @Test
    fun `editing an action from its masked listing preserves the stored credential`() = withApi {
        val createdConnector = request(HttpMethod.POST, "/api/connectors", JsonObject()
            .put("name", "Action connector").put("type", "HTTP")
            .put("config", JsonObject().put("url", "http://example.invalid/action")))
        assertEquals(201, createdConnector.statusCode())
        val connectorId = createdConnector.bodyAsJsonObject().getJsonObject("data").getString("id")
        val created = request(HttpMethod.POST, "/api/actions", JsonObject()
            .put("name", "Original action").put("type", "MESSAGE_FORWARD").put("connectorId", connectorId)
            .put("config", JsonObject().put("topic", "original/topic").put("secret", "original-action-secret")))
        assertEquals(201, created.statusCode())
        val id = created.bodyAsJsonObject().getJsonObject("data").getString("id")
        val listing = request(HttpMethod.GET, "/api/actions")
        assertEquals(200, listing.statusCode())
        val edit = listing.bodyAsJsonObject().getJsonArray("data").getJsonObject(0)
        assertEquals("******", edit.getJsonObject("config").getString("secret"))
        edit.put("name", "Edited action")
        edit.getJsonObject("config").put("topic", "edited/topic")

        val updated = request(HttpMethod.PUT, "/api/actions/$id", edit)

        assertEquals(200, updated.statusCode())
        val persisted = requireNotNull(actions.getActionConfig(id))
        assertEquals("original-action-secret", persisted.actionParams["secret"])
        assertEquals("Edited action", persisted.name)
        assertEquals("edited/topic", persisted.actionParams["topic"])
        val retrieved = request(HttpMethod.GET, "/api/actions/$id")
        assertEquals(200, retrieved.statusCode())
        assertEquals("******", retrieved.bodyAsJsonObject().getJsonObject("data")
            .getJsonObject("config").getString("secret"))
    }

    @ParameterizedTest
    @CsvSource("connectors, create", "connectors, update", "actions, create", "actions, update")
    fun `a mask without a stored sensitive value is rejected without changing configuration`(
        resource: String, operation: String
    ) = withApi {
        assertMissingMaskRejected(resource, operation, "config")
    }

    @ParameterizedTest
    @CsvSource("connectors, create, configParams", "connectors, update, configParams",
        "actions, create, actionParams", "actions, update, actionParams")
    fun `backend parameter aliases also reject a mask without a stored value`(
        resource: String, operation: String, alias: String
    ) = withApi {
        assertMissingMaskRejected(resource, operation, alias)
    }

    @ParameterizedTest
    @CsvSource("connectors, config", "connectors, configParams", "actions, config", "actions, actionParams")
    fun `configuration aliases preserve masks rotate credentials and retain replacement semantics`(
        resource: String, alias: String
    ) = withApi {
        // These are explicit public-format examples, independent of the masker's key classifier.
        val sensitive = linkedMapOf("PASSWORD" to "password-value", "client-secret" to "secret-value",
            "key" to "key-value", "tls_key" to "tls-key-value", "refreshToken" to "token-value",
            "apiKey" to "api-key-value")
        val original = sensitive + mapOf("topic" to "******", "ordinary" to "original-value")
        val id = createResource(resource, alias, JsonObject(original),
            legacyRetry = if (resource == "actions") RetryConfig(4, 250L, 1.5) else null)
        val listing = request(HttpMethod.GET, "/api/$resource")
        assertEquals(200, listing.statusCode())
        val listed = listing.bodyAsJsonObject().getJsonArray("data").getJsonObject(0)
        val detail = read(resource, id)
        if (resource == "actions") {
            val retry = detail.getJsonObject("retry")
            assertEquals(4, retry.getInteger("maxAttempts"))
            assertEquals(250L, retry.getLong("initialDelayMs"))
            assertEquals(1.5, retry.getDouble("delayMultiplier"))
            assertEquals("PARALLEL", detail.getString("executionMode"))
            assertTrue(detail.getBoolean("enabled"))
        }
        for (view in listOf(listed, detail)) {
            val visible = view.getJsonObject("config")
            sensitive.keys.forEach { key -> assertEquals("******", visible.getString(key), key) }
            assertEquals("******", visible.getString("topic"), "A non-sensitive literal mask must be retained")
            assertEquals("original-value", visible.getString("ordinary"))
            sensitive.values.forEach { secret -> assertFalse(view.encode().contains(secret)) }
        }
        val edit = detail.copy().put("name", "Edited configuration")
            .put("type", if (resource == "connectors") "MYSQL" else "MESSAGE_TRANSFORM")
        val editedParams = edit.getJsonObject("config").copy().put("ordinary", "edited-value")
        edit.remove("config")
        edit.put(alias, editedParams)
        val changedConnector = if (resource == "actions") createConnector("Replacement connector") else null
        if (changedConnector != null) {
            edit.put("connectorId", changedConnector)
                .put("executionMode", "SEQUENTIAL").put("enabled", false)
        }

        assertEquals(200, request(HttpMethod.PUT, "/api/$resource/$id", edit).statusCode())

        val afterEdit = original + mapOf("ordinary" to "edited-value")
        assertEquals(afterEdit, persistedConfig(resource, id))
        assertEquals("Edited configuration", persistedName(resource, id))
        if (resource == "connectors") {
            assertEquals(ConnectorType.HTTP, requireNotNull(connectors.getConnectorConfig(id)).type)
        } else {
            val action = requireNotNull(actions.getActionConfig(id))
            assertEquals(ActionType.MESSAGE_FORWARD, action.type)
            assertEquals(changedConnector, action.connectorId)
            assertEquals(RetryConfig(4, 250L, 1.5), action.retry)
            assertEquals(ExecutionMode.SEQUENTIAL, action.executionMode)
            assertFalse(action.enabled)
        }

        // Only a new explicit value rotates this key; every other returned mask retains its value.
        editedParams.put("PASSWORD", "rotated-password")
        assertEquals(200, request(HttpMethod.PUT, "/api/$resource/$id", edit).statusCode())
        assertEquals(afterEdit + mapOf("PASSWORD" to "rotated-password"), persistedConfig(resource, id))
        assertEquals("******", read(resource, id).getJsonObject("config").getString("PASSWORD"))

        editedParams.put("PASSWORD", "")
        assertEquals(200, request(HttpMethod.PUT, "/api/$resource/$id", edit).statusCode())
        assertEquals(afterEdit + mapOf("PASSWORD" to ""), persistedConfig(resource, id))

        editedParams.remove("PASSWORD")
        assertEquals(200, request(HttpMethod.PUT, "/api/$resource/$id", edit).statusCode())
        assertEquals(afterEdit - "PASSWORD", persistedConfig(resource, id))

        edit.remove(alias)
        assertEquals(200, request(HttpMethod.PUT, "/api/$resource/$id", edit).statusCode())
        assertTrue(persistedConfig(resource, id).isEmpty(), "An omitted config object keeps the existing whole-map replacement contract")
        assertTrue(read(resource, id).getJsonObject("config").isEmpty)
        if (resource == "actions") {
            val action = requireNotNull(actions.getActionConfig(id))
            assertEquals(ActionType.MESSAGE_FORWARD, action.type)
            assertEquals(changedConnector, action.connectorId)
            assertEquals(RetryConfig(4, 250L, 1.5), action.retry)
            assertEquals(ExecutionMode.SEQUENTIAL, action.executionMode)
            assertFalse(action.enabled)
        }
    }

    @Test
    fun `new action retry settings are rejected before storage`() = withApi {
        val body = JsonObject().put("name", "New action").put("type", "MESSAGE_FORWARD")
            .put("connectorId", createConnector()).put("config", JsonObject())
        val writesBefore = unconditionalWrites.getValue("actions").get()

        for (retry in listOf(JsonObject().put("maxAttempts", 4), JsonObject(), "invalid")) {
            val response = request(HttpMethod.POST, "/api/actions", body.copy().put("retry", retry))
            assertEquals(400, response.statusCode())
            assertEquals("retry", response.bodyAsJsonObject().getString("field"))
        }
        assertEquals(writesBefore, unconditionalWrites.getValue("actions").get())

        for (valid in listOf(body, body.copy().putNull("retry"))) {
            assertEquals(201, request(HttpMethod.POST, "/api/actions", valid).statusCode())
        }
    }

    @Test
    fun `legacy retry settings remain readable and survive unrelated action edits`() = withApi {
        val retry = RetryConfig(4, 250L, 1.5)
        val id = createResource("actions", "config", JsonObject(), legacyRetry = retry)
        val path = "/api/actions/$id"
        val detail = read("actions", id)
        val listing = request(HttpMethod.GET, "/api/actions")
        assertEquals(200, listing.statusCode())
        val listed = listing.bodyAsJsonObject().getJsonArray("data").getJsonObject(0)
        val expectedRetry = JsonObject().put("maxAttempts", 4).put("initialDelayMs", 250L).put("delayMultiplier", 1.5)
        for (view in listOf(detail, listed)) {
            assertEquals(false, view.getBoolean("retrySupported"))
            assertEquals(expectedRetry, view.getJsonObject("retry"))
        }

        val omitted = detail.copy().put("name", "Omitted retry")
        omitted.remove("retry")
        for (valid in listOf(omitted, omitted.copy().putNull("retry"), detail.copy().put("name", "Echoed retry"))) {
            assertEquals(200, request(HttpMethod.PUT, path, valid).statusCode())
            val persisted = requireNotNull(actions.getActionConfig(id))
            assertEquals(valid.getString("name"), persisted.name)
            assertEquals(retry, persisted.retry)
        }

        beforeActionUpdate.set { error("Invalid retry reached the replace operation") }
        val changed = expectedRetry.copy().put("maxAttempts", 7)
        for (invalid in listOf(changed, "invalid")) {
            val edit = detail.copy().put("name", "Rejected edit").put("retry", invalid)
            val response = request(HttpMethod.PUT, path, edit)
            assertEquals(400, response.statusCode())
            assertEquals("retry", response.bodyAsJsonObject().getString("field"))
        }
        val persisted = requireNotNull(actions.getActionConfig(id))
        assertEquals("Echoed retry", persisted.name)
        assertEquals(retry, persisted.retry)
    }

    @Test
    fun `a concurrent credential rotation defeats a stale masked action update`() = withApi {
        val id = createResource("actions", "config", JsonObject().put("secret", "original-action-secret"))
        val staleEdit = read("actions", id).put("name", "Stale action edit")
        assertEquals("******", staleEdit.getJsonObject("config").getString("secret"))
        val rotation = staleEdit.copy().put("name", "Rotated action")
        rotation.getJsonObject("config").put("secret", "rotated-action-secret")
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val first = AtomicBoolean(true)
        beforeActionUpdate.set {
            if (first.compareAndSet(true, false)) {
                entered.complete(Unit)
                check(release.await(10, TimeUnit.SECONDS))
            }
        }
        coroutineScope {
            val pending = async { request(HttpMethod.PUT, "/api/actions/$id", staleEdit) }
            try {
                withTimeout(5_000) { entered.await() }
                assertEquals(200, withTimeout(5_000) { request(HttpMethod.PUT, "/api/actions/$id", rotation) }.statusCode())
                release.countDown()

                assertEquals(409, withTimeout(5_000) { pending.await() }.statusCode())
                val persisted = requireNotNull(actions.getActionConfig(id))
                assertEquals("rotated-action-secret", persisted.actionParams["secret"])
                assertEquals("Rotated action", persisted.name)
            } finally {
                release.countDown()
                withContext(NonCancellable) { withTimeout(10_000) { pending.await() } }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["connectors", "actions"])
    fun `deletion before conditional replacement returns conflict without resurrecting configuration`(resource: String) = withApi {
        val id = createResource(resource, "config", JsonObject().put("password", "original-secret"))
        val edit = read(resource, id).put("name", "Stale edit")
        updateGate(resource).set {
            assertTrue(if (resource == "connectors") connectors.deleteConnectorConfig(id) else actions.deleteActionConfig(id))
        }

        try {
            val response = request(HttpMethod.PUT, "/api/$resource/$id", edit)

            assertEquals(409, response.statusCode())
            assertEquals(404, request(HttpMethod.GET, "/api/$resource/$id").statusCode())
        } finally {
            updateGate(resource).set(null)
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["connectors", "actions"])
    fun `native replacement failures preserve configuration and a later request recovers`(resource: String) = withApi {
        val id = createResource(resource, "config", JsonObject().put("password", "original-secret"))
        val edit = read(resource, id).put("name", "Recovered configuration")
        edit.getJsonObject("config").put("password", "replacement-secret")
        val unconditionalWritesBefore = unconditionalWrites.getValue(resource).get()
        updateGate(resource).set { throw IgniteException("Native configuration replacement failed") }
        try {
            val response = request(HttpMethod.PUT, "/api/$resource/$id", edit)

            assertEquals(500, response.statusCode())
            assertFalse(response.bodyAsString().contains("original-secret"))
            assertFalse(response.bodyAsString().contains("replacement-secret"))
            assertEquals(mapOf("password" to "original-secret"), persistedConfig(resource, id))
            assertEquals("Original configuration", persistedName(resource, id))
            assertEquals(unconditionalWritesBefore, unconditionalWrites.getValue(resource).get(),
                "A failed native replacement must not fall back to SQL UPDATE or put")
        } finally {
            updateGate(resource).set(null)
        }

        assertEquals(200, request(HttpMethod.PUT, "/api/$resource/$id", edit).statusCode())
        assertEquals(mapOf("password" to "replacement-secret"), persistedConfig(resource, id))
        assertEquals("Recovered configuration", persistedName(resource, id))
    }

    @Test
    fun `connector test endpoint blocks cloud metadata and restricted loopback SSRF targets with 403`() = withApi {
        val imdsResp = request(
            HttpMethod.POST,
            "/api/connectors",
            JsonObject()
                .put("name", "IMDS probe")
                .put("type", "HTTP")
                .put("config", JsonObject().put("url", "http://169.254.169.254/latest/meta-data/"))
        )
        assertEquals(201, imdsResp.statusCode())
        val imdsId = imdsResp.bodyAsJsonObject().getJsonObject("data").getString("id")

        // Cloud metadata is always blocked even without strict private-network restriction
        val blockedImds = request(HttpMethod.POST, "/api/connectors/$imdsId/test")
        assertEquals(403, blockedImds.statusCode(), "IMDS target must be blocked with 403: ${blockedImds.bodyAsString()}")

        // Under explicit strict policy (allowPrivateNetworks=false), loopback targets are also blocked with 403
        Application.config = TaiyiConfig.fromJson(
            JsonObject().put(
                "api",
                JsonObject().put(
                    "connectorTestPolicy",
                    JsonObject().put("allowPrivateNetworks", false)
                )
            )
        )
        val loopbackResp = request(
            HttpMethod.POST,
            "/api/connectors",
            JsonObject()
                .put("name", "Loopback probe")
                .put("type", "HTTP")
                .put("config", JsonObject().put("url", "http://127.0.0.1:8082/ready"))
        )
        assertEquals(201, loopbackResp.statusCode())
        val loopbackId = loopbackResp.bodyAsJsonObject().getJsonObject("data").getString("id")

        val blockedLoopback = request(HttpMethod.POST, "/api/connectors/$loopbackId/test")
        assertEquals(403, blockedLoopback.statusCode(), "Loopback target must be blocked with 403 when allowPrivateNetworks=false: ${blockedLoopback.bodyAsString()}")
    }

    private suspend fun Fixture.assertMissingMaskRejected(resource: String, operation: String, alias: String) {
        val connectorId = if (resource == "actions") {
            val connector = request(HttpMethod.POST, "/api/connectors", JsonObject()
                .put("name", "Action connector").put("type", "HTTP").put("config", JsonObject()))
            assertEquals(201, connector.statusCode())
            connector.bodyAsJsonObject().getJsonObject("data").getString("id")
        } else null
        val secretKey = if (resource == "connectors") "password" else "secret"
        val originalConfig = JsonObject().put("ordinary", "original-value").put(secretKey, "original-secret")
        val body = JsonObject().put("name", "Original configuration")
            .put("type", if (resource == "connectors") "HTTP" else "MESSAGE_FORWARD")
            .put(alias, originalConfig.copy())
        connectorId?.let { body.put("connectorId", it) }
        val id = if (operation == "update") {
            val created = request(HttpMethod.POST, "/api/$resource", body)
            assertEquals(201, created.statusCode())
            created.bodyAsJsonObject().getJsonObject("data").getString("id")
        } else null
        val submitted = body.copy().put("name", "Rejected configuration")
        submitted.getJsonObject(alias).put(if (operation == "create") secretKey else "api_key", "******")

        val rejected = request(if (operation == "create") HttpMethod.POST else HttpMethod.PUT,
            if (id == null) "/api/$resource" else "/api/$resource/$id", submitted)

        assertEquals(400, rejected.statusCode())
        val listing = request(HttpMethod.GET, "/api/$resource")
        assertEquals(200, listing.statusCode())
        assertEquals(if (operation == "create") 0 else 1, listing.bodyAsJsonObject().getJsonArray("data").size())
        if (id != null) {
            val persistedName: String
            val persistedConfig: Map<String, String>
            if (resource == "connectors") {
                val persisted = requireNotNull(connectors.getConnectorConfig(id))
                persistedName = persisted.name
                persistedConfig = persisted.configParams
            } else {
                val persisted = requireNotNull(actions.getActionConfig(id))
                persistedName = persisted.name
                persistedConfig = persisted.actionParams
            }
            assertEquals("Original configuration", persistedName)
            assertEquals(mapOf("ordinary" to "original-value", secretKey to "original-secret"), persistedConfig)
        }
    }

    @Suppress("UNCHECKED_CAST")
    private fun withApi(test: suspend Fixture.() -> Unit) = runBlocking<Unit> {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousCluster = Application.isCluster
        val loginIgnite = mockk<Ignite>()
        val loginCache = mockk<IgniteCache<String, LoginAuthRecord>>()
        every { loginIgnite.getOrCreateCache(any<CacheConfiguration<String, LoginAuthRecord>>()) } answers {
            val configuration = firstArg<CacheConfiguration<String, LoginAuthRecord>>()
            every { loginCache.getConfiguration(any<Class<CacheConfiguration<String, LoginAuthRecord>>>()) } returns configuration
            loginCache
        }
        every { loginIgnite.reentrantLock(any(), any(), any(), any()) } returns mockk<IgniteLock>()
        every { loginCache.get(any()) } answers {
            if (firstArg<String>() == "admin-id")
                LoginAuthRecord("operator", "unused", id = "admin-id", roles = setOf("admin"))
            else null
        }
        val users = IgniteLoginAuthStorage(loginIgnite,
            CacheConfig.fromJson(JsonObject().put("name", CacheName.LOGIN_AUTH)))
        val records = ConcurrentHashMap<String, ConnectorConfig>()
        val unconditionalWrites = mapOf("connectors" to AtomicInteger(), "actions" to AtomicInteger())
        val beforeConnectorUpdate = AtomicReference<(() -> Unit)?>()
        val connectorIgnite = mockk<Ignite>()
        val connectorCache = mockk<IgniteCache<String, ConnectorConfig>>()
        every { connectorIgnite.getOrCreateCache(any<CacheConfiguration<String, ConnectorConfig>>()) } returns connectorCache
        every { connectorCache.get(any()) } answers { records[firstArg<String>()] }
        every { connectorCache.put(any(), any()) } answers {
            unconditionalWrites.getValue("connectors").incrementAndGet()
            records[firstArg<String>()] = secondArg()
        }
        every { connectorCache.remove(any<String>()) } answers { records.remove(firstArg<String>()) != null }
        every { connectorCache.withNoRetries() } returns connectorCache
        every { connectorCache.replace(any<String>(), any<ConnectorConfig>(), any<ConnectorConfig>()) } answers {
            beforeConnectorUpdate.get()?.invoke()
            records.replace(firstArg<String>(), secondArg<ConnectorConfig>(), thirdArg<ConnectorConfig>())
        }
        every { connectorCache.query(any<SqlFieldsQuery>()) } answers {
            val query = firstArg<SqlFieldsQuery>()
            val rows = if (query.sql.startsWith("UPDATE", ignoreCase = true)) {
                unconditionalWrites.getValue("connectors").incrementAndGet()
                beforeConnectorUpdate.get()?.invoke()
                val args = requireNotNull(query.args)
                val id = args[3] as String
                val updated = records.computeIfPresent(id) { _, _ ->
                    ConnectorConfig(id, args[0] as String, args[1] as ConnectorType,
                        (args[2] as Map<String, String>).toMap())
                }
                listOf(listOf(if (updated == null) 0L else 1L))
            } else records.values.map { listOf(it.id, it.name, it.type, it.configParams) }
            mockk<FieldsQueryCursor<List<*>>>().also { cursor ->
                every { cursor.all } returns rows
                every { cursor.close() } returns Unit
            }
        }
        val connectors = IgniteConnectorConfigStorage(connectorIgnite,
            CacheConfig.fromJson(JsonObject().put("name", CacheName.CONNECTOR_CONFIGS)))
        val actionRecords = ConcurrentHashMap<String, ActionConfig>()
        val beforeActionUpdate = AtomicReference<(() -> Unit)?>()
        val actionIgnite = mockk<Ignite>()
        val actionCache = mockk<IgniteCache<String, ActionConfig>>()
        every { actionIgnite.getOrCreateCache(any<CacheConfiguration<String, ActionConfig>>()) } returns actionCache
        every { actionCache.get(any()) } answers { actionRecords[firstArg<String>()] }
        every { actionCache.put(any(), any()) } answers {
            unconditionalWrites.getValue("actions").incrementAndGet()
            actionRecords[firstArg<String>()] = secondArg()
        }
        every { actionCache.remove(any<String>()) } answers { actionRecords.remove(firstArg<String>()) != null }
        every { actionCache.withNoRetries() } returns actionCache
        every { actionCache.replace(any<String>(), any<ActionConfig>(), any<ActionConfig>()) } answers {
            beforeActionUpdate.get()?.invoke()
            actionRecords.replace(firstArg<String>(), secondArg<ActionConfig>(), thirdArg<ActionConfig>())
        }
        every { actionCache.query(any<SqlFieldsQuery>()) } answers {
            val query = firstArg<SqlFieldsQuery>()
            val rows = if (query.sql.startsWith("UPDATE", ignoreCase = true)) {
                unconditionalWrites.getValue("actions").incrementAndGet()
                beforeActionUpdate.get()?.invoke()
                val args = requireNotNull(query.args)
                val id = args[9] as String
                val updated = actionRecords.computeIfPresent(id) { _, _ ->
                    ActionConfig(id, args[0] as String, args[1] as ActionType, args[2] as String,
                        (args[3] as Map<String, String>).toMap(),
                        RetryConfig(args[4] as Int, args[5] as Long, args[6] as Double),
                        args[7] as ExecutionMode, args[8] as Boolean)
                }
                listOf(listOf(if (updated == null) 0L else 1L))
            } else actionRecords.values.map { listOf(it) }
            mockk<FieldsQueryCursor<List<*>>>().also { cursor ->
                every { cursor.all } returns rows
                every { cursor.close() } returns Unit
            }
        }
        val actions = IgniteActionConfigStorage(actionIgnite,
            CacheConfig.fromJson(JsonObject().put("name", CacheName.ACTION_CONFIGS)))
        val storageManager = mockk<StorageManager>()
        every { storageManager.loginAuthStorage } returns users
        every { storageManager.connectorConfigStorage } returns connectors
        every { storageManager.actionConfigStorage } returns actions
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(2))
        vertx.configureBlockingTasks(maxConcurrent = 2, maxQueued = 0)
        val client = WebClient.create(vertx)
        Application.storageManager = storageManager
        Application.config = TaiyiConfig.fromJson(JsonObject())
        Application.nodeId = "api-sensitive-config-test"
        Application.isCluster = false
        try {
            val port = ServerSocket(0).use { it.localPort }
            val config = JsonObject().put("port", port).put("jwt", JsonObject().put("secret", SECRET))
            withTimeout(10_000) {
                vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(config)).coAwait()
            }
            Fixture(client, port, connectors, actions, beforeConnectorUpdate, beforeActionUpdate, unconditionalWrites).test()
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
        val connectors: IgniteConnectorConfigStorage,
        val actions: IgniteActionConfigStorage,
        val beforeConnectorUpdate: AtomicReference<(() -> Unit)?>,
        val beforeActionUpdate: AtomicReference<(() -> Unit)?>,
        val unconditionalWrites: Map<String, AtomicInteger>
    ) {
        private val token = administratorToken()

        suspend fun request(method: HttpMethod, path: String, body: JsonObject? = null): HttpResponse<Buffer> = withTimeout(10_000) {
            val request = client.request(method, port, "127.0.0.1", path).putHeader("Authorization", "Bearer $token")
            if (body == null) request.send().coAwait() else request.sendJsonObject(body).coAwait()
        }

        suspend fun createConnector(name: String = "Action connector"): String {
            val response = request(HttpMethod.POST, "/api/connectors", JsonObject()
                .put("name", name).put("type", "HTTP")
                .put("config", JsonObject().put("url", "http://example.invalid/connector")))
            assertEquals(201, response.statusCode())
            return response.bodyAsJsonObject().getJsonObject("data").getString("id")
        }

        suspend fun createResource(
            resource: String,
            alias: String,
            params: JsonObject,
            legacyRetry: RetryConfig? = null
        ): String {
            if (legacyRetry != null) {
                require(resource == "actions")
                val id = "legacy-action"
                val config = ActionConfig(id, "Original configuration", ActionType.MESSAGE_FORWARD, createConnector(),
                    params.fieldNames().associateWith { params.getString(it) }, legacyRetry, ExecutionMode.PARALLEL)
                assertTrue(actions.saveActionConfig(config))
                return id
            }

            val body = JsonObject().put("name", "Original configuration")
                .put("type", if (resource == "connectors") "HTTP" else "MESSAGE_FORWARD").put(alias, params)
            if (resource == "actions") {
                body.put("connectorId", createConnector()).put("executionMode", "PARALLEL")
            }
            val response = request(HttpMethod.POST, "/api/$resource", body)
            assertEquals(201, response.statusCode())
            return response.bodyAsJsonObject().getJsonObject("data").getString("id")
        }

        suspend fun read(resource: String, id: String): JsonObject {
            val response = request(HttpMethod.GET, "/api/$resource/$id")
            assertEquals(200, response.statusCode())
            return response.bodyAsJsonObject().getJsonObject("data")
        }

        fun persistedConfig(resource: String, id: String): Map<String, String> = if (resource == "connectors") {
            requireNotNull(connectors.getConnectorConfig(id)).configParams
        } else {
            requireNotNull(actions.getActionConfig(id)).actionParams
        }

        fun persistedName(resource: String, id: String): String = if (resource == "connectors") {
            requireNotNull(connectors.getConnectorConfig(id)).name
        } else {
            requireNotNull(actions.getActionConfig(id)).name
        }

        fun updateGate(resource: String): AtomicReference<(() -> Unit)?> = if (resource == "connectors") {
            beforeConnectorUpdate
        } else {
            beforeActionUpdate
        }
    }

    private companion object {
        const val SECRET = "api-sensitive-config-test-secret"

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
