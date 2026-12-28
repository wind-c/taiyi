package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.e2e.E2eTestConfig
import com.wind.taiyi.e2e.MqttPublishHelper
import com.wind.taiyi.e2e.RuleEngineE2eTestBase
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import java.net.HttpURLConnection
import java.net.URI
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class RuleDashboardApiSyncIntegrationTest {

    private val createdRules = mutableListOf<Pair<String, String>>()

    @AfterEach
    fun deleteRules() = runBlocking {
        for ((token, ruleId) in createdRules) {
            val (status, body) = httpRequest("/api/rules/$ruleId", token = token, method = "DELETE")
            assertEquals(200, status, body)
            waitUntil { RuleFactory.get(ruleId) == null }
        }
    }

    companion object {
        @BeforeAll
        @JvmStatic
        fun setupEnvironment() {
            RuleEngineE2eTestBase.setupEnvironment()
        }

        @AfterAll
        @JvmStatic
        fun tearDownEnvironment() {
            RuleEngineE2eTestBase.teardownEnvironment()
        }
    }

    @Test
    fun `rest api create flow should sync connector action and rule into runtime caches`() = runBlocking {
        val token = ensureAdminAndGetToken()

        val connectorId = createConnector(token)
        waitUntil { ConnectorFactory.get(connectorId) != null }

        val actionId = createAction(token, connectorId)
        waitUntil { ActionFactory.get(actionId) != null }

        val ruleId = createRule(token, actionId)
        // 各缓存的CQ回调独立执行；依赖Action可能在首次出现后仍被Connector回调重建。
        waitUntil {
            ConnectorFactory.get(connectorId) != null &&
                ActionFactory.get(actionId) != null &&
                RuleFactory.get(ruleId) != null
        }
        Unit
    }

    @Test
    fun `rest api created http forward pipeline should execute real action on mqtt publish`() = runBlocking {
        val token = ensureAdminAndGetToken()
        val vertx = RuleEngineE2eTestBase.getVertx()
        val payloadReceived = CompletableDeferred<String>()
        val httpServer = vertx.createHttpServer()
            .requestHandler { request ->
                request.bodyHandler { body ->
                    payloadReceived.complete(body.toString())
                    request.response().setStatusCode(200).end("ok")
                }
            }
            .listen(19091)
            .coAwait()

        try {
            val connectorId = createConnector(token, "http://127.0.0.1:19091/ingest")
            waitUntil { ConnectorFactory.get(connectorId) != null }

            val actionId = createAction(token, connectorId)
            waitUntil { ActionFactory.get(actionId) != null }

            val ruleId = createRule(token, actionId, topicFilter = "rest/action/http")
            waitUntil { RuleFactory.get(ruleId) != null }

            val mqttClient = MqttPublishHelper.connect(vertx, "rest-action-http-client")
            val body = try {
                MqttPublishHelper.publish(
                    mqttClient,
                    "rest/action/http",
                    """{"value":42,"message":"hello-http"}"""
                )
                withTimeout(10_000L) { payloadReceived.await() }
            } finally {
                MqttPublishHelper.disconnect(mqttClient)
            }
            assertTrue(body.contains("rest/action/http"), "Expected forwarded payload to include topic, got: $body")
            assertTrue(body.contains("hello-http"), "Expected forwarded payload to include original payload content, got: $body")
        } finally {
            httpServer.close().coAwait()
        }
    }

    @Test
    fun `rest configured batch sends a single mqtt message on timeout`() = runBlocking {
        val token = ensureAdminAndGetToken()
        val vertx = RuleEngineE2eTestBase.getVertx()
        val received = CompletableDeferred<String>()
        val sink = vertx.createHttpServer().requestHandler { request ->
            request.bodyHandler { body ->
                received.complete(body.toString())
                request.response().end("ok")
            }
        }.listen(0, "127.0.0.1").coAwait()

        try {
            val connectorId = createConnector(token, "http://127.0.0.1:${sink.actualPort()}/batch")
            waitUntil { ConnectorFactory.get(connectorId) != null }
            val actionId = createAction(token, connectorId, "BATCH_SEND",
                JsonObject().put("batchSize", 3).put("intervalMs", 150))
            waitUntil { ActionFactory.get(actionId) != null }

            val topic = "rest/action/partial-batch"
            val ruleId = createRule(token, actionId, topicFilter = topic)
            waitUntil { RuleFactory.get(ruleId) != null }

            val client = MqttPublishHelper.connect(vertx, "dashboard-partial-batch")
            val encodedBatch = try {
                MqttPublishHelper.publish(client, topic, "single-batch-marker")
                withTimeout(3_500L) { received.await() }
            } finally {
                MqttPublishHelper.disconnect(client)
            }
            val batch = JsonArray(encodedBatch)
            assertEquals(1, batch.size())
            assertEquals(topic, batch.getJsonObject(0).getString("topic"))
            assertEquals("single-batch-marker", batch.getJsonObject(0).getString("payload"))
        } finally {
            sink.close().coAwait()
        }
    }

    @Test
    fun `rule with the default filter forwards a real mqtt publication`() = runBlocking {
        val token = ensureAdminAndGetToken()
        captureActions(token, listOf("publish")) { actions, received ->
            val topic = "rest/triggers/default"
            addTriggerRule(token, actions.getValue("publish"), "MESSAGE_PUBLISH", topic, filter = null)

            val mqttClient = MqttPublishHelper.connect(RuleEngineE2eTestBase.getVertx(), "default-filter-trigger")
            val action = try {
                MqttPublishHelper.publish(mqttClient, topic, "default-filter-marker")
                withTimeout(5_000L) { received.receive() }
            } finally {
                MqttPublishHelper.disconnect(mqttClient)
            }
            assertEquals("/publish", action.first)
            assertEquals(topic, action.second.getString("topic"))
            assertEquals("default-filter-marker", action.second.getString("payload"))
        }
    }

    @Test
    fun `publish and subscribe rules with the same topic trigger only on their configured event`() = runBlocking {
        val token = ensureAdminAndGetToken()
        captureActions(token, listOf("publish", "subscribe")) { actions, received ->
            val topic = "rest/triggers/same-topic"
            addTriggerRule(token, actions.getValue("publish"), "MESSAGE_PUBLISH", topic)
            addTriggerRule(token, actions.getValue("subscribe"), "CLIENT_SUBSCRIBE", topic)

            val mqttClient = MqttPublishHelper.connect(RuleEngineE2eTestBase.getVertx(), "typed-rule-trigger")
            try {
                val subscribed = CompletableDeferred<Unit>()
                mqttClient.subscribeCompletionHandler { subscribed.complete(Unit) }
                mqttClient.subscribe(topic, 1).coAwait()
                withTimeout(5_000L) { subscribed.await() }
                val subscription = withTimeout(5_000L) { received.receive() }
                assertEquals("/subscribe", subscription.first)
                assertEquals(topic, subscription.second.getString("topic_filter"))

                MqttPublishHelper.publish(mqttClient, topic, "publish-marker")
                val publication = withTimeout(5_000L) { received.receive() }
                assertEquals("/publish", publication.first)
                assertEquals("publish-marker", publication.second.getString("payload"))
                assertNull(withTimeoutOrNull(500L) { received.receive() })
            } finally {
                MqttPublishHelper.disconnect(mqttClient)
            }
        }
    }

    @Test
    fun `accepted mqtt connection triggers its rule`() = runBlocking {
        val token = ensureAdminAndGetToken()
        captureActions(token, listOf("connect")) { actions, received ->
            addTriggerRule(token, actions.getValue("connect"), "CLIENT_CONNECT", "events")
            val clientId = "connect-rule-trigger"
            val mqttClient = MqttPublishHelper.connect(RuleEngineE2eTestBase.getVertx(), clientId)
            try {
                val action = withTimeout(5_000L) { received.receive() }
                assertEquals("/connect", action.first)
                assertEquals(clientId, action.second.getString("clientid"))
            } finally {
                MqttPublishHelper.disconnect(mqttClient)
            }
        }
    }

    @Test
    fun `successful mqtt unsubscribe triggers only the matching unsubscribe rule`() = runBlocking {
        val token = ensureAdminAndGetToken()
        captureActions(token, listOf("unsubscribe", "unrelated")) { actions, received ->
            val topic = "rest/triggers/remove"
            addTriggerRule(token, actions.getValue("unsubscribe"), "CLIENT_UNSUBSCRIBE", topic)
            addTriggerRule(token, actions.getValue("unrelated"), "CLIENT_UNSUBSCRIBE", "rest/triggers/other")

            val clientId = "unsubscribe-rule-trigger"
            val mqttClient = MqttPublishHelper.connect(RuleEngineE2eTestBase.getVertx(), clientId)
            try {
                val subscribed = CompletableDeferred<Unit>()
                mqttClient.subscribeCompletionHandler { subscribed.complete(Unit) }
                mqttClient.subscribe(topic, 1).coAwait()
                withTimeout(5_000L) { subscribed.await() }
                assertNull(withTimeoutOrNull(500L) { received.receive() })

                val unsubscribed = CompletableDeferred<Unit>()
                mqttClient.unsubscribeCompletionHandler { unsubscribed.complete(Unit) }
                mqttClient.unsubscribe(topic).coAwait()
                withTimeout(5_000L) { unsubscribed.await() }
                val action = withTimeout(5_000L) { received.receive() }
                assertEquals("/unsubscribe", action.first)
                assertEquals(clientId, action.second.getString("clientid"))
                assertEquals(topic, action.second.getString("topic_filter"))
                assertNull(withTimeoutOrNull(500L) { received.receive() })
            } finally {
                MqttPublishHelper.disconnect(mqttClient)
            }
        }
    }

    private suspend fun captureActions(
        token: String,
        paths: List<String>,
        scenario: suspend (Map<String, String>, Channel<Pair<String, JsonObject>>) -> Unit
    ) {
        val received = Channel<Pair<String, JsonObject>>(Channel.UNLIMITED)
        val server = RuleEngineE2eTestBase.getVertx().createHttpServer()
            .requestHandler { request ->
                request.bodyHandler { body ->
                    received.trySend(request.path() to body.toJsonObject())
                    request.response().end("ok")
                }
            }
            .listen(0, "127.0.0.1").coAwait()
        try {
            val actions = paths.associateWith { path ->
                val connector = createConnector(token, "http://127.0.0.1:${server.actualPort()}/$path")
                waitUntil { ConnectorFactory.get(connector) != null }
                createAction(token, connector).also { action -> waitUntil { ActionFactory.get(action) != null } }
            }
            scenario(actions, received)
        } finally {
            server.close().coAwait()
            received.close()
        }
    }

    private suspend fun addTriggerRule(
        token: String,
        action: String,
        event: String,
        source: String,
        filter: String? = source
    ) {
        val ruleId = createRule(token, action, filter, event, source)
        waitUntil { RuleFactory.get(ruleId) != null }
    }


    private suspend fun waitUntil(predicate: () -> Boolean) {
        withTimeout(10_000L) {
            while (!predicate()) {
                delay(100)
            }
        }
    }

    private fun ensureAdminAndGetToken(): String {
        val bootstrapBody = JsonObject()
            .put("username", "admin")
            .put("password", "admin123")
            .encode()
        val bootstrap = httpRequest("/api/bootstrap/admin", bootstrapBody)
        assertTrue(bootstrap.first in listOf(200, 201, 409))

        val authBody = JsonObject()
            .put("username", "admin")
            .put("password", "admin123")
            .encode()
        val auth = httpRequest("/api/auth", authBody)
        assertTrue(auth.first == 200, "Auth should succeed, got ${auth.first}; bootstrap=${bootstrap.first}; body=${auth.second}")

        val token = JsonObject(auth.second ?: "{}").getString("token")
        assertNotNull(token)
        return token
    }

    private fun createConnector(token: String, url: String = "http://127.0.0.1:65535/test"): String {
        val body = JsonObject()
            .put("name", "REST Sync HTTP Connector")
            .put("type", "HTTP")
            .put("config", JsonObject()
                .put("url", url)
                .put("method", "POST"))
            .encode()

        val response = httpRequest("/api/connectors", body, token)
        assertTrue(response.first in 200..299, "Connector create should succeed, got ${response.first}")
        return JsonObject(response.second ?: "{}").getJsonObject("data")?.getString("id")
            ?: error("Connector id missing in response: ${response.second}")
    }

    private fun createAction(
        token: String,
        connectorId: String,
        type: String = "MESSAGE_FORWARD",
        config: JsonObject = JsonObject()
    ): String {
        val body = JsonObject()
            .put("name", "REST Sync Action")
            .put("type", type)
            .put("connectorId", connectorId)
            .put("config", config)
            .put("executionMode", "SEQUENTIAL")
            .encode()

        val response = httpRequest("/api/actions", body, token)
        assertTrue(response.first in 200..299, "Action create should succeed, got ${response.first}")
        return JsonObject(response.second ?: "{}").getJsonObject("data")?.getString("id")
            ?: error("Action id missing in response: ${response.second}")
    }

    private fun createRule(
        token: String,
        actionId: String,
        topicFilter: String? = "rest/sync",
        eventType: String = "MESSAGE_PUBLISH",
        sqlSource: String = requireNotNull(topicFilter)
    ): String {
        val body = JsonObject()
            .put("name", "REST Sync Rule")
            .put("script", "SELECT * FROM \"$sqlSource\"")
            .put("actionIds", JsonArray().add(actionId))
            .apply { topicFilter?.let { put("topicFilter", it) } }
            .put("eventType", eventType)
            .put("conditionType", "SQL")
            .encode()

        val response = httpRequest("/api/rules", body, token)
        assertTrue(response.first in 200..299, "Rule create should succeed, got ${response.first}")
        return JsonObject(response.second ?: "{}").getJsonObject("data")?.getString("ruleId")
            ?.also { createdRules.add(token to it) }
            ?: error("Rule id missing in response: ${response.second}")
    }

    private fun httpRequest(path: String, body: String? = null, token: String? = null, method: String = "POST"): Pair<Int, String?> {
        val url = URI.create("http://localhost:${E2eTestConfig.API_PORT}$path").toURL()
        val conn = url.openConnection() as HttpURLConnection
        conn.requestMethod = method
        conn.connectTimeout = 5000
        conn.readTimeout = 10000
        conn.doOutput = body != null
        conn.setRequestProperty("Content-Type", "application/json")
        if (token != null) conn.setRequestProperty("Authorization", "Bearer $token")
        if (body != null) {
            conn.outputStream.use { os -> os.write(body.toByteArray(Charsets.UTF_8)) }
        }
        val statusCode = conn.responseCode
        val respBody = try {
            conn.inputStream.use { it.readBytes().toString(Charsets.UTF_8) }
        } catch (_: Exception) {
            try {
                conn.errorStream.use { it.readBytes().toString(Charsets.UTF_8) }
            } catch (_: Exception) {
                null
            }
        }
        conn.disconnect()
        return statusCode to respBody
    }
}
