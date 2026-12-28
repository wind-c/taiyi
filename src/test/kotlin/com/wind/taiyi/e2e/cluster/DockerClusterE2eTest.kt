package com.wind.taiyi.e2e.cluster

import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttClient
import io.vertx.mqtt.MqttClientOptions
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.*
import org.slf4j.LoggerFactory
import java.net.HttpURLConnection
import java.net.URI
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * Docker 3-node cluster E2E test
 *
 * Tests full cluster functionality including cross-node message distribution,
 * rule engine CRUD, hot-update, message transform, and client disconnect cleanup.
 *
 * Prerequisites: Docker cluster must be running via: docker compose -f docker/docker-compose.yml up -d
 */
@Tag("cluster-e2e")
@TestMethodOrder(MethodOrderer.OrderAnnotation::class)
class DockerClusterE2eTest {

    companion object {
        private val logger = LoggerFactory.getLogger(DockerClusterE2eTest::class.java)

        private const val NODE1_MQTT_PORT = 18831
        private const val NODE2_MQTT_PORT = 18832
        private const val NODE3_MQTT_PORT = 18833
        private const val NODE1_API_PORT = 18081
        private const val NODE2_API_PORT = 18082
        private const val NODE3_API_PORT = 18083
        private const val HOST = "localhost"

        private lateinit var vertx: Vertx
        private var jwtToken: String? = null

        @BeforeAll
        @JvmStatic
        fun setupVertx() {
            vertx = Vertx.vertx()
        }

        @AfterAll
        @JvmStatic
        fun teardownVertx() {
            runCatching { vertx.close() }
        }

        fun createMqttClient(clientId: String): MqttClient {
            return MqttClient.create(vertx, MqttClientOptions().apply {
                setClientId(clientId)
                setAutoKeepAlive(true)
            })
        }

        suspend fun connectAndWait(client: MqttClient, port: Int, host: String = HOST) {
            withTimeout(10000L) { client.connect(port, host).coAwait() }
            delay(500)
        }

        // ==================== HTTP helpers using java.net (sync, reliable) ====================

        private fun httpPost(apiPort: Int, path: String, body: String? = null, token: String? = null): Pair<Int, String?> {
            val url = URI.create("http://$HOST:$apiPort$path").toURL()
            val conn = url.openConnection() as HttpURLConnection
            conn.requestMethod = "POST"
            conn.connectTimeout = 5000
            conn.readTimeout = 10000
            conn.doOutput = body != null
            conn.setRequestProperty("Content-Type", "application/json")
            if (token != null) conn.setRequestProperty("Authorization", "Bearer $token")
            if (body != null) {
                conn.outputStream.use { os ->
                    os.write(body.toByteArray(Charsets.UTF_8))
                }
            }
            val statusCode = conn.responseCode
            val respBody = try {
                conn.inputStream.use { it.readBytes().toString(Charsets.UTF_8) }
            } catch (_: Exception) {
                try { conn.errorStream.use { it.readBytes().toString(Charsets.UTF_8) } } catch (_: Exception) { null }
            }
            conn.disconnect()
            return Pair(statusCode, respBody)
        }

        private fun httpGet(apiPort: Int, path: String, token: String? = null): Pair<Int, String?> {
            val url = URI.create("http://$HOST:$apiPort$path").toURL()
            val conn = url.openConnection() as HttpURLConnection
            conn.requestMethod = "GET"
            conn.connectTimeout = 5000
            conn.readTimeout = 10000
            conn.setRequestProperty("Content-Type", "application/json")
            if (token != null) conn.setRequestProperty("Authorization", "Bearer $token")
            val statusCode = conn.responseCode
            val respBody = try {
                conn.inputStream.use { it.readBytes().toString(Charsets.UTF_8) }
            } catch (_: Exception) {
                try { conn.errorStream.use { it.readBytes().toString(Charsets.UTF_8) } } catch (_: Exception) { null }
            }
            conn.disconnect()
            return Pair(statusCode, respBody)
        }

        private fun httpDelete(apiPort: Int, path: String, token: String? = null): Pair<Int, String?> {
            val url = URI.create("http://$HOST:$apiPort$path").toURL()
            val conn = url.openConnection() as HttpURLConnection
            conn.requestMethod = "DELETE"
            conn.connectTimeout = 5000
            conn.readTimeout = 10000
            if (token != null) conn.setRequestProperty("Authorization", "Bearer $token")
            val statusCode = conn.responseCode
            val respBody = try {
                conn.inputStream.use { it.readBytes().toString(Charsets.UTF_8) }
            } catch (_: Exception) {
                try { conn.errorStream.use { it.readBytes().toString(Charsets.UTF_8) } } catch (_: Exception) { null }
            }
            conn.disconnect()
            return Pair(statusCode, respBody)
        }

        fun bootstrapAdmin(apiPort: Int): String? {
            val body = JsonObject().put("username", "admin").put("password", "admin123").encode()
            val (status, _) = httpPost(apiPort, "/api/bootstrap/admin", body)
            if (status == 200) logger.info("Bootstrap admin created successfully")
            else logger.info("Bootstrap admin already exists (status=$status)")
            return authenticate(apiPort)
        }

        fun authenticate(apiPort: Int): String? {
            val body = JsonObject().put("username", "admin").put("password", "admin123").encode()
            val (status, respBody) = httpPost(apiPort, "/api/auth", body)
            return if (status == 200 && respBody != null) {
                JsonObject(respBody).getString("token")
            } else {
                logger.warn("Auth failed with status $status")
                null
            }
        }

        fun createRuleViaApi(apiPort: Int, token: String, ruleJson: JsonObject): String? {
            val (status, respBody) = httpPost(apiPort, "/api/rules", ruleJson.encode(), token)
            logger.info("Create rule via API (port $apiPort): status=$status")
            if (status !in 200..299 || respBody == null) return null
            return JsonObject(respBody).getJsonObject("data")?.getString("ruleId")
        }

        fun deleteRuleViaApi(apiPort: Int, token: String, ruleId: String): Boolean {
            val (status, _) = httpDelete(apiPort, "/api/rules/$ruleId", token)
            logger.info("Delete rule via API: status=$status")
            return status in 200..299
        }

        fun createActionViaApi(apiPort: Int, token: String, actionJson: JsonObject): String? {
            val (status, respBody) = httpPost(apiPort, "/api/actions", actionJson.encode(), token)
            logger.info("Create action via API: status=$status")
            if (status !in 200..299 || respBody == null) return null
            return JsonObject(respBody).getJsonObject("data")?.getString("id")
        }

        fun deleteActionViaApi(apiPort: Int, token: String, actionId: String): Boolean {
            val (status, _) = httpDelete(apiPort, "/api/actions/$actionId", token)
            return status in 200..299
        }

        fun createConnectorViaApi(apiPort: Int, token: String, connectorJson: JsonObject): String? {
            val (status, respBody) = httpPost(apiPort, "/api/connectors", connectorJson.encode(), token)
            logger.info("Create connector via API: status=$status")
            if (status !in 200..299 || respBody == null) return null
            return JsonObject(respBody).getJsonObject("data")?.getString("id")
        }

        fun deleteConnectorViaApi(apiPort: Int, token: String, connectorId: String): Boolean {
            val (status, _) = httpDelete(apiPort, "/api/connectors/$connectorId", token)
            return status in 200..299
        }

        fun getRuleViaApi(apiPort: Int, token: String, ruleId: String): JsonObject? {
            val (status, respBody) = httpGet(apiPort, "/api/rules/$ruleId", token)
            return if (status == 200 && respBody != null) JsonObject(respBody).getJsonObject("data") else null
        }

        fun disableRuleViaApi(apiPort: Int, token: String, ruleId: String): Boolean {
            val (status, _) = httpPost(apiPort, "/api/rules/$ruleId/disable", token = token)
            logger.info("Disable rule via API: status=$status")
            return status in 200..299
        }

        fun enableRuleViaApi(apiPort: Int, token: String, ruleId: String): Boolean {
            val (status, _) = httpPost(apiPort, "/api/rules/$ruleId/enable", token = token)
            logger.info("Enable rule via API: status=$status")
            return status in 200..299
        }
    }

    @Test
    @Order(1)
    fun `all three cluster nodes are running`() = runBlocking {
        val node1Up = checkMqttConnectivity(NODE1_MQTT_PORT)
        val node2Up = checkMqttConnectivity(NODE2_MQTT_PORT)
        val node3Up = checkMqttConnectivity(NODE3_MQTT_PORT)

        assertTrue(node1Up, "Node 1 should be reachable on MQTT port $NODE1_MQTT_PORT")
        assertTrue(node2Up, "Node 2 should be reachable on MQTT port $NODE2_MQTT_PORT")
        assertTrue(node3Up, "Node 3 should be reachable on MQTT port $NODE3_MQTT_PORT")
        logger.info("All 3 cluster nodes are running and accepting MQTT connections")
    }

    @Test
    @Order(2)
    fun `cross-node message distribution - subscriber on node2 and node3 receive message from node1`() = runBlocking {
        val testTopic = "cluster/test/cross-node"
        val testPayload = """{"temp": 23.5}"""

        val subscriber2 = createMqttClient("cluster-sub-node2")
        connectAndWait(subscriber2, NODE2_MQTT_PORT)
        val received2 = AtomicReference<String>(null)
        val latch2 = CountDownLatch(1)
        subscriber2.publishHandler { message ->
            received2.set(message.payload().toString(Charsets.UTF_8))
            latch2.countDown()
        }
        subscriber2.subscribe(testTopic, 1)
        logger.info("Subscriber on Node 2 subscribed to: $testTopic")

        val subscriber3 = createMqttClient("cluster-sub-node3")
        connectAndWait(subscriber3, NODE3_MQTT_PORT)
        val received3 = AtomicReference<String>(null)
        val latch3 = CountDownLatch(1)
        subscriber3.publishHandler { message ->
            received3.set(message.payload().toString(Charsets.UTF_8))
            latch3.countDown()
        }
        subscriber3.subscribe(testTopic, 1)
        logger.info("Subscriber on Node 3 subscribed to: $testTopic")

        delay(3000)

        val publisher = createMqttClient("cluster-pub-node1")
        connectAndWait(publisher, NODE1_MQTT_PORT)
        publisher.publish(testTopic, Buffer.buffer(testPayload), MqttQoS.AT_LEAST_ONCE, false, false)
        logger.info("Publisher on Node 1 published to: $testTopic")

        val got2 = latch2.await(15, TimeUnit.SECONDS)
        val got3 = latch3.await(15, TimeUnit.SECONDS)

        runCatching { publisher.disconnect().coAwait() }
        runCatching { subscriber2.disconnect().coAwait() }
        runCatching { subscriber3.disconnect().coAwait() }

        assertTrue(got2, "Subscriber on Node 2 should receive message from Node 1")
        assertTrue(got3, "Subscriber on Node 3 should receive message from Node 1")
        assertTrue(received2.get()?.contains("23.5") == true, "Node 2 payload should contain published data")
        assertTrue(received3.get()?.contains("23.5") == true, "Node 3 payload should contain published data")
    }

    @Test
    @Order(3)
    fun `wildcard subscription cross-node distribution`() = runBlocking {
        val subscribeFilter = "sensor/#"
        val publishTopic = "sensor/temperature/room1"
        val testPayload = """{"value": 25.0}"""

        val subscriber = createMqttClient("cluster-wildcard-sub")
        connectAndWait(subscriber, NODE3_MQTT_PORT)

        val receivedPayload = AtomicReference<String>(null)
        val messageLatch = CountDownLatch(1)
        subscriber.publishHandler { message ->
            receivedPayload.set(message.payload().toString(Charsets.UTF_8))
            messageLatch.countDown()
        }
        subscriber.subscribe(subscribeFilter, 1)
        delay(3000)

        val publisher = createMqttClient("cluster-wildcard-pub")
        connectAndWait(publisher, NODE1_MQTT_PORT)
        publisher.publish(publishTopic, Buffer.buffer(testPayload), MqttQoS.AT_LEAST_ONCE, false, false)

        val received = messageLatch.await(15, TimeUnit.SECONDS)

        runCatching { publisher.disconnect().coAwait() }
        runCatching { subscriber.disconnect().coAwait() }

        assertTrue(received, "Wildcard subscription on Node 3 should receive matching message from Node 1")
        assertTrue(receivedPayload.get()?.contains("25.0") == true,
            "Received payload should match. Got: ${receivedPayload.get()}")
    }

    @Test
    @Order(4)
    fun `bootstrap admin and JWT authentication`() {
        // Step 1: Bootstrap admin user
        jwtToken = bootstrapAdmin(NODE1_API_PORT)
        assertNotNull(jwtToken, "Should get JWT token after bootstrap/admin auth")

        // Step 2: Verify JWT works on protected endpoint
        val (status, _) = httpGet(NODE1_API_PORT, "/api/cluster/nodes", jwtToken)
        assertTrue(status == 200,
            "Protected endpoint should return 200 with valid JWT. Got: $status")

        // Step 3: Second bootstrap should be rejected (user already exists)
        val body = JsonObject().put("username", "admin").put("password", "another-password").encode()
        val (status2, _) = httpPost(NODE1_API_PORT, "/api/bootstrap/admin", body)
        assertTrue(status2 == 409,
            "Second bootstrap should be rejected with 409. Got: $status2")

        logger.info("Bootstrap admin + JWT authentication verified")
    }

    @Test
    @Order(5)
    fun `rule creation via API and hot-update across nodes`() {
        val token = jwtToken ?: run {
            logger.warn("No JWT token available, skipping rule test")
            return
        }

        val requestedRuleId = "cluster-test-rule"
        val topicFilter = "test/rule/#"

        // Step 1: Create rule via Node 1 API
        val ruleJson = JsonObject()
            .put("ruleId", requestedRuleId)
            .put("name", "Cluster Test Rule")
            .put("script", "SELECT * FROM \"test/rule/data\"")
            .put("actionIds", io.vertx.core.json.JsonArray())
            .put("topicFilter", topicFilter)
            .put("eventType", "MESSAGE_PUBLISH")
            .put("conditionType", "SQL")
            .put("enabled", true)

        val ruleId = createRuleViaApi(NODE1_API_PORT, token, ruleJson)
        assertNotNull(ruleId, "Rule should be created successfully via API")

        // Step 2: Wait for cache replication
        Thread.sleep(2000)

        // Step 3: Verify rule exists on Node 2 (REPLICATED cache)
        val ruleOnNode2 = getRuleViaApi(NODE2_API_PORT, token, ruleId)
        assertNotNull(ruleOnNode2, "Rule should be readable from Node 2 (REPLICATED cache)")
        assertTrue(ruleOnNode2.getString("ruleId") == ruleId,
            "Rule on Node 2 should have matching ruleId")

        logger.info("Rule verified on Node 2: ${ruleOnNode2.encode().take(200)}")

        // Step 4: Disable rule via Node 1 API
        val disabled = disableRuleViaApi(NODE1_API_PORT, token, ruleId)
        assertTrue(disabled, "Rule should be disabled successfully")
        Thread.sleep(1000)

        // Step 5: Re-enable rule
        val enabled = enableRuleViaApi(NODE1_API_PORT, token, ruleId)
        assertTrue(enabled, "Rule should be re-enabled successfully")

        // Step 6: Cleanup - delete rule
        Thread.sleep(1000)
        val deleted = deleteRuleViaApi(NODE1_API_PORT, token, ruleId)
        assertTrue(deleted, "Rule should be deleted successfully")

        logger.info("Rule CRUD + hot-update verified across cluster")
    }

    @Test
    @Order(6)
    fun `action and connector CRUD across cluster nodes`() {
        val token = jwtToken ?: run {
            logger.warn("No JWT token available, skipping action/connector test")
            return
        }

        var connectorId: String? = null
        var actionId: String? = null

        try {
            // Step 1: Create connector on Node 1
            val connectorJson = JsonObject()
                .put("id", "cluster-test-connector")
                .put("name", "Test HTTP Connector")
                .put("type", "HTTP")
                .put("configParams", JsonObject()
                    .put("url", "//localhost:9999/dummy")
                    .put("method", "POST"))

            connectorId = createConnectorViaApi(NODE1_API_PORT, token, connectorJson)
            assertNotNull(connectorId, "Connector should be created successfully via API")

            // Step 2: Verify connector exists on Node 2 (REPLICATED cache)
            Thread.sleep(2000)
            val (listStatus, listBody) = httpGet(NODE2_API_PORT, "/api/connectors", token)
            assertTrue(listStatus == 200, "GET /api/connectors should return 200 on Node 2")
            val connectors = JsonObject(listBody!!).getJsonArray("data")
            val found = connectors?.any { (it is JsonObject) && it.getString("id") == connectorId } ?: false
            assertTrue(found, "Connector should be visible on Node 2 via REPLICATED cache")

            // Step 3: Create action on Node 1
            val actionJson = JsonObject()
                .put("id", "cluster-test-action")
                .put("name", "Test Transform Action")
                .put("type", "MESSAGE_TRANSFORM")
                .put("connectorId", connectorId)
                .put("actionParams", JsonObject()
                    .put("target", "transformed/data")
                    .put("event_bus_address", "message.transform"))

            actionId = createActionViaApi(NODE1_API_PORT, token, actionJson)
            assertNotNull(actionId, "Action should be created successfully via API")

            // Step 4: Verify action exists on Node 3 (REPLICATED cache)
            Thread.sleep(2000)
            val (actionListStatus, actionListBody) = httpGet(NODE3_API_PORT, "/api/actions", token)
            assertTrue(actionListStatus == 200, "GET /api/actions should return 200 on Node 3")
            val actions = JsonObject(actionListBody!!).getJsonArray("data")
            val actionFound = actions?.any { (it is JsonObject) && it.getString("id") == actionId } ?: false
            assertTrue(actionFound, "Action should be visible on Node 3 via REPLICATED cache")

            logger.info("Action and connector CRUD verified across cluster")
        } finally {
            actionId?.let { id -> runCatching { deleteActionViaApi(NODE1_API_PORT, token, id) } }
            connectorId?.let { id -> runCatching { deleteConnectorViaApi(NODE1_API_PORT, token, id) } }
        }
    }

    @Test
    @Order(7)
    fun `subscription propagation and client disconnect cleanup`() = runBlocking {
        val testTopic = "test/cleanup/topic"
        val testPayload = """{"msg": "hello"}"""

        val clientA = createMqttClient("cleanup-client-a")
        connectAndWait(clientA, NODE1_MQTT_PORT)
        val latchA = CountDownLatch(1)
        clientA.publishHandler { message ->
            latchA.countDown()
        }
        clientA.subscribe(testTopic, 1)

        val clientB = createMqttClient("cleanup-client-b")
        connectAndWait(clientB, NODE2_MQTT_PORT)
        var receivedCountB = 0
        val latchB1 = CountDownLatch(1)
        val latchB2 = CountDownLatch(2)
        clientB.publishHandler { message ->
            receivedCountB++
            latchB1.countDown()
            latchB2.countDown()
        }
        clientB.subscribe(testTopic, 1)

        delay(3000)

        val publisher = createMqttClient("cleanup-publisher")
        connectAndWait(publisher, NODE3_MQTT_PORT)
        publisher.publish(testTopic, Buffer.buffer(testPayload), MqttQoS.AT_LEAST_ONCE, false, false)

        val gotA1 = latchA.await(15, TimeUnit.SECONDS)
        val gotB1 = latchB1.await(15, TimeUnit.SECONDS)
        assertTrue(gotA1, "Client A on Node 1 should receive first message")
        assertTrue(gotB1, "Client B on Node 2 should receive first message")
        logger.info("Both clients received first message")

        clientA.disconnect().coAwait()
        delay(3000)

        publisher.publish(testTopic, Buffer.buffer("""{"msg": "after-disconnect"}"""), MqttQoS.AT_LEAST_ONCE, false, false)

        val gotB2 = latchB2.await(15, TimeUnit.SECONDS)
        assertTrue(gotB2, "Client B should still receive messages after Client A disconnect")
        assertTrue(receivedCountB >= 2, "Client B should have received at least 2 messages. Got: $receivedCountB")

        runCatching { publisher.disconnect().coAwait() }
        runCatching { clientB.disconnect().coAwait() }

        logger.info("Subscription propagation and disconnect cleanup verified")
    }

    @Test
    @Order(8)
    fun `rule action executes exactly once across cluster with localOnly delivery`() = runBlocking {
        val token = jwtToken ?: run {
            logger.warn("No JWT token available, skipping localOnly test")
            return@runBlocking
        }

        val suffix = System.currentTimeMillis()
        val sourceTopic = "localonly/source/$suffix"
        val resultTopic = "localonly/result/$suffix"
        var createdConnectorId: String? = null
        var createdActionId: String? = null
        var createdRuleId: String? = null

        val subscriber = createMqttClient("localonly-subscriber-$suffix")
        connectAndWait(subscriber, NODE1_MQTT_PORT)
        val resultCount = AtomicInteger(0)
        val firstResult = CountDownLatch(1)
        subscriber.publishHandler { message ->
            if (message.topicName() == resultTopic) {
                resultCount.incrementAndGet()
                firstResult.countDown()
            }
        }
        subscriber.subscribe(resultTopic, 1)
        delay(1000)

        try {
            // Connector on each node points at its own local broker. If the rule event is
            // broadcast to every node, all three nodes publish a result and the subscriber
            // on node1 sees three messages. localOnly must keep that count at one.
            val connectorJson = JsonObject()
                .put("id", "localonly-connector-$suffix")
                .put("name", "LocalOnly MQTT Connector")
                .put("type", "MQTT_FORWARD")
                .put("configParams", JsonObject()
                    .put("brokerUrl", "tcp://localhost:1883")
                    .put("topic", resultTopic)
                    .put("clientId", "localonly-forwarder-$suffix")
                    .put("qos", 1))
            val connectorId = createConnectorViaApi(NODE1_API_PORT, token, connectorJson)
            assertNotNull(connectorId, "Connector should be created successfully")
            createdConnectorId = connectorId
            delay(1000)

            val actionJson = JsonObject()
                .put("id", "localonly-action-$suffix")
                .put("name", "LocalOnly Forward Action")
                .put("type", "MESSAGE_FORWARD")
                .put("connectorId", connectorId)
                .put("actionParams", JsonObject())
                .put("executionMode", "SEQUENTIAL")
                .put("enabled", true)
            val actionId = createActionViaApi(NODE1_API_PORT, token, actionJson)
            assertNotNull(actionId, "Action should be created successfully")
            createdActionId = actionId
            delay(1000)

            val ruleJson = JsonObject()
                .put("ruleId", "localonly-rule-$suffix")
                .put("name", "LocalOnly Duplicate Guard")
                .put("script", "SELECT * FROM \"$sourceTopic\"")
                .put("actionIds", JsonArray().add(actionId))
                .put("topicFilter", sourceTopic)
                .put("eventType", "MESSAGE_PUBLISH")
                .put("conditionType", "SQL")
                .put("enabled", true)
            val ruleId = createRuleViaApi(NODE1_API_PORT, token, ruleJson)
            assertNotNull(ruleId, "Rule should be created successfully")
            createdRuleId = ruleId
            delay(3000)

            val publisher = createMqttClient("localonly-publisher-$suffix")
            connectAndWait(publisher, NODE1_MQTT_PORT)
            publisher.publish(
                sourceTopic,
                Buffer.buffer("""{"value":1}"""),
                MqttQoS.AT_LEAST_ONCE,
                false,
                false
            )

            assertTrue(
                firstResult.await(15, TimeUnit.SECONDS),
                "Rule action should forward a result message"
            )

            // Give the other cluster nodes time to process the same event if the bridge
            // accidentally broadcasts instead of using a local-only request.
            delay(5000)
            assertEquals(
                1,
                resultCount.get(),
                "Rule action should execute exactly once across the cluster, not once per node"
            )

            runCatching { publisher.disconnect().coAwait() }
        } finally {
            createdRuleId?.let { runCatching { deleteRuleViaApi(NODE1_API_PORT, token, it) } }
            createdActionId?.let { runCatching { deleteActionViaApi(NODE1_API_PORT, token, it) } }
            createdConnectorId?.let { runCatching { deleteConnectorViaApi(NODE1_API_PORT, token, it) } }
            runCatching { subscriber.disconnect().coAwait() }
        }
        Unit
    }

    private suspend fun checkMqttConnectivity(port: Int): Boolean {
        return try {
            val client = createMqttClient("health-check-$port")
            withTimeout(10000L) { client.connect(port, HOST).coAwait() }
            client.disconnect().coAwait()
            true
        } catch (e: Exception) {
            logger.warn("MQTT connectivity check failed for port $port: ${e.message}")
            false
        }
    }
}
