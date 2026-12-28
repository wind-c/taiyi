package com.wind.taiyi.verticles.api

import com.wind.taiyi.Application
import com.wind.taiyi.e2e.E2eTestConfig
import com.wind.taiyi.e2e.RuleEngineE2eTestBase
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import java.net.HttpURLConnection
import java.net.URI
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class ApiDashboardContractIntegrationTest {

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
    fun `bootstrap admin should return conflict when user already exists`() {
        val body = JsonObject()
            .put("username", "admin")
            .put("password", "admin123")
            .encode()

        val first = httpPost("/api/bootstrap/admin", body)
        assertTrue(first.first in listOf(200, 201))

        val second = httpPost("/api/bootstrap/admin", body)
        assertEquals(409, second.first)
        Unit
    }

    @Test
    fun `api should reject oversized request body`() {
        val body = JsonObject()
            .put("username", "admin")
            .put("password", "x".repeat(1_048_576))
            .encode()

        val response = httpPost("/api/bootstrap/admin", body)

        assertEquals(413, response.first)
        Unit
    }

    @Test
    fun `cluster nodes endpoint should expose current node metadata`() {
        bootstrapAdminIfNeeded()
        val token = authenticate()

        val response = httpGet("/api/cluster/nodes", token)
        assertEquals(200, response.first)

        val payload = JsonObject(response.second ?: "{}")
        val nodes = payload.getJsonArray("nodes")
        assertNotNull(nodes)
        assertTrue(nodes.size() > 0)

        val currentNode = nodes.first() as JsonObject
        assertEquals(Application.nodeId, currentNode.getString("id"))
        assertEquals(true, currentNode.getBoolean("current"))
        assertNotNull(currentNode.getString("host"))
        assertNotNull(currentNode.getInteger("mqttTcpPort"))
        assertNotNull(currentNode.getInteger("apiPort"))
        Unit
    }

    @Test
    fun `metrics nodes endpoint should expose current node inside data wrapper`() {
        bootstrapAdminIfNeeded()
        val token = authenticate()

        val response = httpGet("/api/metrics/nodes", token)
        assertEquals(200, response.first)

        val payload = JsonObject(response.second ?: "{}")
        assertEquals(true, payload.getBoolean("success"))
        val data = payload.getJsonObject("data")
        assertNotNull(data)

        val currentNode = data.getJsonObject("currentNode")
        assertNotNull(currentNode)
        assertEquals(Application.nodeId, currentNode.getString("id"))
        assertEquals("online", currentNode.getString("status"))
        Unit
    }

    @Test
    fun `metrics timeseries should reject unsupported prometheus query`() {
        bootstrapAdminIfNeeded()
        val token = authenticate()

        val response = httpGet("/api/metrics/timeseries?query=up%7Bjob%3D%22taiyi%22%7D", token)

        assertEquals(400, response.first)
        val payload = JsonObject(response.second ?: "{}")
        assertEquals(false, payload.getBoolean("success"))
        Unit
    }

    @Test
    fun `metrics timeseries should reject invalid range`() {
        bootstrapAdminIfNeeded()
        val token = authenticate()

        val response = httpGet("/api/metrics/timeseries?query=mqtt.connections.active&start=200&end=100&step=15s", token)

        assertEquals(400, response.first)
        val payload = JsonObject(response.second ?: "{}")
        assertEquals(false, payload.getBoolean("success"))
        Unit
    }

    @Test
    fun `connector api should mask sensitive config fields`() {
        bootstrapAdminIfNeeded()
        val token = authenticate()
        val connectorId = createConnector(
            token,
            JsonObject()
                .put("url", "http://127.0.0.1:19091/ingest")
                .put("password", "super-secret")
                .put("apiToken", "token-value")
                .put("plain", "visible")
        )

        val response = httpGet("/api/connectors/$connectorId", token)

        assertEquals(200, response.first)
        val config = JsonObject(response.second ?: "{}")
            .getJsonObject("data")
            .getJsonObject("config")
        assertEquals("******", config.getString("password"))
        assertEquals("******", config.getString("apiToken"))
        assertEquals("visible", config.getString("plain"))
        Unit
    }

    @Test
    fun `action api should mask sensitive config fields`() {
        bootstrapAdminIfNeeded()
        val token = authenticate()
        val connectorId = createConnector(token, JsonObject().put("url", "http://127.0.0.1:19091/ingest"))
        val actionId = createAction(
            token,
            connectorId,
            JsonObject()
                .put("template", "visible")
                .put("secretKey", "secret-value")
                .put("credential", "credential-value")
        )

        val response = httpGet("/api/actions/$actionId", token)

        assertEquals(200, response.first)
        val config = JsonObject(response.second ?: "{}")
            .getJsonObject("data")
            .getJsonObject("config")
        assertEquals("visible", config.getString("template"))
        assertEquals("******", config.getString("secretKey"))
        assertEquals("******", config.getString("credential"))
        Unit
    }

    @Test
    fun `dashboard index page should be served`() {
        val response = httpGet("/dashboard/")
        assertEquals(200, response.first)
        val body = response.second.orEmpty()
        assertTrue(body.contains("太一 Dashboard"))
        assertTrue(body.contains("Sign In"))
        Unit
    }

    @Test
    fun `dashboard app page should be served`() {
        val response = httpGet("/dashboard/app.html")
        assertEquals(200, response.first)
        val body = response.second.orEmpty()
        assertTrue(body.contains("dashboardApp()"))
        assertTrue(body.contains("Rules Engine"))
        assertTrue(body.contains("Connectors"))
        Unit
    }

    private fun bootstrapAdminIfNeeded() {
        val body = JsonObject()
            .put("username", "admin")
            .put("password", "admin123")
            .encode()
        val response = httpPost("/api/bootstrap/admin", body)
        assertTrue(response.first in listOf(200, 201, 409))
    }

    private fun authenticate(): String {
        val body = JsonObject()
            .put("username", "admin")
            .put("password", "admin123")
            .encode()
        val response = httpPost("/api/auth", body)
        assertEquals(200, response.first)
        return JsonObject(response.second ?: "{}").getString("token")
            ?: error("Token missing in auth response: ${response.second}")
    }

    private fun createConnector(token: String, config: JsonObject): String {
        val body = JsonObject()
            .put("name", "Contract HTTP Connector")
            .put("type", "HTTP")
            .put("config", config)
            .encode()
        val response = httpPost("/api/connectors", body, token)
        assertTrue(response.first in 200..299, "Connector create failed: ${response.first} ${response.second}")
        return JsonObject(response.second ?: "{}").getJsonObject("data").getString("id")
    }

    private fun createAction(token: String, connectorId: String, config: JsonObject): String {
        val body = JsonObject()
            .put("name", "Contract Forward Action")
            .put("type", "MESSAGE_FORWARD")
            .put("connectorId", connectorId)
            .put("config", config)
            .put("executionMode", "SEQUENTIAL")
            .encode()
        val response = httpPost("/api/actions", body, token)
        assertTrue(response.first in 200..299, "Action create failed: ${response.first} ${response.second}")
        return JsonObject(response.second ?: "{}").getJsonObject("data").getString("id")
    }

    private fun httpPost(path: String, body: String? = null, token: String? = null): Pair<Int, String?> {
        val url = URI.create("http://localhost:${E2eTestConfig.API_PORT}$path").toURL()
        val conn = url.openConnection() as HttpURLConnection
        conn.requestMethod = "POST"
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

    private fun httpGet(path: String, token: String? = null): Pair<Int, String?> {
        val url = URI.create("http://localhost:${E2eTestConfig.API_PORT}$path").toURL()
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
