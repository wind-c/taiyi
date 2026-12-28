package com.wind.taiyi.e2e.scenarios

import com.wind.taiyi.e2e.E2eTestConfig
import com.wind.taiyi.e2e.RuleEngineE2eTestBase
import com.wind.taiyi.verticles.ruleengine.ActionFactory
import com.wind.taiyi.verticles.ruleengine.ConnectorFactory
import com.wind.taiyi.verticles.ruleengine.RuleFactory
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Test
import java.net.HttpURLConnection
import java.net.URI
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class RuleDashboardApiSyncE2eTest : RuleEngineE2eTestBase() {

    @Test
    fun `rest api create flow should sync connector action and rule into runtime caches`() = runBlocking {
        val token = ensureAdminAndGetToken()

        val connectorId = createConnector(token)
        waitUntil("connector runtime sync") { ConnectorFactory.get(connectorId) != null }

        val actionId = createAction(token, connectorId)
        waitUntil("action runtime sync") { ActionFactory.get(actionId) != null }

        val ruleId = createRule(token, actionId)
        waitUntil("rule runtime sync") { RuleFactory.get(ruleId) != null }

        assertNotNull(ConnectorFactory.get(connectorId))
        assertNotNull(ActionFactory.get(actionId))
        assertNotNull(RuleFactory.get(ruleId))
        Unit
    }

    private suspend fun waitUntil(description: String, predicate: () -> Boolean) {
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
        val bootstrap = httpPost("/api/bootstrap/admin", bootstrapBody)
        assertTrue(bootstrap.first in listOf(200, 201, 409))

        val authBody = JsonObject()
            .put("username", "admin")
            .put("password", "admin123")
            .encode()
        val auth = httpPost("/api/auth", authBody)
        assertTrue(auth.first == 200, "Auth should succeed, got ${auth.first}")

        val token = JsonObject(auth.second ?: "{}").getString("token")
        assertNotNull(token)
        return token
    }

    private fun createConnector(token: String): String {
        val body = JsonObject()
            .put("name", "REST Sync HTTP Connector")
            .put("type", "HTTP")
            .put("config", JsonObject()
                .put("url", "http://127.0.0.1:65535/test")
                .put("method", "POST"))
            .encode()

        val response = httpPost("/api/connectors", body, token)
        assertTrue(response.first in 200..299, "Connector create should succeed, got ${response.first}")
        return JsonObject(response.second ?: "{}").getJsonObject("data")?.getString("id")
            ?: error("Connector id missing in response: ${response.second}")
    }

    private fun createAction(token: String, connectorId: String): String {
        val body = JsonObject()
            .put("name", "REST Sync Forward Action")
            .put("type", "MESSAGE_FORWARD")
            .put("connectorId", connectorId)
            .put("config", JsonObject())
            .put("executionMode", "SEQUENTIAL")
            .encode()

        val response = httpPost("/api/actions", body, token)
        assertTrue(response.first in 200..299, "Action create should succeed, got ${response.first}")
        return JsonObject(response.second ?: "{}").getJsonObject("data")?.getString("id")
            ?: error("Action id missing in response: ${response.second}")
    }

    private fun createRule(token: String, actionId: String): String {
        val body = JsonObject()
            .put("name", "REST Sync Rule")
            .put("script", "SELECT * FROM \"rest/sync\"")
            .put("actionIds", JsonArray().add(actionId))
            .put("topicFilter", "rest/sync")
            .put("eventType", "MESSAGE_PUBLISH")
            .put("conditionType", "SQL")
            .encode()

        val response = httpPost("/api/rules", body, token)
        assertTrue(response.first in 200..299, "Rule create should succeed, got ${response.first}")
        return JsonObject(response.second ?: "{}").getJsonObject("data")?.getString("ruleId")
            ?: error("Rule id missing in response: ${response.second}")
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
}
