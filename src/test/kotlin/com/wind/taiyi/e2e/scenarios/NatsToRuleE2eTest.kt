package com.wind.taiyi.e2e.scenarios

import com.wind.taiyi.e2e.E2eTestConfig
import com.wind.taiyi.e2e.RuleEngineE2eTestBase
import io.nats.client.Nats
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.condition.EnabledIf
import org.junit.jupiter.api.io.TempDir
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull

@Tag("e2e")
@EnabledIf("isNatsConfigured")
class NatsToRuleE2eTest : RuleEngineE2eTestBase() {
    companion object {
        @JvmStatic
        fun isNatsConfigured(): Boolean =
            !System.getenv("NATS_E2E_URL").isNullOrBlank() || !System.getenv("NATS_SERVER_EXE").isNullOrBlank()
    }

    @TempDir
    lateinit var serverDirectory: Path

    @Test
    fun `nats consumer forwards a matching subject and unsubscribes after deletion`(): Unit = runBlocking {
        val externalUrl = System.getenv("NATS_E2E_URL")?.takeIf { it.isNotBlank() }
        var broker: Process? = null
        val serverUrl: String
        val monitorUrl: String
        if (externalUrl != null) {
            serverUrl = externalUrl
            monitorUrl = System.getenv("NATS_E2E_MONITOR_URL")?.takeIf { it.isNotBlank() } ?: "http://127.0.0.1:8222"
        } else {
            val executable = Path.of(System.getenv("NATS_SERVER_EXE")).toAbsolutePath()
            val serverLog = serverDirectory.resolve("nats.log")
            val started = ProcessBuilder(
                executable.toString(), "-a", "127.0.0.1", "-p", "-1", "-m", "-1",
                "--ports_file_dir", serverDirectory.toString()
            ).redirectErrorStream(true).redirectOutput(serverLog.toFile()).start()
            broker = started
            val portsFile = serverDirectory.resolve("${executable.fileName}_${started.pid()}.ports")
            val ports = assertNotNull(withTimeoutOrNull(10_000) {
                while (started.isAlive && !Files.exists(portsFile)) delay(50)
                if (Files.exists(portsFile)) JsonObject(Files.readString(portsFile)) else null
            }, "NATS did not start: ${Files.readString(serverLog)}")
            serverUrl = ports.getJsonArray("nats").getString(0)
            monitorUrl = ports.getJsonArray("monitoring").getString(0)
        }

        try {
            val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()
            val received = Channel<JsonObject>(Channel.UNLIMITED)
            val sink = getVertx().createHttpServer().requestHandler { request ->
                request.bodyHandler { body ->
                    received.trySend(body.toJsonObject())
                    request.response().end("ok")
                }
            }.listen(0, "127.0.0.1").coAwait()

            try {
                val api = ManagementApi(http)
                val httpConnectorId = api.create("connectors", JsonObject().put("name", "NATS test HTTP sink")
                    .put("type", "HTTP").put("config", JsonObject()
                        .put("url", "http://127.0.0.1:${sink.actualPort()}/receive").put("method", "POST"))).getString("id")
                val actionId = api.create("actions", JsonObject().put("name", "Forward NATS record")
                    .put("type", "MESSAGE_FORWARD").put("connectorId", httpConnectorId)).getString("id")
                val subject = "taiyi.telemetry.temperature"
                val subscription = "taiyi.telemetry.*"
                api.create("rules", JsonObject().put("name", "Process NATS telemetry")
                    .put("eventType", "MESSAGE_RECEIVE").put("conditionType", "SQL")
                    .put("topicFilter", subject)
                    .put("script", "SELECT * FROM \"$subject\" WHERE payload_json.temperature = 42")
                    .put("actionIds", JsonArray().add(actionId)))
                val queue = "taiyi-e2e"
                val inputId = api.create("connectors", JsonObject().put("name", "NATS test input")
                    .put("type", "NATS_CONSUMER").put("config", JsonObject()
                        .put("servers", serverUrl).put("topic", subscription).put("queueName", queue))).getString("id")
                val details = api.request("GET", "/api/connectors/$inputId", null, 200).getJsonObject("data")
                assertEquals(true, details.getBoolean("inputOnly"))
                val rejected = api.request("POST", "/api/actions", JsonObject().put("name", "Invalid NATS output")
                    .put("type", "MESSAGE_FORWARD").put("connectorId", inputId), 400)
                assertEquals("connectorId", rejected.getString("field"))

                suspend fun awaitSubscription(present: Boolean) = withTimeout(10_000) {
                    while (isSubscribed(http, monitorUrl, subscription, queue) != present) delay(100)
                }
                awaitSubscription(true)
                val probe = api.request("POST", "/api/connectors/$inputId/test", null, 200).getJsonObject("data")
                assertEquals(true, probe.getBoolean("success"), probe.getString("message"))

                Nats.connect(serverUrl).use { producer ->
                    producer.publish("taiyi.telemetry.other", """{"temperature":42}""".toByteArray())
                    producer.publish(subject, """{"temperature":7}""".toByteArray())
                    val payload = """{"temperature":42,"marker":"accepted"}"""
                    producer.publish(subject, payload.toByteArray())
                    producer.flush(Duration.ofSeconds(5))

                    val action = withTimeout(10_000) { received.receive() }
                    assertEquals(subject, action.getString("topic"))
                    assertEquals(payload, action.getString("payload"))
                    assertEquals(inputId, action.getString("clientid"))
                    assertNull(withTimeoutOrNull(400) { received.receive() })

                    api.request("DELETE", "/api/connectors/$inputId", null, 200)
                    awaitSubscription(false)
                    producer.publish(subject, """{"temperature":42,"marker":"after-delete"}""".toByteArray())
                    producer.flush(Duration.ofSeconds(5))
                    assertNull(withTimeoutOrNull(400) { received.receive() })
                }
            } finally {
                sink.close().coAwait()
                received.close()
            }
        } finally {
            broker?.let { proc ->
                proc.destroy()
                if (!proc.waitFor(3, TimeUnit.SECONDS)) {
                    proc.destroyForcibly()
                    check(proc.waitFor(3, TimeUnit.SECONDS)) { "NATS test process did not exit" }
                }
            }
        }
    }

    private fun isSubscribed(http: HttpClient, monitorUrl: String, subject: String, queue: String): Boolean {
        val request = HttpRequest.newBuilder(URI("$monitorUrl/subsz?subs=1"))
            .timeout(Duration.ofSeconds(5)).GET().build()
        val response = http.send(request, HttpResponse.BodyHandlers.ofString())
        assertEquals(200, response.statusCode())
        return JsonObject(response.body()).getJsonArray("subscriptions_list", JsonArray())
            .any {
                val subscription = it as JsonObject
                subscription.getString("subject") == subject && subscription.getString("qgroup") == queue
            }
    }

    private class ManagementApi(private val http: HttpClient) {
        private var token: String? = null

        init {
            val credentials = JsonObject().put("username", "admin").put("password", "admin123")
            request("POST", "/api/bootstrap/admin", credentials, 200)
            token = request("POST", "/api/auth", credentials, 200).getString("token")
        }

        fun create(resource: String, body: JsonObject): JsonObject =
            request("POST", "/api/$resource", body, 201).getJsonObject("data")

        fun request(method: String, path: String, body: JsonObject?, expectedStatus: Int): JsonObject {
            val builder = HttpRequest.newBuilder(URI("http://127.0.0.1:${E2eTestConfig.API_PORT}$path"))
                .timeout(Duration.ofSeconds(10)).header("Content-Type", "application/json")
                .method(method, body?.let { HttpRequest.BodyPublishers.ofString(it.encode()) }
                    ?: HttpRequest.BodyPublishers.noBody())
            token?.let { builder.header("Authorization", "Bearer $it") }
            val response = http.send(builder.build(), HttpResponse.BodyHandlers.ofString())
            assertEquals(expectedStatus, response.statusCode(), "$method $path")
            return JsonObject(response.body())
        }
    }
}
