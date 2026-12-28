package com.wind.taiyi.e2e.scenarios

import com.wind.taiyi.e2e.E2eTestConfig
import com.wind.taiyi.e2e.RuleEngineE2eTestBase
import io.vertx.core.Promise
import io.vertx.core.Vertx
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.pulsar.client.admin.PulsarAdmin
import org.apache.pulsar.client.api.PulsarClient
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.UUID
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

@Tag("e2e")
@EnabledIfEnvironmentVariable(named = "PULSAR_E2E_URL", matches = ".+")
class PulsarToRuleE2eTest : RuleEngineE2eTestBase() {
    @Test
    fun `pulsar consumer forwards received events acknowledges after processing and closes on deletion`(): Unit = runBlocking {
        val brokerUrl = System.getenv("PULSAR_E2E_URL")
        val adminUrl = System.getenv("PULSAR_E2E_ADMIN_URL") ?: "http://127.0.0.1:8080"
        val topicName = "taiyi-e2e-${UUID.randomUUID()}"
        val topic = "persistent://public/default/$topicName"
        val subscription = "taiyi-e2e"
        val payload = """{"temperature":42,"marker":"forwarded"}"""
        val received = Channel<JsonObject>(Channel.UNLIMITED)
        val releaseResponse = Promise.promise<Void>()
        val sink = getVertx().createHttpServer().requestHandler { request ->
            val context = Vertx.currentContext()
            request.bodyHandler { body ->
                releaseResponse.future().onSuccess {
                    context.runOnContext { request.response().end("ok") }
                }
                received.trySend(body.toJsonObject())
            }
        }.listen(0, "127.0.0.1").coAwait()

        try {
            PulsarAdmin.builder().serviceHttpUrl(adminUrl)
                .requestTimeout(5, TimeUnit.SECONDS).build().use { admin ->
                    val topics = admin.topics()
                    topics.createNonPartitionedTopic(topic)
                    try {
                        val api = ManagementApi()
                        val outputId = api.create("connectors", JsonObject().put("name", "Pulsar test HTTP sink")
                            .put("type", "HTTP").put("config", JsonObject()
                                .put("url", "http://127.0.0.1:${sink.actualPort()}/receive").put("method", "POST")))
                            .getString("id")
                        val actionId = api.create("actions", JsonObject().put("name", "Forward Pulsar record")
                            .put("type", "MESSAGE_FORWARD").put("connectorId", outputId)).getString("id")
                        api.create("rules", JsonObject().put("name", "Process Pulsar telemetry")
                            .put("eventType", "MESSAGE_RECEIVE").put("conditionType", "SQL")
                            .put("topicFilter", topic)
                            .put("script", "SELECT * FROM \"$topic\" WHERE payload_json.temperature = 42")
                            .put("actionIds", JsonArray().add(actionId)))
                        val inputId = api.create("connectors", JsonObject().put("name", "Pulsar test input")
                            .put("type", "PULSAR_CONSUMER").put("config", JsonObject()
                                .put("serviceUrl", brokerUrl).put("persistence", "persistent")
                                .put("tenant", "public").put("namespace", "default").put("topic", topicName)
                                .put("subscriptionName", subscription).put("subscriptionType", "SHARED")
                                .put("subscriptionInitialPosition", "LATEST"))).getString("id")

                        fun subscriptionStats() = topics.getStats(topic, true).subscriptions[subscription]

                        awaitBrokerState("Pulsar subscription should have one consumer") {
                            subscriptionStats()?.consumers?.size == 1
                        }
                        val details = api.request("GET", "/api/connectors/$inputId", null, 200).getJsonObject("data")
                        assertEquals(true, details.getBoolean("inputOnly"))
                        val probe = api.request("POST", "/api/connectors/$inputId/test", null, 200).getJsonObject("data")
                        assertEquals(true, probe.getBoolean("success"), probe.getString("message"))
                        assertEquals(setOf(subscription), topics.getSubscriptions(topic).toSet())

                        PulsarClient.builder().serviceUrl(brokerUrl)
                            .operationTimeout(5, TimeUnit.SECONDS).build().use { client ->
                                client.newProducer().topic(topic).sendTimeout(5, TimeUnit.SECONDS).create().use { producer ->
                                    producer.send("""{"temperature":7}""".toByteArray())
                                    awaitBrokerState("A filtered delivery should be acknowledged") {
                                        subscriptionStats()?.msgBacklog == 0L
                                    }
                                    producer.send(payload.toByteArray())
                                    val forwarded = withTimeout(10_000) { received.receive() }
                                    assertEquals(topic, forwarded.getString("topic"))
                                    assertEquals(payload, forwarded.getString("payload"))
                                    assertEquals(inputId, forwarded.getString("clientid"))

                                    awaitBrokerState("The forwarded delivery should remain unacknowledged while HTTP is pending") {
                                        subscriptionStats()?.unackedMessages == 1L
                                    }
                                    releaseResponse.complete()
                                    awaitBrokerState("The subscription backlog should clear after the HTTP response") {
                                        subscriptionStats()?.msgBacklog == 0L
                                    }
                                    assertNull(withTimeoutOrNull(400) { received.receive() })

                                    api.request("DELETE", "/api/connectors/$inputId", null, 200)
                                    awaitBrokerState("The durable subscription should have no connected consumers after deletion") {
                                        subscriptionStats()?.consumers?.isEmpty() == true
                                    }
                                    producer.send(payload.toByteArray())
                                    awaitBrokerState("The delivery published after deletion should remain in the subscription backlog") {
                                        subscriptionStats()?.msgBacklog == 1L
                                    }
                                    assertNull(withTimeoutOrNull(400) { received.receive() })
                                }
                            }
                    } finally {
                        releaseResponse.tryComplete()
                        topics.delete(topic, true)
                    }
                }
        } finally {
            sink.close().coAwait()
            received.close()
        }
    }

    private suspend fun awaitBrokerState(message: String, condition: () -> Boolean) {
        val reached = withTimeoutOrNull(10_000) {
            while (!condition()) delay(100)
            true
        }
        assertTrue(reached == true, message)
    }

    private class ManagementApi {
        private val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()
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
