package com.wind.taiyi.e2e.scenarios

import com.rabbitmq.client.BuiltinExchangeType
import com.rabbitmq.client.ConnectionFactory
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
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull

@Tag("e2e")
@EnabledIfEnvironmentVariable(named = "RABBITMQ_E2E_PORT", matches = "[0-9]+")
class RabbitMqToRuleE2eTest : RuleEngineE2eTestBase() {
    @Test
    fun `rabbitmq consumer forwards a matching message acknowledges it and stops after deletion`(): Unit = runBlocking {
        val brokerPort = System.getenv("RABBITMQ_E2E_PORT").toInt()
        val brokerFactory = ConnectionFactory().apply {
            host = "127.0.0.1"
            port = brokerPort
            connectionTimeout = 5000
            isAutomaticRecoveryEnabled = false
        }
        val name = "taiyi.e2e.${UUID.randomUUID()}"
        val exchange = "$name.exchange"
        val queue = "$name.queue"
        val deadLetterExchange = "$name.dead"
        val deadLetterQueue = "$name.dead.queue"
        val routingKey = "taiyi.telemetry.temperature"
        val firstPayload = """{"temperature":42,"marker":"first"}"""
        val secondPayload = """{"temperature":42,"marker":"second"}"""
        val releaseFirstResponse = Promise.promise<Void>()
        val received = Channel<JsonObject>(Channel.UNLIMITED)
        val sink = getVertx().createHttpServer().requestHandler { request ->
            val context = Vertx.currentContext()
            request.bodyHandler { body ->
                val event = body.toJsonObject()
                if (event.getString("payload") == firstPayload) {
                    releaseFirstResponse.future().onSuccess {
                        context.runOnContext { request.response().end("ok") }
                    }
                    received.trySend(event)
                } else {
                    request.response().end("ok").onSuccess { received.trySend(event) }
                }
            }
        }.listen(0, "127.0.0.1").coAwait()

        try {
            brokerFactory.newConnection().use { connection ->
                connection.createChannel().use { broker ->
                    broker.exchangeDeclare(exchange, BuiltinExchangeType.DIRECT)
                    try {
                        broker.exchangeDeclare(deadLetterExchange, BuiltinExchangeType.FANOUT)
                        broker.queueDeclare(deadLetterQueue, true, false, false, null)
                        broker.queueBind(deadLetterQueue, deadLetterExchange, "")
                        broker.queueDeclare(queue, true, false, false, mapOf("x-dead-letter-exchange" to deadLetterExchange))
                        broker.queueBind(queue, exchange, routingKey)
                        val api = ManagementApi()
                        val outputId = api.create("connectors", JsonObject().put("name", "RabbitMQ test HTTP sink")
                            .put("type", "HTTP").put("config", JsonObject()
                                .put("url", "http://127.0.0.1:${sink.actualPort()}/receive").put("method", "POST")))
                            .getString("id")
                        val actionId = api.create("actions", JsonObject().put("name", "Forward RabbitMQ delivery")
                            .put("type", "MESSAGE_FORWARD").put("connectorId", outputId)).getString("id")
                        api.create("rules", JsonObject().put("name", "Process RabbitMQ telemetry")
                            .put("eventType", "MESSAGE_RECEIVE").put("conditionType", "SQL")
                            .put("topicFilter", routingKey)
                            .put("script", "SELECT * FROM \"$routingKey\" WHERE payload_json.temperature = 42")
                            .put("actionIds", JsonArray().add(actionId)))
                        val inputId = api.create("connectors", JsonObject().put("name", "RabbitMQ test input")
                            .put("type", "RABBITMQ_CONSUMER").put("config", JsonObject()
                                .put("hostname", "127.0.0.1").put("portNumber", brokerPort.toString())
                                .put("username", "guest").put("password", "guest").put("autoDeclare", "false")
                                .put("exchangeName", exchange).put("queueName", queue).put("routingKey", routingKey)))
                            .getString("id")

                        suspend fun awaitConsumers(count: Int) = withTimeout(10_000) {
                            while (broker.consumerCount(queue) != count.toLong()) delay(100)
                        }
                        awaitConsumers(1)
                        val details = api.request("GET", "/api/connectors/$inputId", null, 200).getJsonObject("data")
                        assertEquals(true, details.getBoolean("inputOnly"))
                        val probe = api.request("POST", "/api/connectors/$inputId/test", null, 200).getJsonObject("data")
                        assertEquals(true, probe.getBoolean("success"), probe.getString("message"))

                        broker.confirmSelect()
                        broker.basicPublish(exchange, routingKey, null, """{"temperature":7}""".toByteArray())
                        broker.basicPublish(exchange, routingKey, null, firstPayload.toByteArray())
                        val first = withTimeout(10_000) { received.receive() }
                        assertEquals(routingKey, first.getString("topic"))
                        assertEquals(firstPayload, first.getString("payload"))
                        assertEquals(inputId, first.getString("clientid"))

                        broker.basicPublish(exchange, routingKey, null, secondPayload.toByteArray())
                        broker.waitForConfirmsOrDie(5_000)
                        assertNull(withTimeoutOrNull(400) { received.receive() })
                        assertEquals(1L, broker.messageCount(queue), "The second delivery must wait for the first ACK")
                        releaseFirstResponse.complete()
                        val second = withTimeout(10_000) { received.receive() }
                        assertEquals(secondPayload, second.getString("payload"))
                        assertNull(withTimeoutOrNull(400) { received.receive() })

                        api.request("DELETE", "/api/connectors/$inputId", null, 200)
                        awaitConsumers(0)
                        // Closing the consumer channel would have returned unacknowledged deliveries.
                        assertEquals(0L, broker.messageCount(queue))
                        assertEquals(0L, broker.messageCount(deadLetterQueue))
                        val afterDelete = """{"temperature":42,"marker":"after-delete"}"""
                        broker.basicPublish(exchange, routingKey, null, afterDelete.toByteArray())
                        val remaining = assertNotNull(broker.basicGet(queue, true))
                        assertEquals(afterDelete, remaining.body.toString(Charsets.UTF_8))
                        assertNull(withTimeoutOrNull(400) { received.receive() })
                    } finally {
                        releaseFirstResponse.tryComplete()
                        broker.queueDelete(queue)
                        broker.queueDelete(deadLetterQueue)
                        broker.exchangeDelete(exchange)
                        broker.exchangeDelete(deadLetterExchange)
                    }
                }
            }
        } finally {
            sink.close().coAwait()
            received.close()
        }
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
