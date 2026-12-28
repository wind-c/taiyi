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
import org.apache.rocketmq.client.exception.MQBrokerException
import org.apache.rocketmq.client.exception.MQClientException
import org.apache.rocketmq.client.producer.DefaultMQProducer
import org.apache.rocketmq.client.producer.SendStatus
import org.apache.rocketmq.common.TopicConfig
import org.apache.rocketmq.common.message.Message
import org.apache.rocketmq.common.message.MessageQueue
import org.apache.rocketmq.remoting.protocol.ResponseCode
import org.apache.rocketmq.remoting.protocol.header.QueryConsumerOffsetRequestHeader
import org.apache.rocketmq.remoting.protocol.subscription.SubscriptionGroupConfig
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
import kotlin.test.assertNull
import kotlin.test.assertTrue

@Tag("e2e")
@EnabledIfEnvironmentVariable(named = "ROCKETMQ_E2E_NAMESRV", matches = ".+")
class RocketMqToRuleE2eTest : RuleEngineE2eTestBase() {
    @Test
    fun `rocketmq consumer forwards received events and commits only after processing`(): Unit = runBlocking {
        val nameServer = System.getenv("ROCKETMQ_E2E_NAMESRV")
        val suffix = UUID.randomUUID().toString()
        val topic = "taiyi-e2e-$suffix"
        val group = "taiyi-input-$suffix"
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

        val producer = DefaultMQProducer("taiyi-e2e-$suffix").apply {
            namesrvAddr = nameServer
            instanceName = "taiyi-e2e-$suffix"
        }
        try {
            producer.start()
            val remoting = producer.defaultMQProducerImpl.getMqClientFactory().getMQClientAPIImpl()
            val broker = remoting.getBrokerClusterInfo(RPC_TIMEOUT_MS).brokerAddrTable.values.first()
            val brokerAddress = broker.selectBrokerAddr()
            val queue = MessageQueue(topic, broker.brokerName, 0)
            remoting.createTopic(brokerAddress, "TBW102", TopicConfig(topic, 1, 1), RPC_TIMEOUT_MS)
            try {
                remoting.createSubscriptionGroup(brokerAddress, SubscriptionGroupConfig().apply {
                    groupName = group
                }, RPC_TIMEOUT_MS)

                val api = ManagementApi()
                val outputId = api.create("connectors", JsonObject().put("name", "RocketMQ test HTTP sink")
                    .put("type", "HTTP").put("config", JsonObject()
                        .put("url", "http://127.0.0.1:${sink.actualPort()}/receive").put("method", "POST")))
                    .getString("id")
                val actionId = api.create("actions", JsonObject().put("name", "Forward RocketMQ record")
                    .put("type", "MESSAGE_FORWARD").put("connectorId", outputId)).getString("id")
                api.create("rules", JsonObject().put("name", "Process RocketMQ telemetry")
                    .put("eventType", "MESSAGE_RECEIVE").put("conditionType", "SQL")
                    .put("topicFilter", topic)
                    .put("script", "SELECT * FROM \"$topic\" WHERE payload_json.temperature = 42")
                    .put("actionIds", JsonArray().add(actionId)))
                val inputId = api.create("connectors", JsonObject().put("name", "RocketMQ test input")
                    .put("type", "ROCKETMQ_CONSUMER").put("config", JsonObject()
                        .put("namesrvAddr", nameServer).put("topic", topic).put("consumerGroup", group)
                        .put("subscribeTags", "telemetry"))).getString("id")

                fun connectedClients() = try {
                    remoting.getConsumerConnectionList(brokerAddress, group, RPC_TIMEOUT_MS).connectionSet
                } catch (error: MQBrokerException) {
                    if (error.responseCode != ResponseCode.CONSUMER_NOT_ONLINE) throw error
                    emptySet()
                }

                awaitBrokerState("RocketMQ should assign the queue to the connector") {
                    connectedClients().any { connection ->
                        try {
                            remoting.getConsumerRunningInfo(brokerAddress, group, connection.clientId, false, RPC_TIMEOUT_MS)
                                .mqTable.containsKey(queue)
                        } catch (error: MQClientException) {
                            if (error.responseCode != ResponseCode.CONSUMER_NOT_ONLINE) throw error
                            false
                        }
                    }
                }
                val details = api.request("GET", "/api/connectors/$inputId", null, 200).getJsonObject("data")
                assertEquals(true, details.getBoolean("inputOnly"))
                val probe = api.request("POST", "/api/connectors/$inputId/test", null, 200).getJsonObject("data")
                assertEquals(true, probe.getBoolean("success"), probe.getString("message"))

                val offsetRequest = QueryConsumerOffsetRequestHeader().apply {
                    consumerGroup = group
                    this.topic = queue.topic
                    queueId = queue.queueId
                }
                fun committedOffset() = try {
                    remoting.queryConsumerOffset(brokerAddress, offsetRequest, RPC_TIMEOUT_MS)
                } catch (error: MQBrokerException) {
                    if (error.responseCode != ResponseCode.QUERY_NOT_FOUND) throw error
                    -1L
                }

                val sent = producer.send(Message(topic, "telemetry", payload.toByteArray()), queue, RPC_TIMEOUT_MS)
                assertEquals(SendStatus.SEND_OK, sent.sendStatus)
                val forwarded = withTimeout(10_000) { received.receive() }
                assertEquals(topic, forwarded.getString("topic"))
                assertEquals(payload, forwarded.getString("payload"))
                assertEquals(inputId, forwarded.getString("clientid"))

                // Observe a full offset-persistence interval while the HTTP response is held.
                val consumedOffset = sent.queueOffset + 1
                val committedBeforeResponse = withTimeoutOrNull(6_000) {
                    while (committedOffset() < consumedOffset) delay(100)
                    true
                }
                assertNull(committedBeforeResponse, "RocketMQ committed the delivery while HTTP was pending")
                releaseResponse.complete()
                awaitBrokerState("RocketMQ should commit the delivery after the HTTP response") {
                    committedOffset() == consumedOffset
                }

                api.request("DELETE", "/api/connectors/$inputId", null, 200)
                awaitBrokerState("RocketMQ consumer group should disconnect after deletion") {
                    connectedClients().isEmpty()
                }
                val afterDelete = producer.send(Message(topic, "telemetry", payload.toByteArray()), queue, RPC_TIMEOUT_MS)
                assertEquals(SendStatus.SEND_OK, afterDelete.sendStatus)
                assertEquals(consumedOffset, afterDelete.queueOffset)
                assertEquals(consumedOffset, committedOffset())
                assertNull(withTimeoutOrNull(400) { received.receive() })
            } finally {
                releaseResponse.tryComplete()
                remoting.deleteSubscriptionGroup(brokerAddress, group, true, RPC_TIMEOUT_MS)
                remoting.deleteTopicInBroker(brokerAddress, topic, RPC_TIMEOUT_MS)
                remoting.deleteTopicInNameServer(nameServer, topic, RPC_TIMEOUT_MS)
            }
        } finally {
            producer.shutdown()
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

    private companion object {
        const val RPC_TIMEOUT_MS = 3_000L
    }
}
