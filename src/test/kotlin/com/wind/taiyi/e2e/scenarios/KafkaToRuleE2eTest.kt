package com.wind.taiyi.e2e.scenarios

import com.wind.taiyi.e2e.E2eTestConfig
import com.wind.taiyi.e2e.RuleEngineE2eTestBase
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.KafkaFuture
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.GroupIdNotFoundException
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.UUID
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

@Tag("e2e")
class KafkaToRuleE2eTest : RuleEngineE2eTestBase() {

    @Test
    fun `kafka consumer rule forwards a matching record and follows topic updates`(): Unit = runBlocking {
        val runId = UUID.randomUUID().toString()
        val firstTopic = "taiyi-e2e-$runId-first"
        val secondTopic = "taiyi-e2e-$runId-second"
        val createdTopics = mutableListOf<String>()
        val groupId = "taiyi-e2e-$runId"
        val received = Channel<JsonObject>(Channel.UNLIMITED)
        val sink = getVertx().createHttpServer().requestHandler { request ->
            request.bodyHandler { body ->
                received.trySend(body.toJsonObject())
                request.response().end("ok")
            }
        }.listen(0, "127.0.0.1").coAwait()

        val kafka = Admin.create(mapOf(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to E2eTestConfig.kafkaBrokers))
        var deleteInput: (() -> Unit)? = null
        var failure = runCatching {
            withContext(Dispatchers.IO) {
                for (topic in listOf(firstTopic, secondTopic)) {
                    kafka.createTopics(listOf(NewTopic(topic, 1, 1))).all().get(15, TimeUnit.SECONDS)
                    createdTopics += topic
                }
            }
            val admin = ManagementApi()
            val httpConnectorId = admin.create("connectors", JsonObject().put("name", "Kafka test HTTP sink")
                .put("type", "HTTP").put("config", JsonObject()
                    .put("url", "http://127.0.0.1:${sink.actualPort()}/receive").put("method", "POST"))).getString("id")
            val actionId = admin.create("actions", JsonObject().put("name", "Forward Kafka record")
                .put("type", "MESSAGE_FORWARD").put("connectorId", httpConnectorId)).getString("id")
            admin.create("rules", JsonObject().put("name", "Process Kafka telemetry")
                .put("eventType", "MESSAGE_RECEIVE").put("conditionType", "SQL")
                .put("script", "SELECT * FROM \"#\" WHERE payload_json.temperature = 42")
                .put("actionIds", JsonArray().add(actionId)))

            fun inputConfig(topic: String) = JsonObject().put("name", "Kafka test input")
                .put("type", "KAFKA_CONSUMER").put("config", JsonObject()
                    .put("brokers", E2eTestConfig.kafkaBrokers).put("topic", topic).put("groupId", groupId)
                    .put("autoOffsetReset", "earliest"))

            publish(firstTopic, """{"marker":"discard","temperature":7}""")
            val originalPayload = """{"marker":"first","temperature":42}"""
            publish(firstTopic, originalPayload)
            val inputConnectorId = admin.create("connectors", inputConfig(firstTopic)).getString("id")
            val inputPath = "/api/connectors/$inputConnectorId"
            val deleteConnector: () -> Unit = { admin.request("DELETE", inputPath, JsonObject(), expectedStatus = 200) }
            deleteInput = deleteConnector
            val invalidAction = JsonObject().put("name", "Use input as output")
                .put("type", "MESSAGE_FORWARD").put("connectorId", inputConnectorId)
            admin.request("POST", "/api/actions", invalidAction, expectedStatus = 400)
            val connectionTest = admin.request("POST", "$inputPath/test",
                JsonObject(), expectedStatus = 200)
            assertTrue(connectionTest.getJsonObject("data").getBoolean("success"))

            awaitAssignment(kafka, groupId, firstTopic)
            val first = withTimeout(20_000) { received.receive() }
            assertEquals(firstTopic, first.getString("topic"))
            assertEquals(originalPayload, first.getString("payload"))
            assertEquals(inputConnectorId, first.getString("clientid"))
            assertNull(withTimeoutOrNull(500) { received.receive() })

            val nextPayload = """{"marker":"after-update","temperature":42}"""
            admin.request("PUT", inputPath, inputConfig(secondTopic), expectedStatus = 200)
            awaitAssignment(kafka, groupId, secondTopic)
            publish(secondTopic, nextPayload)
            val updated = withTimeout(20_000) { received.receive() }
            assertEquals(secondTopic, updated.getString("topic"))
            assertEquals(nextPayload, updated.getString("payload"))
            assertEquals(inputConnectorId, updated.getString("clientid"))

            publish(firstTopic, """{"marker":"old-topic","temperature":42}""")
            val sentinelPayload = """{"marker":"sentinel","temperature":42}"""
            publish(secondTopic, sentinelPayload)
            val sentinel = withTimeout(20_000) { received.receive() }
            assertEquals(secondTopic, sentinel.getString("topic"))
            assertEquals(sentinelPayload, sentinel.getString("payload"))
            assertEquals(inputConnectorId, sentinel.getString("clientid"))
            assertNull(withTimeoutOrNull(800) { received.receive() })

            deleteConnector()
            deleteInput = null
            awaitAssignment(kafka, groupId, null)
        }.exceptionOrNull()

        withContext(NonCancellable + Dispatchers.IO) {
            suspend fun cleanup(action: suspend () -> Unit) {
                runCatching { action() }.onFailure { cleanupFailure ->
                    val previous = failure
                    if (previous == null) failure = cleanupFailure else previous.addSuppressed(cleanupFailure)
                }
            }

            deleteInput?.let { delete ->
                cleanup {
                    delete()
                    awaitAssignment(kafka, groupId, null)
                }
            }
            cleanup { kafka.deleteConsumerGroups(listOf(groupId)).all().awaitDeletion() }
            if (createdTopics.isNotEmpty()) cleanup { kafka.deleteTopics(createdTopics).all().awaitDeletion() }
            cleanup { kafka.close(Duration.ofSeconds(5)) }
            cleanup { sink.close().coAwait() }
            received.close()
        }
        failure?.let { throw it }
    }

    private suspend fun awaitAssignment(kafka: Admin, groupId: String, topic: String?) {
        val expected = topic?.let { listOf(setOf(TopicPartition(it, 0))) }.orEmpty()
        val matched = withTimeoutOrNull(20_000) {
            var actual: List<Set<TopicPartition>>
            do {
                actual = withContext(Dispatchers.IO) {
                    try {
                        kafka.describeConsumerGroups(listOf(groupId)).describedGroups().getValue(groupId)
                            .get(5, TimeUnit.SECONDS).members().map { it.assignment().topicPartitions() }
                    } catch (failure: ExecutionException) {
                        if (failure.cause is GroupIdNotFoundException) emptyList() else throw failure
                    }
                }
                if (actual != expected) delay(100)
            } while (actual != expected)
            true
        }
        assertTrue(matched == true, "Kafka group $groupId should have assignment $expected")
    }

    private fun KafkaFuture<*>.awaitDeletion() {
        try {
            get(10, TimeUnit.SECONDS)
        } catch (failure: ExecutionException) {
            when (failure.cause) {
                is GroupIdNotFoundException, is UnknownTopicOrPartitionException -> Unit
                else -> throw failure
            }
        }
    }

    private suspend fun publish(topic: String, payload: String) = withContext(Dispatchers.IO) {
        KafkaProducer<String, String>(
            mapOf(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to E2eTestConfig.kafkaBrokers,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
                ProducerConfig.MAX_BLOCK_MS_CONFIG to 10_000
            )
        ).use { kafka -> kafka.send(ProducerRecord(topic, payload)).get(15, TimeUnit.SECONDS) }
    }

    private class ManagementApi {
        private val http = HttpClient.newHttpClient()
        private var token: String? = null

        init {
            val credentials = JsonObject().put("username", "admin").put("password", "admin123")
            request("POST", "/api/bootstrap/admin", credentials, 200)
            token = request("POST", "/api/auth", credentials, 200).getString("token")
        }

        fun create(resource: String, config: JsonObject): JsonObject =
            request("POST", "/api/$resource", config, 201).getJsonObject("data")

        fun request(method: String, path: String, body: JsonObject, expectedStatus: Int): JsonObject {
            val builder = HttpRequest.newBuilder(URI("http://127.0.0.1:${E2eTestConfig.API_PORT}$path"))
                .timeout(Duration.ofSeconds(10)).header("Content-Type", "application/json")
                .method(method, HttpRequest.BodyPublishers.ofString(body.encode()))
            token?.let { builder.header("Authorization", "Bearer $it") }
            val response = http.send(builder.build(), HttpResponse.BodyHandlers.ofString())
            assertEquals(expectedStatus, response.statusCode(), "$method $path: ${response.body().takeIf { path != "/api/auth" }}")
            return JsonObject(response.body())
        }
    }
}
