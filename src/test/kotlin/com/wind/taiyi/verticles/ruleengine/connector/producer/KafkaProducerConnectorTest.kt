package com.wind.taiyi.verticles.ruleengine.connector.producer

import com.wind.taiyi.verticles.ruleengine.MqttPublishEvent
import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import com.wind.taiyi.verticles.ruleengine.action.ActionType
import com.wind.taiyi.verticles.ruleengine.action.BatchSendAction
import com.wind.taiyi.verticles.ruleengine.action.ExecutionMode
import com.wind.taiyi.verticles.ruleengine.action.MessageForwardAction
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import com.wind.taiyi.verticles.ruleengine.rule.RuleContext
import io.mockk.every
import io.mockk.mockk
import io.mockk.mockkStatic
import io.mockk.slot
import io.mockk.unmockkStatic
import io.mockk.verify
import io.vertx.core.json.JsonArray
import kotlinx.coroutines.runBlocking
import org.apache.camel.component.kafka.KafkaClientFactory
import org.apache.camel.component.kafka.KafkaComponent
import org.apache.camel.impl.DefaultCamelContext
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.DescribeTopicsResult
import org.apache.kafka.clients.producer.MockProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.KafkaFuture
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Duration
import java.util.Properties

class KafkaProducerConnectorTest {
    @Test
    fun `forward action applies Kafka producer options and sends a keyed record`(): Unit = runBlocking {
        val brokers = "localhost:9092"
        val topic = "business-topic"
        val producer = MockProducer(true, StringSerializer(), StringSerializer())
        val factory = mockk<KafkaClientFactory>()
        val properties = slot<Properties>()
        every { factory.getBrokers(any()) } returns brokers
        every { factory.getProducer(capture(properties)) } returns producer
        val camel = DefaultCamelContext()
        camel.addComponent("kafka", KafkaComponent(camel).apply { kafkaClientFactory = factory })
        val connector = KafkaConnector(ConnectorConfig("kafka", "Kafka", ConnectorType.KAFKA_PRODUCER, mapOf(
            "brokers" to brokers, "topic" to topic, "propertiesRef" to "producerConfig",
            "acks" to "all", "batchSize" to "32768", "lingerMs" to "20", "retries" to "4",
            "compressionType" to "gzip", "partitionId" to "1", "partitionKey" to "default&key"
        )), camel)
        val action = MessageForwardAction(ActionConfig("forward", "Forward", ActionType.MESSAGE_FORWARD,
            connector.config.id, emptyMap(), executionMode = ExecutionMode.SEQUENTIAL), connector)
        val event = MqttPublishEvent("device", "input/topic", 0, false, byteArrayOf(), "test-node")
        val context = RuleContext(mockk(), "device", event, event.toSqlContext(), mutableMapOf(
            "key" to "selected-key", "value" to "first payload"
        ))

        try {
            camel.start()
            action.execute<Unit>(context, null).getOrThrow()
            action.execute<Unit>(context.copy(ruleMessage = mutableMapOf("value" to "second payload")), null).getOrThrow()

            assertEquals(listOf(topic, topic), producer.history().map { it.topic() })
            assertEquals(listOf(1, 1), producer.history().map { it.partition() })
            assertEquals(listOf("selected-key", "default&key"), producer.history().map { it.key() })
            assertEquals(listOf("first payload", "second payload"), producer.history().map { it.value() })
            val effective = properties.captured
            assertEquals("all", effective[ProducerConfig.ACKS_CONFIG].toString())
            assertEquals("32768", effective[ProducerConfig.BATCH_SIZE_CONFIG].toString())
            assertEquals("20", effective[ProducerConfig.LINGER_MS_CONFIG].toString())
            assertEquals("4", effective[ProducerConfig.RETRIES_CONFIG].toString())
            assertEquals("gzip", effective[ProducerConfig.COMPRESSION_TYPE_CONFIG].toString())

            val batchAction = BatchSendAction(ActionConfig("batch", "Batch", ActionType.BATCH_SEND,
                connector.config.id, mapOf("batch.size" to "1"), executionMode = ExecutionMode.SEQUENTIAL), connector)
            try {
                batchAction.execute<String>(context, null).getOrThrow()
                val record = producer.history().last()
                assertEquals(3, producer.history().size)
                assertEquals(1, record.partition())
                assertEquals("default&key", record.key())
                assertEquals("input/topic", JsonArray(record.value()).getJsonObject(0).getString("topic"))
            } finally {
                batchAction.close()
            }
        } finally {
            camel.stop()
        }
    }

    @Test
    fun `connection test reads topic metadata without publishing`() {
        val brokers = "localhost:9092"
        val topic = "business-topic"
        val kafka = MockProducer(true, StringSerializer(), StringSerializer())
        val camel = DefaultCamelContext()
        val factory = mockk<KafkaClientFactory>()
        every { factory.getBrokers(any()) } returns brokers
        every { factory.getProducer(any()) } returns kafka
        camel.addComponent("kafka", KafkaComponent(camel).apply {
            configuration.securityProtocol = "SASL_SSL"
            kafkaClientFactory = factory
        })
        val config = ConnectorConfig(
            "test", "Kafka", ConnectorType.KAFKA_PRODUCER,
            mapOf("brokers" to brokers, "topic" to topic, "propertiesRef" to "producerConfig")
        )
        val admin = mockk<Admin>()
        val topics = mockk<DescribeTopicsResult>()
        every { admin.describeTopics(listOf(topic)) } returns topics
        every { topics.allTopicNames() } returns KafkaFuture.completedFuture(emptyMap())
        every { admin.close(any<Duration>()) } returns Unit
        val settings = slot<Map<String, Any>>()

        mockkStatic(Admin::class)
        try {
            every { Admin.create(capture(settings)) } returns admin

            val result = KafkaConnector(config, camel).testConnection()

            assertTrue(kafka.history().isEmpty(), "Connection testing published to a business topic")
            assertTrue(result.success, result.message)
            assertEquals(brokers, settings.captured[AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG])
            assertEquals("SASL_SSL", settings.captured[AdminClientConfig.SECURITY_PROTOCOL_CONFIG])
            verify(exactly = 1) { admin.describeTopics(listOf(topic)) }
            verify(exactly = 1) { admin.close(any<Duration>()) }
        } finally {
            unmockkStatic(Admin::class)
            camel.stop()
        }
    }
}
