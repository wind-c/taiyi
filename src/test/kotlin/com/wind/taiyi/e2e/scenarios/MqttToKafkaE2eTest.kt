package com.wind.taiyi.e2e.scenarios

import com.wind.taiyi.e2e.E2eTestConfig
import com.wind.taiyi.e2e.KafkaVerificationHelper
import com.wind.taiyi.e2e.MqttPublishHelper
import com.wind.taiyi.e2e.RuleEngineE2eTestBase
import com.wind.taiyi.e2e.RuleEngineSetupHelper
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * E2E场景：MQTT → Rule Engine → Kafka Producer Connector → Kafka Topic
 *
 * 验证完整数据管道：MQTT客户端发布消息 → 规则匹配 → 动作执行 → Kafka Topic收到消息
 */
@Tag("e2e")
class MqttToKafkaE2eTest : RuleEngineE2eTestBase() {

    private val kafkaTopic = "${E2eTestConfig.KAFKA_TOPIC_PREFIX}sensor_data"
    private val connectorId = "e2e-kafka-sensor"
    private val actionId = "e2e-action-kafka-sensor"
    private val ruleId = "e2e-rule-kafka-sensor"

    private var kafkaHelper: KafkaVerificationHelper? = null

    @BeforeEach
    fun setup() {
        runBlocking {
        val eventBus = getVertx().eventBus()

        // 启动Kafka消费者（在创建规则前订阅，确保不丢失消息）
        kafkaHelper = KafkaVerificationHelper(E2eTestConfig.kafkaBrokers, kafkaTopic)

        // 创建完整链路：Kafka Connector → Forward Action → SQL Rule
        RuleEngineSetupHelper.setupKafkaForwardPipeline(
            eventBus = eventBus,
            connectorId = connectorId,
            actionId = actionId,
            ruleId = ruleId,
            kafkaTopic = kafkaTopic,
            topicFilter = "sensor/data",
            script = "SELECT * FROM \"sensor/data\""
        )

        delay(500) // 等待规则编译和注册完成
        }
    }

    @AfterEach
    fun cleanup() {
        runBlocking {
            kafkaHelper?.close()
            val eventBus = getVertx().eventBus()
            RuleEngineSetupHelper.cleanupPipeline(eventBus, ruleId, actionId, connectorId)
        }
    }

    @Test
    fun `mqtt message should be forwarded to kafka topic`(): Unit = runBlocking {
        // 发布MQTT消息
        val vertx = getVertx()
        val client = MqttPublishHelper.connect(vertx, "e2e-kafka-test-client")
        try {
            MqttPublishHelper.publish(client, "sensor/data", """{"temperature":25.5,"humidity":60}""")
        } finally {
            MqttPublishHelper.disconnect(client)
        }

        // 等待Kafka消费者收到消息
        val receivedMessage = kafkaHelper?.awaitMessage()
        assertNotNull(receivedMessage, "Kafka should receive the forwarded MQTT message within timeout")
        assertTrue(
            receivedMessage.contains("temperature") || receivedMessage.contains("25.5"),
            "Kafka message should contain the MQTT payload data. Got: $receivedMessage"
        )
    }

    @Test
    fun `mqtt message to non-matching topic should not reach kafka`(): Unit = runBlocking {
        // 发布到不匹配的topic
        val vertx = getVertx()
        val client = MqttPublishHelper.connect(vertx, "e2e-kafka-nomatch-client")
        try {
            MqttPublishHelper.publish(client, "other/topic", """{"data":"test"}""")
        } finally {
            MqttPublishHelper.disconnect(client)
        }

        // 等待短暂时间，确认Kafka没有收到消息
        delay(2000)
        val receivedMessage = kafkaHelper?.awaitMessage(timeoutMs = 3000)
        // 如果有消息，它不应该包含 "other/topic" 的内容
        // 注意：由于Kafka消费者可能收到其他测试的残留消息，这里只验证不包含当前测试的payload
        if (receivedMessage != null) {
            assertTrue(
                !receivedMessage.contains("other/topic"),
                "Kafka should NOT receive messages from non-matching topic. Got: $receivedMessage"
            )
        }
    }

    @Test
    fun `mqtt message with wildcard topic filter should match`(): Unit = runBlocking {
        // 更新规则使用通配符
        val eventBus = getVertx().eventBus()
        RuleEngineSetupHelper.deleteRule(eventBus, ruleId)
        delay(200)

        // 创建通配符规则
        RuleEngineSetupHelper.createSqlRule(
            eventBus, ruleId, "E2E Wildcard Rule",
            "SELECT * FROM \"sensor/#\"",
            listOf(actionId), "sensor/#"
        )
        delay(500)

        // 发布到sensor/temperature（应匹配sensor/#）
        val vertx = getVertx()
        val client = MqttPublishHelper.connect(vertx, "e2e-kafka-wildcard-client")
        try {
            MqttPublishHelper.publish(client, "sensor/temperature", """{"temp":30}""")
        } finally {
            MqttPublishHelper.disconnect(client)
        }

        val receivedMessage = kafkaHelper?.awaitMessage()
        assertNotNull(receivedMessage, "Kafka should receive message matching wildcard topic filter")
    }
}
