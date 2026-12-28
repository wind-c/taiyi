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
import kotlin.test.assertNull

/**
 * E2E场景：规则启用/禁用控制事件处理
 *
 * 验证禁用规则后MQTT消息不再触发动作，重新启用后恢复处理
 */
@Tag("e2e")
class RuleEnableDisableE2eTest : RuleEngineE2eTestBase() {

    private val kafkaTopic = "${E2eTestConfig.KAFKA_TOPIC_PREFIX}enable_disable_test"
    private val connectorId = "e2e-enabled-connector"
    private val actionId = "e2e-enabled-action"
    private val ruleId = "e2e-enabled-rule"

    private var kafkaHelper: KafkaVerificationHelper? = null

    @BeforeEach
    fun setup() {
        runBlocking {
        val eventBus = getVertx().eventBus()

        kafkaHelper = KafkaVerificationHelper(E2eTestConfig.kafkaBrokers, kafkaTopic)

        RuleEngineSetupHelper.setupKafkaForwardPipeline(
            eventBus = eventBus,
            connectorId = connectorId,
            actionId = actionId,
            ruleId = ruleId,
            kafkaTopic = kafkaTopic,
            topicFilter = "device/status",
            script = "SELECT * FROM \"device/status\""
        )

        delay(500)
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
    fun `enabled rule should process messages then disabled rule should not then re-enabled should process again`(): Unit = runBlocking {
        val vertx = getVertx()
        val eventBus = vertx.eventBus()

        // Phase 1: 规则启用 → 消息应到达Kafka
        val client1 = MqttPublishHelper.connect(vertx, "e2e-enable-client-1")
        try {
            MqttPublishHelper.publish(client1, "device/status", """{"status":"online","phase":1}""")
        } finally {
            MqttPublishHelper.disconnect(client1)
        }

        val msg1 = kafkaHelper?.awaitMessage()
        assertNotNull(msg1, "Phase 1: Kafka should receive message when rule is enabled")

        // Phase 2: 禁用规则 → 消息不应到达Kafka
        RuleEngineSetupHelper.disableRule(eventBus, ruleId)
        delay(500)

        // 使用latest offset的消费者，避免读到Phase 1的旧消息
        val kafkaHelper2 = KafkaVerificationHelper(E2eTestConfig.kafkaBrokers, kafkaTopic, "latest")
        try {
            val client2 = MqttPublishHelper.connect(vertx, "e2e-enable-client-2")
            try {
                MqttPublishHelper.publish(client2, "device/status", """{"status":"offline","phase":2}""")
            } finally {
                MqttPublishHelper.disconnect(client2)
            }

            // 等待短时间，不应收到消息（规则已禁用）
            val msg2 = kafkaHelper2.awaitMessage(timeoutMs = 5000)
            assertNull(msg2, "Phase 2: Kafka should NOT receive message when rule is disabled. Got: $msg2")
        } finally {
            kafkaHelper2.close()
        }

        // Phase 3: 重新启用规则 → 消息应再次到达Kafka
        RuleEngineSetupHelper.enableRule(eventBus, ruleId)
        delay(500)

        // 先创建consumer（earliest offset），让它完成分区分配
        val kafkaHelper3 = KafkaVerificationHelper(E2eTestConfig.kafkaBrokers, kafkaTopic)
        try {
            // 等待consumer完成分区分配
            delay(2000)

            val client3 = MqttPublishHelper.connect(vertx, "e2e-enable-client-3")
            try {
                MqttPublishHelper.publish(client3, "device/status", """{"status":"online","phase":3}""")
            } finally {
                MqttPublishHelper.disconnect(client3)
            }

            // 用匹配条件过滤：只接受包含 Phase 3 clientid 的消息
            val msg3 = kafkaHelper3.awaitMessageMatching { record ->
                record.value().contains("e2e-enable-client-3")
            }
            assertNotNull(msg3, "Phase 3: Kafka should receive message when rule is re-enabled")
        } finally {
            kafkaHelper3.close()
        }
    }
}
