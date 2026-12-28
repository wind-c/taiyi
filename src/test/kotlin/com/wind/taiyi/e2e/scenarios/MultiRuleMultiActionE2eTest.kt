package com.wind.taiyi.e2e.scenarios

import com.wind.taiyi.e2e.E2eTestConfig
import com.wind.taiyi.e2e.KafkaVerificationHelper
import com.wind.taiyi.e2e.MqttPublishHelper
import com.wind.taiyi.e2e.MysqlVerificationHelper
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
 * E2E场景：多规则匹配 + 多动作执行
 *
 * 验证：
 * - 多个规则匹配同一topic，各自独立执行动作
 * - 单个规则包含多个动作，全部执行
 * - WHERE条件过滤正确
 */
@Tag("e2e")
class MultiRuleMultiActionE2eTest : RuleEngineE2eTestBase() {

    private val kafkaTopic1 = "${E2eTestConfig.KAFKA_TOPIC_PREFIX}all_sensors"
    private val kafkaTopic2 = "${E2eTestConfig.KAFKA_TOPIC_PREFIX}temp_alerts"
    private val tableName = "e2e_multi_rule_events"

    private val kafka1ConnectorId = "e2e-multi-kafka1"
    private val kafka2ConnectorId = "e2e-multi-kafka2"
    private val mysqlConnectorId = "e2e-multi-mysql"
    private val kafka1ActionId = "e2e-multi-action-kafka1"
    private val kafka2ActionId = "e2e-multi-action-kafka2"
    private val mysqlActionId = "e2e-multi-action-mysql"
    private val ruleAId = "e2e-multi-rule-a"  // sensor/# → Kafka1
    private val ruleBId = "e2e-multi-rule-b"  // sensor/temperature WHERE temp>20 → Kafka2 + MySQL

    private var kafkaHelper1: KafkaVerificationHelper? = null
    private var kafkaHelper2: KafkaVerificationHelper? = null
    private var mysqlHelper: MysqlVerificationHelper? = null

    @BeforeEach
    fun setup() {
        runBlocking {
        val eventBus = getVertx().eventBus()

        // 初始化Kafka消费者
        kafkaHelper1 = KafkaVerificationHelper(E2eTestConfig.kafkaBrokers, kafkaTopic1)
        kafkaHelper2 = KafkaVerificationHelper(E2eTestConfig.kafkaBrokers, kafkaTopic2)

        // 初始化MySQL
        mysqlHelper = MysqlVerificationHelper(
            E2eTestConfig.mysqlUrl,
            E2eTestConfig.mysqlUsername,
            E2eTestConfig.mysqlPassword
        )
        mysqlHelper?.ensureTable(tableName, """
            id INT AUTO_INCREMENT PRIMARY KEY,
            clientid VARCHAR(128),
            topic VARCHAR(256),
            payload TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        """.trimIndent())
        mysqlHelper?.truncateTable(tableName)

        // 创建Connector
        RuleEngineSetupHelper.createKafkaProducerConnector(
            eventBus, kafka1ConnectorId,
            E2eTestConfig.kafkaBrokers, kafkaTopic1, "multiKafka1Props"
        )
        RuleEngineSetupHelper.createKafkaProducerConnector(
            eventBus, kafka2ConnectorId,
            E2eTestConfig.kafkaBrokers, kafkaTopic2, "multiKafka2Props"
        )
        val insertSql = "INSERT INTO $tableName (clientid, topic, payload) VALUES (:#clientid, :#topic, :#payload)"
        RuleEngineSetupHelper.createMysqlConnector(
            eventBus, mysqlConnectorId,
            E2eTestConfig.mysqlUrl, "multiMysqlDs", insertSql,
            E2eTestConfig.mysqlUsername, E2eTestConfig.mysqlPassword
        )

        // 创建Action
        RuleEngineSetupHelper.createForwardAction(eventBus, kafka1ActionId, "Kafka1 Forward", kafka1ConnectorId)
        RuleEngineSetupHelper.createForwardAction(eventBus, kafka2ActionId, "Kafka2 Forward", kafka2ConnectorId)
        RuleEngineSetupHelper.createForwardAction(eventBus, mysqlActionId, "MySQL Forward", mysqlConnectorId)

        // Rule A: sensor/# → Kafka1（匹配所有sensor消息）
        RuleEngineSetupHelper.createSqlRule(
            eventBus, ruleAId, "All Sensors Rule",
            "SELECT * FROM \"sensor/#\"", listOf(kafka1ActionId), "sensor/#"
        )

        // Rule B: sensor/temperature WHERE temp>20 → Kafka2 + MySQL
        RuleEngineSetupHelper.createSqlRule(
            eventBus, ruleBId, "Temperature Alert Rule",
            "SELECT clientid, topic, payload FROM \"sensor/temperature\" WHERE payload_json.temp > 20",
            listOf(kafka2ActionId, mysqlActionId), "sensor/temperature"
        )

        delay(500)
        }
    }

    @AfterEach
    fun cleanup() {
        runBlocking {
            val eventBus = getVertx().eventBus()
            // 反向清理：Rule → Action → Connector
            RuleEngineSetupHelper.deleteRule(eventBus, ruleAId)
            RuleEngineSetupHelper.deleteRule(eventBus, ruleBId)
            RuleEngineSetupHelper.deleteAction(eventBus, kafka1ActionId)
            RuleEngineSetupHelper.deleteAction(eventBus, kafka2ActionId)
            RuleEngineSetupHelper.deleteAction(eventBus, mysqlActionId)
            RuleEngineSetupHelper.deleteConnector(eventBus, kafka1ConnectorId)
            RuleEngineSetupHelper.deleteConnector(eventBus, kafka2ConnectorId)
            RuleEngineSetupHelper.deleteConnector(eventBus, mysqlConnectorId)

            kafkaHelper1?.close()
            kafkaHelper2?.close()
            mysqlHelper?.close()
        }
    }

    @Test
    fun `message to sensor humidity should only match rule A`(): Unit = runBlocking {
        val vertx = getVertx()

        val client = MqttPublishHelper.connect(vertx, "e2e-multi-humidity")
        try {
            MqttPublishHelper.publish(client, "sensor/humidity", """{"humidity":65}""")
        } finally {
            MqttPublishHelper.disconnect(client)
        }

        // Kafka1应收到（Rule A匹配）
        val msg1 = kafkaHelper1?.awaitMessage(timeoutMs = 10000)
        assertNotNull(msg1, "Kafka1 should receive message from Rule A (sensor/# match)")

        // Kafka2不应收到（Rule B不匹配sensor/humidity）
        val msg2 = kafkaHelper2?.awaitMessage(timeoutMs = 3000)
        // msg2可能为null或者不是当前测试的消息
        if (msg2 != null) {
            assertTrue(
                !msg2.contains("humidity"),
                "Kafka2 should NOT receive humidity data (Rule B doesn't match). Got: $msg2"
            )
        }
    }

    @Test
    fun `high temperature should match both rules and trigger all actions`(): Unit = runBlocking {
        val vertx = getVertx()

        val client = MqttPublishHelper.connect(vertx, "e2e-multi-temp-high")
        try {
            MqttPublishHelper.publish(client, "sensor/temperature", """{"temp":25}""")
        } finally {
            MqttPublishHelper.disconnect(client)
        }

        // Kafka1应收到（Rule A: sensor/# 匹配）
        val msg1 = kafkaHelper1?.awaitMessage(timeoutMs = 10000)
        assertNotNull(msg1, "Kafka1 should receive message from Rule A")

        // Kafka2应收到（Rule B: temp=25 > 20 匹配）
        val msg2 = kafkaHelper2?.awaitMessage(timeoutMs = 10000)
        assertNotNull(msg2, "Kafka2 should receive message from Rule B (temp > 20)")

        // MySQL应收到（Rule B: temp=25 > 20 匹配，触发MySQL Action）
        val row = mysqlHelper?.awaitRow(
            "SELECT * FROM $tableName WHERE topic = 'sensor/temperature' LIMIT 1",
            timeoutMs = 10000
        )
        assertNotNull(row, "MySQL should receive data from Rule B action")
    }

    @Test
    fun `low temperature should only match rule A not rule B`(): Unit = runBlocking {
        val vertx = getVertx()

        // 使用新的Kafka消费者避免读到之前的消息
        val kafka1 = KafkaVerificationHelper(E2eTestConfig.kafkaBrokers, kafkaTopic1)
        val kafka2 = KafkaVerificationHelper(E2eTestConfig.kafkaBrokers, kafkaTopic2)

        try {
            val client = MqttPublishHelper.connect(vertx, "e2e-multi-temp-low")
            try {
                MqttPublishHelper.publish(client, "sensor/temperature", """{"temp":15}""")
            } finally {
                MqttPublishHelper.disconnect(client)
            }

            // Kafka1应收到（Rule A匹配）
            val msg1 = kafka1.awaitMessage(timeoutMs = 10000)
            assertNotNull(msg1, "Kafka1 should receive message from Rule A")

            // Kafka2不应收到（Rule B: temp=15 不大于 20，WHERE条件不匹配）
            val msg2 = kafka2.awaitMessage(timeoutMs = 3000)
            if (msg2 != null) {
                // 可能收到旧消息，验证不包含当前测试的payload
                assertTrue(
                    !msg2.contains("\"temp\":15") && !msg2.contains("\"temp\": 15"),
                    "Kafka2 should NOT receive low temperature data (Rule B WHERE not matched). Got: $msg2"
                )
            }
        } finally {
            kafka1.close()
            kafka2.close()
        }
    }
}
