package com.wind.taiyi.e2e.scenarios

import com.wind.taiyi.e2e.E2eTestConfig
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
 * E2E场景：MQTT → Rule Engine → MySQL Connector → JDBC INSERT
 *
 * 验证完整数据管道：MQTT客户端发布消息 → 规则匹配 → MySQL INSERT → 数据库查询到新行
 *
 * 关键细节：Rule的SELECT字段名必须与MySQL Connector SQL中的:#命名参数完全匹配
 */
@Tag("e2e")
class MqttToMysqlE2eTest : RuleEngineE2eTestBase() {

    private val tableName = "e2e_mqtt_messages"
    private val connectorId = "e2e-mysql-events"
    private val actionId = "e2e-action-mysql-events"
    private val ruleId = "e2e-rule-mysql-events"

    private var mysqlHelper: MysqlVerificationHelper? = null

    @BeforeEach
    fun setup() {
        runBlocking {
        // 初始化MySQL连接和表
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

        // 创建完整链路：MySQL Connector → Forward Action → SQL Rule
        val eventBus = getVertx().eventBus()

        val insertSql = "INSERT INTO $tableName (clientid, topic, payload) VALUES (:#clientid, :#topic, :#payload)"

        RuleEngineSetupHelper.setupMysqlForwardPipeline(
            eventBus = eventBus,
            connectorId = connectorId,
            actionId = actionId,
            ruleId = ruleId,
            sql = insertSql,
            topicFilter = "device/data",
            script = "SELECT clientid, topic, payload FROM \"device/data\""
        )

        delay(500)
        }
    }

    @AfterEach
    fun cleanup() {
        runBlocking {
            val eventBus = getVertx().eventBus()
            RuleEngineSetupHelper.cleanupPipeline(eventBus, ruleId, actionId, connectorId)
            mysqlHelper?.close()
        }
    }

    @Test
    fun `mqtt message should be inserted into mysql table`(): Unit = runBlocking {
        // 发布MQTT消息
        val vertx = getVertx()
        val clientId = "e2e-mysql-test-client"
        val payload = """{"status":"online","device":"sensor-001"}"""

        val client = MqttPublishHelper.connect(vertx, clientId)
        try {
            MqttPublishHelper.publish(client, "device/data", payload)
        } finally {
            MqttPublishHelper.disconnect(client)
        }

        // 轮询MySQL等待数据出现
        val row = mysqlHelper?.awaitRow(
            "SELECT * FROM $tableName WHERE topic = 'device/data' ORDER BY id DESC LIMIT 1"
        )
        assertNotNull(row, "MySQL should contain a row for the MQTT message within timeout")
        assertTrue(
            row["topic"].toString() == "device/data",
            "Inserted row should have topic 'device/data'. Got: ${row["topic"]}"
        )
    }

    @Test
    fun `mqtt message to non-matching topic should not be inserted`(): Unit = runBlocking {
        // 发布到不匹配的topic
        val vertx = getVertx()
        val client = MqttPublishHelper.connect(vertx, "e2e-mysql-nomatch-client")
        try {
            MqttPublishHelper.publish(client, "other/data", """{"data":"test"}""")
        } finally {
            MqttPublishHelper.disconnect(client)
        }

        // 验证MySQL表中没有新行
        delay(2000)
        val row = mysqlHelper?.queryOne("SELECT * FROM $tableName WHERE topic = 'other/data'")
        assertTrue(
            row == null,
            "MySQL should NOT contain rows for non-matching topic"
        )
    }

    @Test
    fun `multiple mqtt messages should create multiple mysql rows`(): Unit = runBlocking {
        val vertx = getVertx()
        val client = MqttPublishHelper.connect(vertx, "e2e-mysql-multi-client")
        try {
            for (i in 1..3) {
                MqttPublishHelper.publish(client, "device/data", """{"seq":$i}""")
                delay(100)
            }
        } finally {
            MqttPublishHelper.disconnect(client)
        }

        // 等待所有行写入
        val count = mysqlHelper?.awaitRowCount(
            "SELECT COUNT(*) FROM $tableName WHERE topic = 'device/data'",
            expectedCount = 3
        )
        assertTrue(
            count != null && count >= 3,
            "MySQL should contain at least 3 rows for 3 MQTT messages. Got: $count"
        )
    }
}
