package com.wind.taiyi.e2e.scenarios

import com.wind.taiyi.e2e.E2eTestConfig
import com.wind.taiyi.e2e.MqttPublishHelper
import com.wind.taiyi.e2e.PostgresVerificationHelper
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
 * E2E场景：MQTT → Rule Engine → PostgreSQL Connector → JDBC INSERT
 *
 * 验证完整数据管道：MQTT客户端发布消息 → 规则匹配 → PostgreSQL INSERT → 查询到新行。
 *
 * 关键细节：Rule 的 SELECT 字段名必须与 PostgreSQL Connector SQL 中的 :#命名参数匹配。
 */
@Tag("e2e")
class MqttToPostgresE2eTest : RuleEngineE2eTestBase() {

    private val tableName = "e2e_pg_messages"
    private val connectorId = "e2e-postgres-events"
    private val actionId = "e2e-action-postgres-events"
    private val ruleId = "e2e-rule-postgres-events"

    private var pgHelper: PostgresVerificationHelper? = null

    @BeforeEach
    fun setup() {
        runBlocking {
            pgHelper = PostgresVerificationHelper(
                E2eTestConfig.postgresUrl,
                E2eTestConfig.postgresUsername,
                E2eTestConfig.postgresPassword
            )
            pgHelper?.ensureTable(
                tableName,
                """
                id SERIAL PRIMARY KEY,
                clientid VARCHAR(128),
                topic VARCHAR(256),
                payload TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                """.trimIndent()
            )
            pgHelper?.truncateTable(tableName)

            val eventBus = getVertx().eventBus()

            val insertSql =
                "INSERT INTO $tableName (clientid, topic, payload) VALUES (:#clientid, :#topic, :#payload)"

            RuleEngineSetupHelper.setupPostgresForwardPipeline(
                eventBus = eventBus,
                connectorId = connectorId,
                actionId = actionId,
                ruleId = ruleId,
                sql = insertSql,
                topicFilter = "device/data",
                script = "SELECT clientid, topic, payload FROM \"device/data\""
            )

            delay(1000) // 等待规则编译和注册完成
        }
    }

    @AfterEach
    fun cleanup() {
        runBlocking {
            val eventBus = getVertx().eventBus()
            RuleEngineSetupHelper.cleanupPipeline(eventBus, ruleId, actionId, connectorId)
        }
    }

    @Test
    fun `mqtt message should be inserted into postgres table`(): Unit = runBlocking {
        val vertx = getVertx()
        val client = MqttPublishHelper.connect(vertx, "e2e-pg-test-client")
        try {
            MqttPublishHelper.publish(
                client, "device/data",
                """{"status":"online","device":"sensor-pg-001"}"""
            )
        } finally {
            MqttPublishHelper.disconnect(client)
        }

        val row = pgHelper?.awaitRow(
            "SELECT * FROM $tableName WHERE topic = 'device/data' ORDER BY id DESC LIMIT 1"
        )
        assertNotNull(row, "PostgreSQL should contain a row for the MQTT message within timeout")
        assertTrue(
            row["topic"].toString() == "device/data",
            "Inserted row should have topic 'device/data'. Got: ${row["topic"]}"
        )
        assertTrue(
            row["clientid"].toString() == "e2e-pg-test-client",
            "Inserted row should carry the publisher clientId. Got: ${row["clientid"]}"
        )
    }

    @Test
    fun `mqtt message to non-matching topic should not be inserted`(): Unit = runBlocking {
        val vertx = getVertx()
        val client = MqttPublishHelper.connect(vertx, "e2e-pg-nomatch-client")
        try {
            MqttPublishHelper.publish(client, "other/data", """{"data":"test"}""")
        } finally {
            MqttPublishHelper.disconnect(client)
        }

        delay(2000)
        val row = pgHelper?.queryOne("SELECT * FROM $tableName WHERE topic = 'other/data'")
        assertTrue(
            row == null,
            "PostgreSQL should NOT contain rows for non-matching topic"
        )
    }

    @Test
    fun `multiple mqtt messages should create multiple postgres rows`(): Unit = runBlocking {
        val vertx = getVertx()
        val client = MqttPublishHelper.connect(vertx, "e2e-pg-multi-client")
        try {
            for (i in 1..3) {
                MqttPublishHelper.publish(client, "device/data", """{"seq":$i}""")
                delay(200)
            }
        } finally {
            MqttPublishHelper.disconnect(client)
        }

        val count = pgHelper?.awaitRowCount(
            "SELECT COUNT(*) FROM $tableName WHERE topic = 'device/data'",
            expectedCount = 3
        )
        assertTrue(
            count != null && count >= 3,
            "PostgreSQL should contain at least 3 rows for 3 MQTT messages. Got: $count"
        )
    }
}
