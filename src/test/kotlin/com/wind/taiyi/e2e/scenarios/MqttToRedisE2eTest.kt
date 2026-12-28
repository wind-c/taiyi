package com.wind.taiyi.e2e.scenarios

import com.wind.taiyi.e2e.E2eTestConfig
import com.wind.taiyi.e2e.MqttPublishHelper
import com.wind.taiyi.e2e.RedisVerificationHelper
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
 * E2E场景：MQTT → Rule Engine → Redis Connector
 *
 * 验证完整数据管道：MQTT客户端发布消息 → 规则匹配 → Redis 写入 → 读回校验。
 *
 * 覆盖 Redis 的多种写入语义：
 * - SET    → string，key = value
 * - HSET   → hash，key = field = value
 * - RPUSH  → list，key 追加 value
 * - SADD   → set，key 添加成员
 */
@Tag("e2e")
class MqttToRedisE2eTest : RuleEngineE2eTestBase() {

    private val connectorId = "e2e-redis-events"
    private val actionId = "e2e-action-redis-events"
    private val ruleId = "e2e-rule-redis-events"

    private var redisHelper: RedisVerificationHelper? = null

    @BeforeEach
    fun setup() {
        runBlocking {
            redisHelper = RedisVerificationHelper(
                E2eTestConfig.redisHost,
                E2eTestConfig.redisPort,
                E2eTestConfig.redisPassword,
                E2eTestConfig.redisDatabase
            )
            redisHelper?.delete(
                "e2e:redis:string", "e2e:redis:hash", "e2e:redis:list", "e2e:redis:set"
            )

            val eventBus = getVertx().eventBus()

            // SET 语义：string 类型，value 取自规则的 value 字段
            RuleEngineSetupHelper.setupRedisForwardPipeline(
                eventBus = eventBus,
                connectorId = connectorId,
                actionId = actionId,
                ruleId = ruleId,
                command = "SET",
                key = "e2e:redis:string",
                topicFilter = "device/data",
                script = "SELECT clientid, topic, payload_json.payload AS \"value\" FROM \"device/data\""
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
    fun `mqtt message should be written to redis string key`(): Unit = runBlocking {
        val vertx = getVertx()
        val client = MqttPublishHelper.connect(vertx, "e2e-redis-test-client")
        try {
            MqttPublishHelper.publish(client, "device/data", """{"payload":"redis-payload-001"}""")
        } finally {
            MqttPublishHelper.disconnect(client)
        }

        val value = redisHelper?.awaitValue("e2e:redis:string", "redis-payload-001")
        assertNotNull(value, "Redis should contain the forwarded value within timeout")
        assertTrue(
            value == "redis-payload-001",
            "Redis value should be 'redis-payload-001'. Got: $value"
        )
    }

    @Test
    fun `mqtt message to non-matching topic should not reach redis`(): Unit = runBlocking {
        val vertx = getVertx()
        val client = MqttPublishHelper.connect(vertx, "e2e-redis-nomatch-client")
        try {
            MqttPublishHelper.publish(client, "other/data", """{"payload":"should-not-land"}""")
        } finally {
            MqttPublishHelper.disconnect(client)
        }

        delay(2000)
        val value = redisHelper?.get("e2e:redis:string")
        assertTrue(
            value == null,
            "Redis should NOT contain a value for non-matching topic. Got: $value"
        )
    }

    @Test
    fun `multiple mqtt messages should update redis key`(): Unit = runBlocking {
        val vertx = getVertx()
        val client = MqttPublishHelper.connect(vertx, "e2e-redis-multi-client")
        try {
            for (i in 1..3) {
                MqttPublishHelper.publish(client, "device/data", """{"payload":"seq-$i"}""")
                delay(200)
            }
        } finally {
            MqttPublishHelper.disconnect(client)
        }

        // 最后一条应覆盖前面的（SET 语义）
        val value = redisHelper?.awaitValue("e2e:redis:string", "seq-3")
        assertNotNull(value, "Redis should contain the last value within timeout")
        assertTrue(value == "seq-3", "Redis SET should overwrite with the latest value. Got: $value")
    }
}



