package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.common.EventBusAddress
import io.vertx.core.Vertx
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.json.JsonObject
import io.vertx.junit5.VertxExtension
import io.vertx.junit5.VertxTestContext
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith

/**
 * MQTT 事件桥接测试
 *
 * 验证：MQTT 事件能正确序列化为 JsonObject 并发送到规则引擎 EventBus 地址
 */
@ExtendWith(VertxExtension::class)
class MqttEventBridgeTest {

    @Test
    fun `test EventBusAddress contains rule engine constant`() {
        assertEquals("rule.engine.event", EventBusAddress.RULE_ENGINE_EVENT)
    }

    @Test
    fun `test MqttPublishEvent serializes to valid EventBus JsonObject`(vertx: Vertx, testContext: VertxTestContext) {
        val event = MqttPublishEvent(
            clientid = "device-001",
            topic = "sensor/temperature",
            qos = 1,
            retain = false,
            payloadBytes = """{"temp":25.5}""".toByteArray(),
            node = "node-1",
            timestamp = 1700000000000L
        )

        // 序列化为 EventBus 消息
        val json = JsonObject()
            .put("eventType", event.eventType)
            .put("clientid", event.clientid)
            .put("topic", event.topic)
            .put("qos", event.qos)
            .put("retain", event.retain)
            .put("payload", event.payloadBytes)
            .put("node", event.node)
            .put("timestamp", event.timestamp)

        assertEquals("message.publish", json.getString("eventType"))
        assertEquals("device-001", json.getString("clientid"))
        assertEquals("sensor/temperature", json.getString("topic"))
        assertEquals(1, json.getInteger("qos"))
        assertFalse(json.getBoolean("retain"))
        assertArrayEquals(event.payloadBytes, json.getBinary("payload"))
        assertEquals("""{"temp":25.5}""", String(json.getBinary("payload"), Charsets.UTF_8))
        assertEquals("node-1", json.getString("node"))
        assertEquals(1700000000000L, json.getLong("timestamp"))

        testContext.completeNow()
    }

    @Test
    fun `test binary payload survives JsonObject encode round-trip`() {
        val payload = byteArrayOf(0x00, 0x01, 0x02, 0x7F, 0x80.toByte(), 0xFF.toByte())
        val json = JsonObject().put("payload", payload)

        assertArrayEquals(payload, json.getBinary("payload"))
        assertArrayEquals(payload, JsonObject(json.encode()).getBinary("payload"))
    }

    @Test
    fun `test binary payload round-trip through local request`(vertx: Vertx, testContext: VertxTestContext) {
        val payload = byteArrayOf(0x00, 0x01, 0x02, 0x7F, 0x80.toByte(), 0xFF.toByte())

        vertx.eventBus().consumer<JsonObject>(EventBusAddress.RULE_ENGINE_EVENT) { message ->
            testContext.verify {
                assertArrayEquals(payload, message.body().getBinary("payload"))
            }
            message.reply("processed")
        }

        vertx.eventBus().request<Any>(
            EventBusAddress.RULE_ENGINE_EVENT,
            JsonObject()
                .put("eventType", "message.publish")
                .put("payload", payload),
            DeliveryOptions().setLocalOnly(true)
        ).onSuccess { testContext.completeNow() }
            .onFailure { testContext.failNow(it) }
    }

    @Test
    fun `test MqttConnectedEvent serializes to valid EventBus JsonObject`(testContext: VertxTestContext) {
        val event = MqttConnectedEvent(
            clientid = "device-002",
            node = "node-1",
            timestamp = 1700000000000L
        )

        val json = JsonObject()
            .put("eventType", event.eventType)
            .put("clientid", event.clientid)
            .put("node", event.node)
            .put("timestamp", event.timestamp)

        assertEquals("client.connected", json.getString("eventType"))
        assertEquals("device-002", json.getString("clientid"))

        testContext.completeNow()
    }

    @Test
    fun `test MqttPublishEvent round-trip through EventBus`(vertx: Vertx, testContext: VertxTestContext) {
        // 注册消费者验证接收
        vertx.eventBus().consumer<JsonObject>(EventBusAddress.RULE_ENGINE_EVENT) { message ->
            val body = message.body()
            testContext.verify {
                assertEquals("message.publish", body.getString("eventType"))
                assertEquals("device-001", body.getString("clientid"))
                assertEquals("sensor/temp", body.getString("topic"))
                assertEquals(1, body.getInteger("qos"))
            }
            testContext.completeNow()
        }

        // 发送事件
        val json = JsonObject()
            .put("eventType", "message.publish")
            .put("clientid", "device-001")
            .put("topic", "sensor/temp")
            .put("qos", 1)
            .put("retain", false)
            .put("payload", """{"temp":30}""")
            .put("node", "node-1")
            .put("timestamp", System.currentTimeMillis())

        vertx.eventBus().publish(EventBusAddress.RULE_ENGINE_EVENT, json)
    }
}
