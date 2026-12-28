package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.Application
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

class MqttEventDeserializationTest {

    @BeforeEach
    fun setUp() {
        Application.nodeId = "test-node"
    }

    @Test
    fun `binary payload is preserved during rule engine deserialization`() {
        val payload = byteArrayOf(0x00, 0x01, 0x02, 0x7F, 0x80.toByte(), 0xFF.toByte())
        val json = JsonObject()
            .put("eventType", "message.publish")
            .put("clientid", "client-1")
            .put("topic", "sensor/raw")
            .put("qos", 0)
            .put("retain", false)
            .put("payload", payload)
            .put("node", "node-1")
            .put("timestamp", 1700000000000L)

        val event = RuleEngineVerticle().deserializeMqttEvent(json) as MqttPublishEvent

        assertArrayEquals(payload, event.payloadBytes)
    }

    @Test
    fun `legacy string payload is still accepted`() {
        val json = JsonObject()
            .put("eventType", "message.publish")
            .put("clientid", "client-1")
            .put("topic", "sensor/temp")
            .put("qos", 1)
            .put("retain", false)
            .put("payload", """{"temperature":25}""")
            .put("node", "node-1")
            .put("timestamp", 1700000000000L)

        val event = RuleEngineVerticle().deserializeMqttEvent(json) as MqttPublishEvent

        assertArrayEquals("""{"temperature":25}""".toByteArray(), event.payloadBytes)
    }
}
