package com.wind.taiyi.verticles.ruleengine

import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

/**
 * 惰性解析 payload_json 的行为与语义一致性测试。
 */
class MqttEventLazyPayloadTest {

    private fun publishEvent(payload: String): MqttPublishEvent =
        MqttPublishEvent(
            clientid = "client-1",
            topic = "sensor/temp",
            qos = 1,
            retain = false,
            payloadBytes = payload.toByteArray(),
            node = "node-1"
        )

    @Test
    fun `payload json is not parsed until it is accessed`() {
        val ctx = publishEvent("""{"temp":23.5,"nested":{"k":"v"}}""").toSqlContext()

        val map = ctx.map as LazyPayloadMap
        assertFalse(map.payloadParsed, "payload JSON must not be parsed eagerly")

        // 顶层字段立即可用
        assertEquals("client-1", ctx.getString("clientid"))
        assertEquals("sensor/temp", ctx.getString("topic"))
        assertEquals(1, ctx.getInteger("qos"))
        assertFalse(ctx.getBoolean("retain"))
        assertEquals("node-1", ctx.getString("node"))
        assertTrue(ctx.map is LazyPayloadMap)
        assertFalse(map.payloadParsed, "reading top level fields must not trigger the parse")

        // 访问 payload_json 时才解析
        val payloadJson = ctx.getJsonObject("payload_json")
        assertEquals(23.5, payloadJson.getDouble("temp"))
        assertEquals("v", payloadJson.getJsonObject("nested").getString("k"))
        assertTrue(map.payloadParsed, "accessing payload_json must trigger the parse")
    }

    @Test
    fun `non json payload has no payload_json entry`() {
        val ctx = publishEvent("not-a-json").toSqlContext()

        assertNull(ctx.getValue("payload_json"))
        assertNull(ctx.getJsonObject("payload_json"))
        assertFalse(ctx.map.containsKey("payload_json"))
        // 遍历全部条目时也不应出现该键（与原实现一致）
        assertFalse(ctx.encode().contains("payload_json"))
    }

    @Test
    fun `blank payload has no payload_json entry`() {
        val ctx = publishEvent("   ").toSqlContext()

        assertNull(ctx.getValue("payload_json"))
        assertFalse(ctx.encode().contains("payload_json"))
    }

    @Test
    fun `json array payload is not exposed as payload_json`() {
        // JsonObject(String) 只接受 JSON 对象，数组/标量在原实现里同样被 runCatching 吞掉
        val ctx = publishEvent("[1,2,3]").toSqlContext()
        assertNull(ctx.getValue("payload_json"))
    }

    @Test
    fun `lazy context is equivalent to the eager implementation`() {
        val payloads = listOf(
            """{"temp":23.5}""",
            """{"a":1,"b":{"c":true},"d":[1,2]}""",
            "plain text",
            "",
            "   ",
            "[1,2,3]",
            """{"broken": }""",
            "null",
            "123",
            """{"unicode":"温度"}"""
        )

        for (payload in payloads) {
            val event = publishEvent(payload)

            val eager = eagerContext(event)
            val lazy = event.toSqlContext().map

            // 键集合与取值必须完全一致
            assertEquals(
                eager.keys.sorted(),
                lazy.keys.sorted(),
                "key set diverged for payload='$payload'"
            )
            for (key in eager.keys) {
                assertEquals(
                    eager[key],
                    lazy[key],
                    "value diverged for payload='$payload' key='$key'"
                )
            }
        }
    }

    /** 改造前的实现：预先解析 payload JSON */
    private fun eagerContext(event: MqttPublishEvent): Map<String, Any?> {
        val map = LinkedHashMap<String, Any?>()
        map["clientid"] = event.clientid
        map["topic"] = event.topic
        map["qos"] = event.qos
        map["retain"] = event.retain
        map["payload"] = event.payload
        map["node"] = event.node
        map["timestamp"] = event.timestamp
        if (event.payload.isNotBlank()) {
            runCatching { JsonObject(event.payload) }.onSuccess { map["payload_json"] = it }
        }
        return map
    }
}
