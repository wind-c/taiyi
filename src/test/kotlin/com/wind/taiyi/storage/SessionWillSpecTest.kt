package com.wind.taiyi.storage

import io.netty.handler.codec.mqtt.MqttProperties
import io.vertx.core.buffer.Buffer
import io.vertx.mqtt.MqttWill
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import com.wind.taiyi.codec.JsonPublishMessage
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject

class SessionWillSpecTest {
    @ParameterizedTest
    @ValueSource(ints = [2, 255])
    fun `will payload format indicator must be zero or one`(indicator: Int) {
        val properties = MqttProperties().apply { add(MqttProperties.IntegerProperty(0x01, indicator)) }
        assertThrows(IllegalArgumentException::class.java) {
            SessionWillSpec.from(MqttWill(true, "status/offline", Buffer.buffer(), 1, false, properties))
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["", "reply/#", "reply/+", "reply\u0000device"])
    fun `will response topic must be a valid publication topic`(responseTopic: String) {
        val properties = MqttProperties().apply { add(MqttProperties.StringProperty(0x08, responseTopic)) }
        assertThrows(IllegalArgumentException::class.java) {
            SessionWillSpec.from(MqttWill(true, "status/offline", Buffer.buffer(), 1, false, properties))
        }
    }

    @Test
    fun `normalized will rejects a property value of the wrong type`() {
        assertThrows(IllegalArgumentException::class.java) {
            SessionWillSpec(JsonPublishMessage(0, 1, false, false, "status/offline", byteArrayOf(),
                JsonArray().add(JsonObject().put("id", 0x02).put("val", "not-an-integer"))))
        }
    }

    @ParameterizedTest
    @ValueSource(longs = [-1, 4294967296])
    fun `invalid will delays cannot enter a session request`(delay: Long) {
        assertThrows(IllegalArgumentException::class.java) {
            SessionWillSpec(JsonPublishMessage(0, 1, false, false, "status/offline", byteArrayOf()), delay)
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["", "status/+", "status/#", "status\u0000offline"])
    fun `invalid will publication topics are rejected`(topic: String) {
        assertThrows(IllegalArgumentException::class.java) {
            SessionWillSpec(JsonPublishMessage(0, 1, false, false, topic, byteArrayOf()))
        }
    }

    @Test
    fun `normalized publication permits empty topic levels but rejects connection-only properties`() {
        val publication = JsonPublishMessage(0, 1, false, false, "/status/ device/", byteArrayOf())
        assertEquals(publication, SessionWillSpec(publication).publication)
        assertThrows(IllegalArgumentException::class.java) {
            SessionWillSpec(publication.copy(properties = JsonArray().add(JsonObject().put("id", 0x18).put("val", 1))))
        }
        assertTrue(publication.topicName.startsWith("/"))
    }

    @Test
    fun `normalization preserves publish properties and treats maximum will delay as finite unsigned seconds`() {
        val properties = MqttProperties().apply {
            add(MqttProperties.IntegerProperty(0x18, -1))
            add(MqttProperties.IntegerProperty(0x02, -2))
            add(MqttProperties.IntegerProperty(0x01, 1))
            add(MqttProperties.StringProperty(0x03, "application/octet-stream"))
            add(MqttProperties.StringProperty(0x08, "reply/device"))
            add(MqttProperties.BinaryProperty(0x09, byteArrayOf(0, -1)))
            add(MqttProperties.UserProperties().apply { add("key", "first"); add("key", "second") })
        }
        val payload = Buffer.buffer(byteArrayOf(0, 1, -1))
        val spec = SessionWillSpec.from(MqttWill(true, "status/offline", payload, 2, true, properties))
        // Input remains transport-owned and may be released or reused after CONNECT.
        payload.setByte(0, 9)
        properties.add(MqttProperties.StringProperty(0x03, "modified"))

        assertEquals(4294967295L, spec.delayIntervalSeconds)
        val publication = spec.publication.toMqttPublishMessage()
        assertEquals(0, publication.messageId())
        assertEquals(2, publication.qosLevel().value())
        assertEquals(true, publication.isRetain)
        assertArrayEquals(byteArrayOf(0, 1, -1), publication.payload().bytes)
        assertNull(publication.properties().getProperty(0x18))
        assertEquals(-2, publication.properties().getProperty(0x02).value(),
            "Message expiry stays an unsigned wire interval; publication starts its clock later")
        assertEquals("application/octet-stream", publication.properties().getProperty(0x03).value())
        assertEquals("reply/device", publication.properties().getProperty(0x08).value())
        assertArrayEquals(byteArrayOf(0, -1), publication.properties().getProperty(0x09).value() as ByteArray)
        val users = publication.properties().getProperty(0x26) as MqttProperties.UserProperties
        assertEquals(listOf("first", "second"), users.value().map { it.value })
    }
}
