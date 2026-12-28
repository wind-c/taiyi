package com.wind.taiyi.support

import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.InflightStatus
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.mqtt.messages.MqttPublishMessage
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class InMemoryInflightMessageStorageTest {
    @Test
    fun `same packet identifier remains independent by direction and client`() {
        val storage = InMemoryInflightMessageStorage()
        assertTrue(storage.saveInflightMessage("client", 7, message("outbound")))
        assertFalse(storage.hasInboundQos2Messages("client"))
        assertTrue(storage.saveInboundQos2Message("client", message("inbound")))
        assertTrue(storage.saveInboundQos2Message("other", message("other")))
        assertTrue(storage.hasInboundQos2Messages("client"))
        assertFalse(storage.hasInboundQos2Messages("absent"))

        assertEquals("outbound", storage.getInflightMessage("client", 7)?.actualTopic)
        assertEquals("inbound", storage.getInboundQos2Message("client", 7)?.actualTopic)
        assertEquals(listOf("outbound"), storage.getInflightMessagesByClient("client").map { it.actualTopic })

        storage.removeOutboundInflightMessagesByClient("client")
        assertTrue(storage.getInflightMessagesByClient("client").isEmpty())
        assertNotNull(storage.getInboundQos2Message("client", 7))
        assertTrue(storage.hasInboundQos2Messages("client"))
        storage.removeInflightMessagesByClient("client")
        assertNull(storage.getInboundQos2Message("client", 7))
        assertFalse(storage.hasInboundQos2Messages("client"))
        assertTrue(storage.hasInboundQos2Messages("other"))
        assertEquals("other", storage.getInboundQos2Message("other", 7)?.actualTopic)
    }

    @Test
    fun `saved and loaded messages are independent snapshots`() {
        val storage = InMemoryInflightMessageStorage()
        val original = message("snapshot")
        assertTrue(storage.saveInboundQos2Message("client", original))
        original.status = InflightStatus.COMPLETED
        original.message.payload().setString(0, "changed")

        val loaded = requireNotNull(storage.getInboundQos2Message("client", 7))
        assertEquals(InflightStatus.WAITING_FOR_PUBREL, loaded.status)
        assertEquals("payload", loaded.message.payload().toString())
        loaded.retryCount = 12
        loaded.message.payload().setString(0, "updated")

        val reloaded = requireNotNull(storage.getInboundQos2Message("client", 7))
        assertEquals(0, reloaded.retryCount)
        assertEquals("payload", reloaded.message.payload().toString())
    }

    @Test
    fun `concurrent client operations preserve accepted exchanges`() {
        val storage = InMemoryInflightMessageStorage()
        val executor = Executors.newFixedThreadPool(4)
        try {
            val tasks = (1..8).map { client ->
                executor.submit {
                    repeat(100) { index ->
                        val packetId = index + 1
                        val message = message("client/$client", packetId)
                        assertTrue(storage.saveInflightMessage("client-$client", packetId, message))
                        assertTrue(storage.saveInboundQos2Message("client-$client", message))
                        assertNotNull(storage.getInboundQos2Message("client-$client", packetId))
                        storage.getInflightMessagesByClient("client-$client")
                    }
                }
            }
            tasks.forEach { it.get(10, TimeUnit.SECONDS) }
            (1..8).forEach { client ->
                assertEquals(100, storage.getInflightMessagesByClient("client-$client").size)
                assertNotNull(storage.getInboundQos2Message("client-$client", 100))
            }
        } finally {
            executor.shutdownNow()
            executor.awaitTermination(10, TimeUnit.SECONDS)
        }
    }

    private fun message(topic: String, packetId: Int = 7): InflightMessage = InflightMessage(
        packetId,
        MqttPublishMessage.create(packetId, MqttQoS.EXACTLY_ONCE, false, false, topic, Buffer.buffer("payload"), MqttProperties()),
        MqttQoS.EXACTLY_ONCE,
        topic,
        status = InflightStatus.WAITING_FOR_PUBREL
    )
}
