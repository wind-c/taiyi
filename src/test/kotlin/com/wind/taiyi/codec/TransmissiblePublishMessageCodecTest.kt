package com.wind.taiyi.codec

import com.wind.taiyi.common.DurablePublishHandlerRef
import com.wind.taiyi.common.PublicationExtensions
import com.wind.taiyi.storage.DurablePublication
import com.wind.taiyi.storage.PublicationDeliveryTarget
import com.wind.taiyi.storage.PublicationSource
import com.wind.taiyi.storage.SessionIdentity
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.messages.impl.MqttPublishMessageImpl
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import com.wind.taiyi.storage.SessionOwner
import java.util.UUID

class TransmissiblePublishMessageCodecTest {

    private val codec = TransmissiblePublishMessageCodec()

    @Test
    fun `durable publication claim and frozen extensions survive the cluster wire boundary`() {
        val owner = SessionOwner("发布设备", "source-session", 9, "source-node", UUID.randomUUID(), "source-connection")
        val extensions = PublicationExtensions.freeze(
            JsonObject().put("tenant", "租户一").put("trace", JsonObject().put("attempt", 3)),
            listOf(DurablePublishHandlerRef("test-handler", 2)))
        for (source in listOf(PublicationSource.Will("will-id"), PublicationSource.Qos2(UUID.randomUUID()))) {
            val publication = DurablePublication("publication-${source.javaClass.simpleName}", owner,
                JsonPublishMessage(0, 2, false, true, "cluster/持久/test", byteArrayOf(0, 1, -1),
                    JsonArray().add(JsonObject().put("id", 2).put("val", 42))),
                1_700_000_000_001L, 3, "exact-claim", 1_700_000_000_123L,
                1_700_000_000_002L, 1_700_000_000_003L, source, extensions)
            val envelope = message(234).copy(publicationId = publication.publicationId, durablePublication = publication)
            val buffer = Buffer.buffer().appendInt(42)
            codec.encodeToWire(buffer, envelope)

            val decoded = codec.decodeFromWire(4, buffer)

            assertEquals(publication, decoded.durablePublication,
                "Remote acceptance needs the original payload, expiry clock, source and exact lease claim")
            assertEquals(publication.publicationId, decoded.publicationId)
        }
    }

    @Test
    fun `exact subscriber connection ownership survives the cluster wire boundary`() {
        val owner = SessionOwner("设备一", "session", 7, "node-a", UUID.randomUUID(), "connection-b")
        val source = message(123).copy(subscriberIds = setOf(owner.clientId),
            subscriberOwners = mapOf(owner.clientId to owner), publicationId = "will:stable-id")
        val buffer = Buffer.buffer().appendInt(42)
        codec.encodeToWire(buffer, source)
        val decoded = codec.decodeFromWire(4, buffer)
        assertEquals(source.subscriberOwners, decoded.subscriberOwners)
        assertEquals(source.subscriberIds, decoded.subscriberIds)
        assertEquals(source.publicationId, decoded.publicationId)
        assertEquals(123L, decoded.sequence)
    }

    private fun message(sequence: Long) = TransmissiblePublishMessage(
        clientId = "pub-1",
        nodeId = "node-1",
        actualTopic = "cluster/mix/test",
        timestamp = 1_700_000_000_000L,
        message = MqttPublishMessageImpl(
            -1,
            MqttQoS.AT_MOST_ONCE,
            false,
            false,
            "cluster/mix/test",
            Buffer.buffer("q0"),
            MqttProperties.NO_PROPERTIES
        ),
        sequence = sequence
    )

    @Test
    fun `sequence survives the cluster wire round trip`() {
        val buffer = Buffer.buffer()
        codec.encodeToWire(buffer, message(12345L))

        val decoded = codec.decodeFromWire(0, buffer)

        assertEquals(12345L, decoded.sequence, "序号必须在跨节点传输后保持")
        assertEquals("pub-1", decoded.clientId)
        assertEquals("cluster/mix/test", decoded.actualTopic)
    }

    @Test
    fun `frame budget includes the envelope header and preserves the destination prefix`() {
        val source = message(1L)
        val payload = Buffer.buffer(ByteArray(32 * 1024 * 1024))
        val oversized = source.copy(message = MqttPublishMessageImpl(
            -1, MqttQoS.AT_MOST_ONCE, false, false, requireNotNull(source.actualTopic),
            payload, MqttProperties.NO_PROPERTIES
        ))
        val prefix = Buffer.buffer().appendInt(42)
        val destination = prefix.copy()

        assertThrows(IllegalArgumentException::class.java) { codec.encodeToWire(destination, oversized) }
        assertEquals(prefix, destination)
    }

    @Test
    fun `decode rejects an outer frame over the total cluster frame budget`() {
        val oversizedOuter = Buffer.buffer(ByteArray(MAX_CLUSTER_FRAME_BYTES + 1))
        val failure = assertThrows(IllegalArgumentException::class.java) {
            codec.decodeFromWire(0, oversizedOuter)
        }
        assertTrue(failure.message.orEmpty().contains("byte budget"), failure.message)
    }

    @Test
    fun `subscriber count accepts the limit and rejects one additional subscriber`() {
        val subscriberIds = (1..100_000).mapTo(linkedSetOf()) { "subscriber-$it" }
        val source = message(1L).copy(subscriberIds = subscriberIds)
        val encoded = Buffer.buffer()

        codec.encodeToWire(encoded, source)
        assertEquals(subscriberIds, codec.decodeFromWire(0, encoded).subscriberIds)

        val prefix = Buffer.buffer().appendInt(42)
        val destination = prefix.copy()
        val oversized = source.copy(subscriberIds = subscriberIds + "subscriber-100001")
        assertThrows(IllegalArgumentException::class.java) { codec.encodeToWire(destination, oversized) }
        assertEquals(prefix, destination)
    }

    @Test
    fun `wire decode consumes the full frame at a nonzero offset`() {
        val source = message(1L).copy(publicationId = "publication-id")
        val encoded = Buffer.buffer().appendInt(42)
        codec.encodeToWire(encoded, source)

        assertEquals(source.publicationId, codec.decodeFromWire(4, encoded).publicationId)
        // Remove both nullable suffix markers and the final byte of the encoded publication identity.
        val truncated = encoded.getBuffer(0, encoded.length() - 3)
        assertThrows(IllegalArgumentException::class.java) { codec.decodeFromWire(4, truncated) }

        val trailing = encoded.copy().appendByte(0)
        assertThrows(IllegalArgumentException::class.java) { codec.decodeFromWire(4, trailing) }
    }

    @Test
    fun `persistent target identities survive the cluster wire boundary`() {
        val targets = listOf(
            SessionIdentity("离线设备", "persistent-session-a"),
            SessionIdentity("device-b", "persistent-session-b")
        )
        val source = message(17L).copy(publicationId = "durable-publication", persistentTargets = targets)
        val buffer = Buffer.buffer().appendInt(42)

        codec.encodeToWire(buffer, source)
        val decoded = codec.decodeFromWire(4, buffer)

        assertEquals(targets, decoded.persistentTargets)
        assertEquals(source.publicationId, decoded.publicationId)
    }

    @Test
    fun `absent persistent target suffix keeps legacy decoding and rejects malformed counts`() {
        assertNull(codec.decodeFromWire(0, legacyPayload().appendLong(999L).appendInt(0).appendByte(0)).persistentTargets)

        val base = legacyPayload().appendLong(999L).appendInt(0).appendByte(0).appendByte(0).appendByte(1)
        assertThrows(IllegalArgumentException::class.java) {
            codec.decodeFromWire(0, base.copy().appendByte(2))
        }
        assertThrows(IllegalArgumentException::class.java) {
            codec.decodeFromWire(0, base.copy().appendInt(-1))
        }
        val truncatedIdentity = base.copy().appendInt(1).appendInt(2).appendString("a")
        assertThrows(IllegalArgumentException::class.java) {
            codec.decodeFromWire(0, truncatedIdentity)
        }
        val trailing = base.copy().appendInt(0).appendByte(0)
        assertThrows(IllegalArgumentException::class.java) {
            codec.decodeFromWire(0, trailing)
        }
    }

    @Test
    fun `MQTT properties and following envelope fields keep independent lengths`() {
        val contentType = MqttProperties.MqttPropertyType.CONTENT_TYPE.value()
        val properties = MqttProperties().apply {
            add(MqttProperties.StringProperty(contentType, "消息📦"))
        }
        val source = message(42L).copy(message = MqttPublishMessageImpl(
            7, MqttQoS.AT_LEAST_ONCE, false, false, "cluster/mix/test",
            Buffer.buffer("payload"), properties
        ))
        val encoded = Buffer.buffer().appendInt(5)

        codec.encodeToWire(encoded, source)
        val decoded = codec.decodeFromWire(4, encoded)

        assertEquals("消息📦", decoded.message.properties().getProperty(contentType).value())
        assertEquals("payload", decoded.message.payload().toString())
        assertEquals(42L, decoded.sequence)
    }

    @Test
    fun `legacy payload without sequence decodes as minus one`() {
        val decoded = codec.decodeFromWire(0, legacyPayload())

        assertEquals(-1L, decoded.sequence, "缺失序号时应退回旧 key 逻辑")
        assertEquals("pub-1", decoded.clientId)
        assertEquals("q0", decoded.message.payload().toString())
        assertNull(decoded.subscriberOwners)
        assertNull(decoded.publicationId)
    }

    @Test
    fun `legacy payload with sequence and no owner extension keeps its sequence`() {
        val decoded = codec.decodeFromWire(0, legacyPayload().appendLong(999L))

        assertEquals(999L, decoded.sequence)
        assertNull(decoded.subscriberOwners)
        assertNull(decoded.publicationId)
    }

    @Test
    fun `owner extension without publication identity remains readable`() {
        val decoded = codec.decodeFromWire(0, legacyPayload().appendLong(999L).appendInt(0))

        assertEquals(999L, decoded.sequence)
        assertEquals(emptyMap<String, SessionOwner>(), decoded.subscriberOwners)
        assertNull(decoded.publicationId)
    }

    @Test
    fun `publication identity without durable claim suffix remains readable`() {
        val publicationId = "qos2:legacy-publication"
        val encoded = legacyPayload().appendLong(999L).appendInt(0).appendByte(1)
            .appendInt(publicationId.toByteArray(Charsets.UTF_8).size).appendString(publicationId)

        val decoded = codec.decodeFromWire(0, encoded)

        assertEquals(publicationId, decoded.publicationId)
        assertNull(decoded.durablePublication)
    }

    @Test
    fun `durable claim suffix rejects invalid markers and truncated lengths`() {
        val prefix = legacyPayload().appendLong(999L).appendInt(0).appendByte(0)
        assertThrows(IllegalArgumentException::class.java) {
            codec.decodeFromWire(0, prefix.copy().appendByte(2))
        }
        assertThrows(IllegalArgumentException::class.java) {
            codec.decodeFromWire(0, prefix.copy().appendByte(1).appendByte(0))
        }
        for (length in listOf(-1, 5)) {
            val invalid = prefix.copy().appendByte(1).appendInt(length)
            assertThrows(IllegalArgumentException::class.java) { codec.decodeFromWire(0, invalid) }
        }
    }

    @Test
    fun `target routing JSON preserves the frozen identity and subscription options`() {
        val target = PublicationDeliveryTarget("订阅设备", "persistent-session", 2, true, listOf(1, 268435455))

        val decoded = DurablePublicationJson.decodeTarget(JsonObject(DurablePublicationJson.encodeTarget(target).encode()))

        assertEquals(target, decoded)
        for (identifier in listOf(0, 268435456, "1")) {
            val invalid = DurablePublicationJson.encodeTarget(target).put("subscriptionIdentifiers", JsonArray().add(identifier))
            assertThrows(IllegalArgumentException::class.java) { DurablePublicationJson.decodeTarget(invalid) }
        }
    }

    @Test
    fun `invalid publication identity marker is rejected`() {
        val invalid = legacyPayload().appendLong(999L).appendInt(0).appendByte(2)

        assertThrows(IllegalArgumentException::class.java) { codec.decodeFromWire(0, invalid) }
    }

    @Test
    fun `publication identity cannot declare a negative or truncated length`() {
        for (length in listOf(-1, 5)) {
            val invalid = legacyPayload().appendLong(999L).appendInt(0).appendByte(1).appendInt(length)
            assertThrows(IllegalArgumentException::class.java) { codec.decodeFromWire(0, invalid) }
        }
    }

    /** The original wire layout, constructed independently of the current encoder. */
    private fun legacyPayload(): Buffer = Buffer.buffer().apply {
        appendByte(0) // targetNodeId absent
        appendByte(0) // subscriberIds absent
        appendInt(5).appendString("pub-1")
        appendInt(6).appendString("node-1")
        appendByte(1).appendInt(16).appendString("cluster/mix/test")
        appendLong(1_700_000_000_000L)
        appendInt(-1).appendByte(0).appendByte(0).appendByte(0)
        appendInt(16).appendString("cluster/mix/test")
        appendInt(2).appendString("q0")
        appendInt(0) // MQTT properties absent
    }
}
