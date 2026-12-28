package com.wind.taiyi.codec

import com.wind.taiyi.storage.SessionIdentity
import com.wind.taiyi.storage.SessionOwner
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.eventbus.MessageCodec
import io.vertx.core.json.JsonObject
import io.vertx.core.json.jackson.DatabindCodec
import io.vertx.mqtt.messages.impl.MqttPublishMessageImpl
import java.io.OutputStream
import java.util.UUID

internal const val MAX_CLUSTER_FRAME_BYTES = 32 * 1024 * 1024
// Reserve room for the Vert.x clustered EventBus envelope (codec name, addresses, sender and headers).
private const val VERTX_ENVELOPE_RESERVED_BYTES = 8 * 1024
private const val MAX_BODY_BYTES = MAX_CLUSTER_FRAME_BYTES - VERTX_ENVELOPE_RESERVED_BYTES
private const val MAX_SUBSCRIBERS = 100_000
// Includes required prefixes, nullable markers, sequence, owner count and persistent target marker.
private const val FIXED_FRAME_BYTES = 53L
private const val MIN_OWNER_BYTES = 40

class TransmissiblePublishMessageCodec : MessageCodec<TransmissiblePublishMessage, TransmissiblePublishMessage> {
    override fun encodeToWire(buffer: Buffer, msg: TransmissiblePublishMessage) {
        val target = msg.targetNodeId
        val subscribers = msg.subscriberIds
        val owners = msg.subscriberOwners.orEmpty()
        val persistentTargets = msg.persistentTargets
        require((subscribers?.size ?: 0) <= MAX_SUBSCRIBERS && owners.size <= MAX_SUBSCRIBERS &&
            (persistentTargets?.size ?: 0) <= MAX_SUBSCRIBERS) {
            "Cluster publication exceeds the subscriber limit"
        }

        val mqtt = msg.message
        val qos = mqtt.qosLevel().value()
        require(qos in 0..2) { "Invalid QoS in cluster publication" }
        val payload = mqtt.payload()
        val properties = mqtt.properties()?.takeUnless { it == MqttProperties.NO_PROPERTIES }
        val propertyBytes = properties?.let(MqttPropertiesCodec::encodedSize) ?: 0L

        var size = FIXED_FRAME_BYTES + utf8Length(msg.clientId) + utf8Length(msg.nodeId) +
            utf8Length(mqtt.topicName()) + payload.length() + propertyBytes
        size += target?.let(::stringFieldBytes) ?: 0L
        size += msg.actualTopic?.let(::stringFieldBytes) ?: 0L
        size += msg.publicationId?.let(::stringFieldBytes) ?: 0L
        if (subscribers != null) size += Int.SIZE_BYTES + subscribers.sumOf(::stringFieldBytes)
        for ((clientId, owner) in owners) {
            require(clientId == owner.clientId) { "Subscriber key must match its SessionOwner" }
            size += MIN_OWNER_BYTES + utf8Length(clientId) + utf8Length(owner.sessionId) +
                utf8Length(owner.nodeId) + utf8Length(owner.connectionId)
        }
        if (msg.durablePublication != null) size += Int.SIZE_BYTES
        if (persistentTargets != null) {
            size += Int.SIZE_BYTES + persistentTargets.sumOf {
                stringFieldBytes(it.clientId) + stringFieldBytes(it.sessionId)
            }
        }
        require(size <= MAX_BODY_BYTES) { "Cluster publication exceeds the byte budget" }

        val encodedProperties = properties?.let(MqttPropertiesCodec::encode)
        val durable = msg.durablePublication?.let {
            val remaining = (MAX_BODY_BYTES - size).toInt()
            // Vert.x's JSON encoder materializes the unpadded Base64 string before writing it.
            val base64Bytes = (4L * it.publication.payload.size + 2) / 3
            require(base64Bytes <= remaining) { "Cluster publication exceeds the byte budget" }
            encodeJson(DurablePublicationJson.encode(it), remaining)
        }

        buffer.appendNullableString(target)
        buffer.appendByte(if (subscribers == null) 0 else 1)
        if (subscribers != null) {
            buffer.appendInt(subscribers.size)
            subscribers.forEach { buffer.appendWireString(it) }
        }
        buffer.appendWireString(msg.clientId)
        buffer.appendWireString(msg.nodeId)
        buffer.appendNullableString(msg.actualTopic)
        buffer.appendLong(msg.timestamp)
        buffer.appendInt(mqtt.messageId())
            .appendByte(qos.toByte())
            .appendByte(if (mqtt.isDup()) 1 else 0)
            .appendByte(if (mqtt.isRetain()) 1 else 0)
        buffer.appendWireString(mqtt.topicName())
        buffer.appendInt(payload.length()).appendBuffer(payload)
        buffer.appendInt(encodedProperties?.length() ?: 0)
        if (encodedProperties != null) buffer.appendBuffer(encodedProperties)
        buffer.appendLong(msg.sequence).appendInt(owners.size)
        for ((clientId, owner) in owners) {
            buffer.appendWireString(clientId)
            buffer.appendWireString(owner.sessionId)
            buffer.appendLong(owner.epoch)
            buffer.appendWireString(owner.nodeId)
            buffer.appendLong(owner.nodeBootId.mostSignificantBits).appendLong(owner.nodeBootId.leastSignificantBits)
            buffer.appendWireString(owner.connectionId)
        }
        buffer.appendNullableString(msg.publicationId)
        buffer.appendByte(if (durable == null) 0 else 1)
        if (durable != null) buffer.appendInt(durable.length()).appendBuffer(durable)
        buffer.appendByte(if (persistentTargets == null) 0 else 1)
        if (persistentTargets != null) {
            buffer.appendInt(persistentTargets.size)
            persistentTargets.forEach {
                buffer.appendWireString(it.clientId)
                buffer.appendWireString(it.sessionId)
            }
        }
    }

    override fun decodeFromWire(pos: Int, buffer: Buffer): TransmissiblePublishMessage {
        require(pos in 0..buffer.length() && buffer.length() <= MAX_CLUSTER_FRAME_BYTES &&
            buffer.length() - pos <= MAX_BODY_BYTES) {
            "Cluster publication exceeds the byte budget or has an invalid offset"
        }
        val reader = FrameReader(buffer, pos)
        val target = reader.nullableString()
        val subscribers = if (reader.flag()) {
            buildSet<String> {
                repeat(reader.count(Int.SIZE_BYTES)) {
                    require(add(reader.string())) { "Duplicate subscriber ID" }
                }
            }
        } else null
        val clientId = reader.string()
        val nodeId = reader.string()
        val actualTopic = reader.nullableString()
        val timestamp = reader.long()
        val messageId = reader.int()
        val qos = reader.byte().toInt()
        require(qos in 0..2) { "Invalid QoS in cluster publication" }
        val duplicate = reader.flag()
        val retain = reader.flag()
        val topic = reader.string()
        val payload = reader.buffer()
        val properties = readProperties(reader.buffer())

        // Each optional suffix was introduced at a separate wire boundary.
        val sequence = if (reader.remaining > 0) reader.long() else -1L
        val owners = if (reader.remaining > 0) {
            buildMap<String, SessionOwner> {
                repeat(reader.count(MIN_OWNER_BYTES)) {
                    val id = reader.string()
                    val sessionId = reader.string()
                    val epoch = reader.long()
                    val subscriberNodeId = reader.string()
                    val bootId = UUID(reader.long(), reader.long())
                    val connectionId = reader.string()
                    require(put(id, SessionOwner(id, sessionId, epoch, subscriberNodeId, bootId, connectionId)) == null) {
                        "Duplicate subscriber owner"
                    }
                }
            }
        } else null
        val publicationId = if (reader.remaining > 0) reader.nullableString() else null
        val durableJson = if (reader.remaining > 0) reader.nullableString() else null
        val persistentTargets = if (reader.remaining > 0) {
            if (reader.flag()) {
                val count = reader.count(2 * Int.SIZE_BYTES)
                val targets = ArrayList<SessionIdentity>(count)
                repeat(count) {
                    targets.add(SessionIdentity(reader.string(), reader.string()))
                }
                targets
            } else null
        } else null
        require(reader.remaining == 0) { "Unexpected bytes after cluster publication" }

        val mqtt = MqttPublishMessageImpl(messageId, MqttQoS.valueOf(qos), duplicate, retain, topic, payload, properties)
        return TransmissiblePublishMessage(target, subscribers, clientId, nodeId, actualTopic, timestamp,
            mqtt, sequence, owners, publicationId, durableJson?.let { DurablePublicationJson.decode(JsonObject(it)) },
            persistentTargets)
    }

    override fun transform(msg: TransmissiblePublishMessage) = msg
    override fun name() = "TransmissiblePublishMessage"
    override fun systemCodecID(): Byte = -1
}

private fun readProperties(buffer: Buffer): MqttProperties {
    if (buffer.length() == 0) return MqttProperties.NO_PROPERTIES
    require(buffer.length() >= Int.SIZE_BYTES && buffer.getInt(0) == buffer.length() - Int.SIZE_BYTES) {
        "Invalid MQTT properties section size"
    }
    val (properties, consumed) = try {
        MqttPropertiesCodec.decode(buffer, 0)
    } catch (failure: IndexOutOfBoundsException) {
        throw IllegalArgumentException("Truncated MQTT properties section", failure)
    }
    require(consumed == buffer.length()) { "Invalid MQTT properties section boundary" }
    return properties
}

private fun encodeJson(json: JsonObject, budget: Int): Buffer {
    val encoded = Buffer.buffer()
    val output = object : OutputStream() {
        override fun write(value: Int) {
            require(encoded.length() < budget) { "Cluster publication exceeds the byte budget" }
            encoded.appendByte(value.toByte())
        }

        override fun write(bytes: ByteArray, offset: Int, length: Int) {
            require(length <= budget - encoded.length()) { "Cluster publication exceeds the byte budget" }
            encoded.appendBytes(bytes, offset, length)
        }
    }
    DatabindCodec.mapper().writeValue(output, json.map)
    return encoded
}

private fun stringFieldBytes(value: String): Long = Int.SIZE_BYTES + utf8Length(value)

// Match String.getBytes(UTF_8), including its one-byte replacement for an isolated surrogate.
internal fun utf8Length(value: String): Long {
    var bytes = 0L
    var index = 0
    while (index < value.length) {
        val character = value[index++]
        bytes += when {
            character.code < 0x80 -> 1
            character.code < 0x800 -> 2
            character.isHighSurrogate() && index < value.length && value[index].isLowSurrogate() -> {
                index++
                4
            }
            character.isSurrogate() -> 1
            else -> 3
        }
    }
    return bytes
}

private fun Buffer.appendWireString(value: String) {
    val bytes = value.toByteArray(Charsets.UTF_8)
    appendInt(bytes.size).appendBytes(bytes)
}

private fun Buffer.appendNullableString(value: String?) {
    appendByte(if (value == null) 0 else 1)
    value?.let { appendWireString(it) }
}

private class FrameReader(private val buffer: Buffer, start: Int) {
    private var position = start
    val remaining: Int get() = buffer.length() - position

    fun byte(): Byte = buffer.getByte(take(1))
    fun int(): Int = buffer.getInt(take(Int.SIZE_BYTES))
    fun long(): Long = buffer.getLong(take(Long.SIZE_BYTES))

    fun flag(): Boolean {
        val marker = byte().toInt()
        require(marker in 0..1) { "Invalid cluster publication marker" }
        return marker == 1
    }

    fun nullableString(): String? = if (flag()) string() else null

    fun string(): String {
        val length = int()
        val start = take(length)
        return buffer.getString(start, position, "UTF-8")
    }

    fun buffer(): Buffer {
        val length = int()
        val start = take(length)
        return buffer.getBuffer(start, position)
    }

    fun count(minItemBytes: Int): Int {
        val count = int()
        require(count in 0..MAX_SUBSCRIBERS && count <= remaining / minItemBytes) {
            "Invalid cluster publication subscriber count"
        }
        return count
    }

    private fun take(length: Int): Int {
        require(length in 0..remaining) { "Invalid cluster publication field length" }
        val start = position
        position += length
        return start
    }
}
