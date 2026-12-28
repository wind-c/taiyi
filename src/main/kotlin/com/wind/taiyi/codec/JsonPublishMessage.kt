package com.wind.taiyi.codec

import com.wind.taiyi.storage.DurablePublication
import com.wind.taiyi.utils.MqttPropertyWrapper.getPublicationExpiryInterval
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.messages.MqttPublishMessage

/**
 * Serializable wrapper for MqttPublishMessage to enable EventBus transmission.
 * This class converts MQTT publish messages to/from JSON format for inter-service communication.
 */
data class JsonPublishMessage(
    val messageId: Int,
    val qosLevel: Int,
    val isDup: Boolean,
    val isRetain: Boolean,
    val topicName: String,
    val payload: ByteArray,
    val properties: JsonArray? = null // MQTT 5.0 properties stored as JsonArray
) {

    companion object {
        /**
         * Create JsonPublishMessage from MqttPublishMessage with proper property handling
         */
        fun from(message: MqttPublishMessage): JsonPublishMessage {
            // Handle MQTT 5.0 properties conversion
            val propertiesJson = if (message.properties() != null && message.properties().listAll().isNotEmpty()) {
                MqttPropertiesJson.toJson(message.properties())
            } else {
                null
            }

            return JsonPublishMessage(
                messageId = message.messageId(),
                qosLevel = message.qosLevel().value(),
                isDup = message.isDup(),
                isRetain = message.isRetain(),
                topicName = message.topicName(),
                payload = message.payload().bytes,
                properties = propertiesJson
            )
        }
    }

    /**
     * Constructor from JsonObject for EventBus deserialization
     */
    constructor(json: JsonObject) : this(
        messageId = json.getInteger("messageId") ?: 0,
        qosLevel = json.getInteger("qosLevel") ?: 0,
        isDup = json.getBoolean("isDup") ?: false,
        isRetain = json.getBoolean("isRetain") ?: false,
        topicName = json.getString("topicName") ?: "",
        payload = json.getBinary("payload") ?: ByteArray(0),
        properties = json.getJsonArray("properties")
    )

    /**
     * Convert to JsonObject for EventBus serialization
     */
    fun toJson(): JsonObject {
        return JsonObject()
          .put("messageId", messageId)
          .put("qosLevel", qosLevel)
          .put("isDup", isDup)
          .put("isRetain", isRetain)
          .put("topicName", topicName)
          .put("payload", payload)
          .put("properties", properties)
    }

    /**
     * Convert back to MqttPublishMessage for MQTT processing
     */
    fun toMqttPublishMessage(): MqttPublishMessage {
        val buffer = Buffer.buffer(payload)
        val mqttQos = when(qosLevel) {
            0 -> MqttQoS.AT_MOST_ONCE
            1 -> MqttQoS.AT_LEAST_ONCE
            2 -> MqttQoS.EXACTLY_ONCE
            else -> throw IllegalArgumentException("Invalid QoS level: $qosLevel")
        }

        val mqttProperties = if (properties != null) {
            MqttPropertiesJson.fromJson(properties)
        } else {
            MqttProperties.NO_PROPERTIES
        }

        return MqttPublishMessage.create(
            messageId, mqttQos, isDup, isRetain, topicName, buffer, mqttProperties
        )
    }

    /**
     * Override equals to handle ByteArray comparison properly
     */
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (javaClass != other?.javaClass) return false

        other as JsonPublishMessage

        if (messageId != other.messageId) return false
        if (qosLevel != other.qosLevel) return false
        if (isDup != other.isDup) return false
        if (isRetain != other.isRetain) return false
        if (topicName != other.topicName) return false
        if (!payload.contentEquals(other.payload)) return false
        if (properties != other.properties) return false

        return true
    }

    /**
     * Override hashCode to handle ByteArray properly
     */
    override fun hashCode(): Int {
        var result = messageId
        result = 31 * result + qosLevel
        result = 31 * result + isDup.hashCode()
        result = 31 * result + isRetain.hashCode()
        result = 31 * result + topicName.hashCode()
        result = 31 * result + payload.contentHashCode()
        result = 31 * result + (properties?.hashCode() ?: 0)
        return result
    }

}

/** Queueing, retries and recovery all consume the original publication lifetime. */
fun MqttPublishMessage.expiresAtMillis(receivedAtMillis: Long = System.currentTimeMillis()): Long? =
    properties()?.getPublicationExpiryInterval()?.let {
        Math.addExact(receivedAtMillis, Integer.toUnsignedLong(it) * 1_000L)
    }

fun DurablePublication.expiresAtMillis(): Long? {
    val expiry = publication.properties?.firstOrNull { (it as JsonObject).getInteger("id") == 2 } as? JsonObject
        ?: return null
    return Math.addExact(expiryStartedAtMillis, Integer.toUnsignedLong(expiry.getInteger("val")) * 1_000L)
}

fun DurablePublication.currentMessage(nowMillis: Long = System.currentTimeMillis()): MqttPublishMessage? {
    val serialized = publication
    val expiry = serialized.properties?.firstOrNull { (it as JsonObject).getInteger("id") == 2 } as? JsonObject
        ?: return serialized.toMqttPublishMessage()
    val interval = Integer.toUnsignedLong(expiry.getInteger("val"))
    val elapsedSeconds = (nowMillis - expiryStartedAtMillis).coerceAtLeast(0) / 1_000
    val remainingSeconds = interval - elapsedSeconds
    if (remainingSeconds <= 0) return null
    val properties = JsonArray(requireNotNull(serialized.properties).map {
        (it as JsonObject).copy().apply {
            if (getInteger("id") == 2) put("val", remainingSeconds.toInt())
        }
    })
    return serialized.copy(properties = properties).toMqttPublishMessage()
}

/** Check expiry without materializing the MQTT publish packet on hot dispatch paths. */
fun DurablePublication.isExpired(nowMillis: Long = System.currentTimeMillis()): Boolean {
    val expiry = publication.properties?.firstOrNull { (it as JsonObject).getInteger("id") == 2 } as? JsonObject
        ?: return false
    val interval = Integer.toUnsignedLong(expiry.getInteger("val"))
    val elapsedSeconds = (nowMillis - expiryStartedAtMillis).coerceAtLeast(0) / 1_000
    return interval - elapsedSeconds <= 0
}
