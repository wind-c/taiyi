package com.wind.taiyi.utils

import com.wind.taiyi.codec.JsonPublishMessage
import io.vertx.core.buffer.Buffer
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.MqttWill
import io.vertx.mqtt.messages.MqttPublishMessage
import java.util.concurrent.atomic.AtomicInteger

/**
 * Utility class for building MQTT messages
 */
object MqttMessageBuilder {

    // Message ID generator
    private val messageIdGenerator = AtomicInteger(1)

    fun createPublishMessage(id: Int, topic: String, payload: ByteArray, qos: Int, retain: Boolean): MqttPublishMessage {
        return MqttPublishMessage.create(
            id,
            MqttQoS.valueOf(qos),
            false,
            retain,
            topic,
            Buffer.buffer(payload))
    }

    fun willMessageToPublishMessage(will: MqttWill): MqttPublishMessage {
        return MqttPublishMessage.create(
            generateMessageId(),
            MqttQoS.valueOf(will.willQos),
            false,
            will.isWillRetain,
            will.willTopic,
            will.willMessage,
             will.willProperties
        )
    }

    fun publishMessageToJsonObject(clientId: String, actualTopic: String, message: MqttPublishMessage): JsonObject {
        return  JsonObject(
            mapOf(
                "topic" to actualTopic,
                "payload" to message.payload(),
                "qos" to message.qosLevel(),
                "retain" to message.isRetain,
                "publisherId" to clientId
            )
        )
    }

    fun publishMessageToJsonObject(message: MqttPublishMessage): JsonObject {
        return JsonPublishMessage.from(message).toJson()
    }

    fun jsonObjectToPublishMessage(jsonObject: JsonObject): MqttPublishMessage {
        return JsonPublishMessage(jsonObject).toMqttPublishMessage()
    }

    /**
     * Generate message ID
     */
    fun generateMessageId(): Int {
        return messageIdGenerator.getAndIncrement().let { id ->
          if (id > 65535) {
              messageIdGenerator.set(1)
              1
          } else {
              id
          }
        }
    }
}
