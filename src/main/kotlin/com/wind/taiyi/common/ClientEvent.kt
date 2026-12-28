package com.wind.taiyi.common

import io.vertx.mqtt.messages.MqttPublishMessage
import io.vertx.mqtt.messages.MqttSubscribeMessage
import io.vertx.mqtt.messages.MqttUnsubscribeMessage

/**
 * Sealed class for client-specific MQTT events
 * Ensures type safety for different event types
 */
sealed class ClientEvent {
    data class Publish(
        val message: MqttPublishMessage,
        val receivedAtMillis: Long = System.currentTimeMillis()
    ) : ClientEvent()
    data class Subscribe(val message: MqttSubscribeMessage) : ClientEvent()
    data class Unsubscribe(val message: MqttUnsubscribeMessage) : ClientEvent()
    data class PubAck(val messageId: Int) : ClientEvent()
    data class PubRel(val messageId: Int) : ClientEvent()
    data class PubRec(val messageId: Int, val reasonCode: Int = 0) : ClientEvent()
    data class PubComp(val messageId: Int) : ClientEvent()
    data class OutboundAcknowledgements(val events: List<ClientEvent>) : ClientEvent()
    data class InboundPubRels(val messageIds: List<Int>) : ClientEvent()
    data class InboundQos2Publishes(val events: List<Publish>) : ClientEvent()
    data class Disconnect(val reason: String) : ClientEvent()
    object Close : ClientEvent()

    fun isOutboundAcknowledgement(): Boolean = when (this) {
        is PubAck, is PubRec, is PubComp -> true
        else -> false
    }

    // Determine if it is a core event
    fun isCore(): Boolean = when (this) {
        is Publish, is Subscribe, is Unsubscribe -> true // Core events
        else -> false
    }
}
