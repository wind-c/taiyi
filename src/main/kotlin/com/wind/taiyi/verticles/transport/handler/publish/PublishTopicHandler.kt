package com.wind.taiyi.verticles.transport.handler.publish

import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.utils.TopicMatcher
import io.vertx.mqtt.messages.MqttPublishMessage
import io.vertx.mqtt.messages.codes.MqttPubAckReasonCode

/** Validate the topic name after the MQTT transport resolves any connection alias. */
internal class PublishTopicHandler : StepHandler<MqttPublishMessage>() {
    override suspend fun handle(context: ChainContext<MqttPublishMessage>, next: suspend () -> Unit) {
        val topic = context.message.topicName()
        if (topic.isNullOrEmpty() || !TopicMatcher.isValidTopicName(topic)) {
            rejectPublish(context, MqttPubAckReasonCode.TOPIC_NAME_INVALID)
            warn(requireNotNull(context.client).clientId, "Invalid topic in message: ${context.message.messageId()}")
            return
        }
        context.setAttribute("actualTopic", topic)
        next()
    }
}
