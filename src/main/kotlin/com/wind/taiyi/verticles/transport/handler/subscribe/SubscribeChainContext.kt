package com.wind.taiyi.verticles.transport.handler.subscribe

import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.utils.MqttPropertyWrapper
import com.wind.taiyi.utils.MqttPropertyWrapper.setSingleStringProp
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.mqtt.MqttTopicSubscription
import io.vertx.mqtt.messages.MqttSubscribeMessage
import io.vertx.mqtt.messages.codes.MqttSubAckReasonCode

/**
 * 订阅消息处理上下文（扩展：存储Auth结果和合法订阅项）
 */
class SubscribeChainContext(
    client: MqttClient,
    message: MqttSubscribeMessage
) : ChainContext<MqttSubscribeMessage>(client, message) {
    // Auth步骤输出：所有订阅项的处理结果（含合法/非法）
    val subAckQosList = mutableListOf<MqttQoS>() // 对应原 grantedQosList
    val subAckReasonCodes = mutableListOf<MqttSubAckReasonCode>() // 对应原 reasonCodes
    val subAckProperties = MqttProperties() // 对应原 subAckProperties

    // Auth步骤输出：筛选后的合法订阅项（供后续存储/保留消息步骤使用）
    val validSubscriptions = mutableListOf<MqttTopicSubscription>()

    /** Reject only candidates accepted by authentication, preserving previous failures. */
    fun rejectAcceptedSubscriptions(reasonCode: MqttSubAckReasonCode, reason: String) {
        subAckQosList.indices.forEach { index ->
            if (subAckQosList[index] != MqttQoS.FAILURE) {
                subAckQosList[index] = MqttQoS.FAILURE
                subAckReasonCodes[index] = reasonCode
            }
        }
        subAckProperties.setSingleStringProp(MqttPropertyWrapper.MqttPropType.REASON_STRING, reason)
        validSubscriptions.clear()
    }

    fun subscribeAcknowledge() {
        with(client!!.endpoint) {
            if (client.protocolVersion == 5) {
                subscribeAcknowledge(message.messageId(), subAckReasonCodes, subAckProperties)
            } else {
                subscribeAcknowledge(message.messageId(), subAckQosList)
            }
        }
    }
}
