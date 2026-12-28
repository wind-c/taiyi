package com.wind.taiyi.verticles.transport.handler.subscribe

import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.utils.MqttPropertyWrapper
import com.wind.taiyi.utils.MqttPropertyWrapper.setSingleStringProp
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.StepHandler
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.mqtt.messages.MqttSubscribeMessage
import io.vertx.mqtt.messages.codes.MqttSubAckReasonCode

class SubscribeQuotaHandler(private val mqttConfig: MqttServerConfig) : StepHandler<MqttSubscribeMessage>() {

    override suspend fun handle(context: ChainContext<MqttSubscribeMessage>, next: suspend () -> Unit) {
        context as SubscribeChainContext
        val client = context.client!!
        val messageId = context.message.messageId()
        val usedCount = client.getSubscriptionCount()
        val subCount = context.message.topicSubscriptions().size

        if (usedCount + subCount > mqttConfig.subscriptionQuota) {
            with(context) {
                subAckQosList.add(MqttQoS.FAILURE)
                subAckReasonCodes.add(MqttSubAckReasonCode.QUOTA_EXCEEDED)
                subAckProperties.setSingleStringProp(
                  MqttPropertyWrapper.MqttPropType.REASON_STRING,
                  "Subscription quota exceeded (limit: ${mqttConfig.subscriptionQuota}, used: $usedCount, req: $subCount)"
                )
                // 根据协议版本发送响应
                subscribeAcknowledge()
            }

            warn(client.clientId,"Exceeded subscription quota (message: $messageId)")
            // 终止处理链
            context.terminate()
            return
        }

        //验证通过，继续执行下一个处理器
        next()
    }

}
