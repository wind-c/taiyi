package com.wind.taiyi.verticles.transport.handler.subscribe

import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.utils.MqttPropertyWrapper
import com.wind.taiyi.utils.MqttPropertyWrapper.setSingleStringProp
import com.wind.taiyi.utils.TopicMatcher
import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.chain.AuthHandler
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.utils.BlockingTaskRejectedException
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.mqtt.MqttTopicSubscription
import io.vertx.mqtt.messages.MqttSubscribeMessage
import io.vertx.mqtt.messages.codes.MqttSubAckReasonCode

class SubscribeAuthHandler(
    private val authManager: AuthManager,
    private val mqttConfig: MqttServerConfig
) : StepHandler<MqttSubscribeMessage>(), AuthHandler {

    override suspend fun handle(context: ChainContext<MqttSubscribeMessage>, next: suspend () -> Unit) {
        context as SubscribeChainContext
        val client = context.client!!
        val clientId = client.clientId
        val messageId = context.message.messageId()
        val subscriptions = context.message.topicSubscriptions()

        // Update session access time
        client.refreshLastAccessTime()
        // 记录初始订阅ID数量，供后续判断

        // 逐个校验订阅项
        subscriptions.forEach { sub ->
            val (grantedQos, reasonCode, reasonDesc) = checkSingleSubscription(client, sub)
            val topicFilter = sub.topicName()

            // 记录Ack结果
            with(context) {
                subAckQosList.add(grantedQos)
                subAckReasonCodes.add(reasonCode)
                subAckProperties.setSingleStringProp(MqttPropertyWrapper.MqttPropType.REASON_STRING, reasonDesc)

                // 收集合法订阅项
                if (grantedQos != MqttQoS.FAILURE) {
                    validSubscriptions.add(sub)
                    debug(clientId, "Valid subscribe message: $messageId (topic: $topicFilter, QoS: $grantedQos)")
                } else {
                    warn(clientId, "Invalid subscribe message: $messageId (topic: $topicFilter, reason: $reasonDesc)")
                }
            }
        }

        if (context.validSubscriptions.isEmpty()) {
            // 根据协议版本发送响应
            context.subscribeAcknowledge()
            warn(clientId, "No valid subscriptions (message: $messageId, total topics: ${subscriptions.size})")
            // 终止处理链，退出
            context.terminate()
            return
        }

        debug(clientId, "Auth completed message: $messageId (valid: ${context.validSubscriptions.size})")

        // 继续执行下一个处理器
        next()
    }

    /**
     * 校验单个订阅项合法性
     * @return 授予的QoS、原因码、原因描述
     */
    private suspend fun checkSingleSubscription(
        client: MqttClient,
        sub: MqttTopicSubscription
    ): Triple<MqttQoS, MqttSubAckReasonCode, String> {
        val topicFilter = sub.topicName()
        val reqQos = sub.qualityOfService()

        // 主题过滤器格式校验
        if (!TopicMatcher.isValidTopicFilter(topicFilter)) {
            return Triple(MqttQoS.FAILURE, MqttSubAckReasonCode.TOPIC_FILTER_INVALID, "Invalid filter: $topicFilter")
        }

        // QoS合法性校验
        if (reqQos == MqttQoS.FAILURE) {
            return Triple(MqttQoS.FAILURE, MqttSubAckReasonCode.UNSPECIFIED_ERROR, "Invalid QoS: $reqQos")
        }

        // 订阅权限校验（按需开启）
        if (mqttConfig.checkAuthorization) {
            val allowed = try {
                authManager.checkSubscribePermission(client.clientId, topicFilter)
            } catch (_: BlockingTaskRejectedException) {
                return Triple(MqttQoS.FAILURE, MqttSubAckReasonCode.QUOTA_EXCEEDED, "Authorization capacity exhausted: $topicFilter")
            }
            if (!allowed) {
                return Triple(MqttQoS.FAILURE, MqttSubAckReasonCode.NOT_AUTHORIZED, "Not authorized: $topicFilter")
            }
        }

        // 校验通过，返回授予的QoS
        val grantedQos = grantSubscription(reqQos)
        return Triple(grantedQos, MqttSubAckReasonCode.qosGranted(reqQos), "Success: $topicFilter")
    }

    /** 授予订阅QoS（可根据服务器策略调整） */
    private fun grantSubscription(reqQos: MqttQoS) = when (reqQos) {
        MqttQoS.AT_MOST_ONCE, MqttQoS.AT_LEAST_ONCE, MqttQoS.EXACTLY_ONCE -> reqQos
        else -> MqttQoS.AT_MOST_ONCE // 默认QoS 0
    }
}
