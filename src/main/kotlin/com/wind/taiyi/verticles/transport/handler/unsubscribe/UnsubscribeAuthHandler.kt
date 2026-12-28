package com.wind.taiyi.verticles.transport.handler.unsubscribe

import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.utils.TopicMatcher
import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.chain.AuthHandler
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.utils.BlockingTaskRejectedException
import io.vertx.mqtt.messages.MqttUnsubscribeMessage
import io.vertx.mqtt.messages.codes.MqttUnsubAckReasonCode

class UnsubscribeAuthHandler(
    private val authManager: AuthManager,
    private val mqttConfig: MqttServerConfig
) : StepHandler<MqttUnsubscribeMessage>(), AuthHandler {

    override suspend fun handle(context: ChainContext<MqttUnsubscribeMessage>, next: suspend () -> Unit) {
        val client = context.client!!
        val clientId = client.clientId
        val messageId = context.message.messageId()
        val topics = context.message.topics()
        val validTopics = mutableSetOf<String>()

        // Update session access time
        client.refreshLastAccessTime()

        // 逐个校验topic
        try {
            topics.forEach { topicFilter ->
                val valid = checkSingleSubscription(clientId, topicFilter)
                if (valid) {
                    validTopics.add(topicFilter)
                }
            }
        } catch (_: BlockingTaskRejectedException) {
            // No removal has started, so retrying the entire request preserves all subscriptions.
            if (client.protocolVersion == 5) {
                client.endpoint.unsubscribeAcknowledge(messageId,
                    topics.map { MqttUnsubAckReasonCode.IMPLEMENTATION_SPECIFIC_ERROR }, null)
            } else {
                client.closeEndpoint()
            }
            warn(clientId, "Unsubscribe authorization capacity exhausted (message: $messageId)")
            context.terminate()
            return
        }

        if (validTopics.isEmpty()) {
            if (client.protocolVersion == 5) {
                val reasons = topics.map { topic ->
                    if (TopicMatcher.isValidTopicFilter(topic)) MqttUnsubAckReasonCode.NOT_AUTHORIZED
                    else MqttUnsubAckReasonCode.TOPIC_FILTER_INVALID
                }
                client.endpoint.unsubscribeAcknowledge(messageId, reasons, null)
            } else {
                client.endpoint.unsubscribeAcknowledge(messageId)
            }
            warn(clientId, "No valid topics for unsubscribe (message: $messageId, total topics: ${topics.size})")
            // 终止处理链，退出
            context.terminate()
            return
        }

        // 保存合法取消topics
        context.setAttribute("validTopics", validTopics)

        debug(clientId, "Auth completed message: $messageId (valid: ${validTopics.size})")

        // 继续执行下一个处理器
        next()
    }

    /**
     * 校验单个订阅项合法性
     */
    private suspend fun checkSingleSubscription(clientId: String, topicFilter: String): Boolean {
        // 主题过滤器格式校验
        if (!TopicMatcher.isValidTopicFilter(topicFilter)) {
            return false
        }

        // 和订阅权限校验一样规则（按需开启）
        if (mqttConfig.checkAuthorization && !authManager.checkSubscribePermission(clientId, topicFilter)) {
            return false
        }

        // 校验通过
        return true
    }

}
