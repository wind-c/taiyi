package com.wind.taiyi.verticles.transport.handler.publish

import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.chain.AuthHandler
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.utils.BlockingTaskRejectedException
import io.vertx.mqtt.messages.MqttPublishMessage
import io.vertx.mqtt.messages.codes.MqttPubAckReasonCode

/**
 * 发布权限验证处理器：负责检查客户端是否有权限发布到指定主题
 */
class PublishAuthHandler(
    private val authManager: AuthManager,
    private val mqttConfig: MqttServerConfig
) : StepHandler<MqttPublishMessage>(), AuthHandler {

    override suspend fun handle(context: ChainContext<MqttPublishMessage>, next: suspend () -> Unit) {
        val (client, message) = requireNotNull(context.client) to context.message
        val (clientId, messageId) = client.clientId to message.messageId()

        // Update session access time
        client.refreshLastAccessTime()

        // 权限检查
        val topic = context.getAttribute<String>("actualTopic") ?: message.topicName()
        if (topic.isNullOrEmpty()) {
            warn(clientId, "Publish message has no resolved topic (message: $messageId)")
            rejectPublish(context, MqttPubAckReasonCode.TOPIC_NAME_INVALID)
            return
        }
        if (mqttConfig.checkAuthorization) {
            val allowed = try {
                authManager.checkPublishPermission(clientId, topic)
            } catch (_: BlockingTaskRejectedException) {
                warn(clientId, "Publish authorization capacity exhausted (message: $messageId)")
                rejectPublish(context, MqttPubAckReasonCode.QUOTA_EXCEEDED)
                return
            }
            if (!allowed) {
                warn(clientId,"Not authorized to publish to $topic (message: $messageId)")
                rejectPublish(context, MqttPubAckReasonCode.NOT_AUTHORIZED)
                return
            }
        }

        debug(clientId,"Authorized to publish to $topic (message: $messageId)")
        // 继续执行下一个处理器
        next()
    }

}
