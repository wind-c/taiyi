package com.wind.taiyi.verticles.transport.handler.publish

import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.utils.awaitBlockingUnordered
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.mqtt.messages.MqttPublishMessage
import kotlin.coroutines.cancellation.CancellationException

/**
 * 保留消息处理器：负责处理需要保留的消息
 *
 * MQTT 规范：
 * - retain=true + 非空 payload → 存储保留消息
 * - retain=true + 空 payload → 删除该 topic 的保留消息
 */
class PublishRetainedHandler(
    private val storageManager: StorageManager
) : StepHandler<MqttPublishMessage>() {

    override suspend fun handle(context: ChainContext<MqttPublishMessage>, next: suspend () -> Unit) {
        val clientId = requireNotNull(context.client).clientId
        val message = context.message
        val topic = requireNotNull(context.getAttribute<String>("actualTopic"))
        val receivedAtMillis = context.getAttribute<Long>("receivedAtMillis")

        if (message.isRetain) {
            if (message.payload().length() == 0) {
                // PublishQosHandler has already applied a QoS 1 clear before distribution.
                if (!message.isQos1RetainedClear()) {
                    awaitBlockingUnordered { clearRetainedMessage(clientId, topic) }
                }
            } else {
                // 正常保留消息
                debug(clientId, "Processing retained message: ${message.messageId()} (topic: $topic)")
                try {
                    awaitBlockingUnordered {
                        storageManager.retainedMessageStorage.saveRetainedMessage(topic, message, receivedAtMillis)
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    error(clientId, "Error processing retained message: ${message.messageId()} (topic: $topic)", e)
                    throw e
                }
            }
        }

        next()
    }

    internal fun clearRetainedMessage(clientId: String, topic: String) {
        debug(clientId, "Deleting retained message for topic: $topic (empty payload)")
        storageManager.retainedMessageStorage.removeRetainedMessage(topic)
    }
}

internal fun MqttPublishMessage.isQos1RetainedClear(): Boolean =
    qosLevel() == MqttQoS.AT_LEAST_ONCE && isRetain && payload().length() == 0
