package com.wind.taiyi.verticles.transport.handler.publish

import com.wind.taiyi.verticles.transport.MqttMessageProcessor
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.utils.awaitStorageOperation
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.mqtt.messages.MqttPublishMessage
import io.vertx.mqtt.messages.codes.MqttPubAckReasonCode
import io.vertx.mqtt.messages.codes.MqttPubRecReasonCode
import kotlin.coroutines.cancellation.CancellationException

/**
 * QoS处理器：处理不同QoS级别的消息确认和分发逻辑
 */
class PublishQosHandler(
    private val messageProcessor: MqttMessageProcessor,
    private val retainedHandler: PublishRetainedHandler
) : StepHandler<MqttPublishMessage>() {

    override suspend fun handle(context: ChainContext<MqttPublishMessage>, next: suspend () -> Unit) {
        val (client, message) = requireNotNull(context.client) to context.message
        val (clientId, messageId, qos) = Triple(client.clientId, message.messageId(), message.qosLevel())
        val topic = requireNotNull(context.getAttribute<String>("actualTopic"))
        val receivedAtMillis = context.getAttribute<Long>("receivedAtMillis") ?: System.currentTimeMillis()

        try {
            // 处理不同QoS级别的逻辑
            when (qos) {
                MqttQoS.AT_MOST_ONCE -> {
                    debug(clientId, "Processing QoS 0 message: $messageId")
                    // Await local writes before admitting this publisher's next message.
                    messageProcessor.distributeMessage(clientId, topic, message, receivedAtMillis)
                }
                MqttQoS.AT_LEAST_ONCE -> {
                    debug(clientId, "Processing QoS 1 message: $messageId")
                    // Subscribers can observe the clear as soon as distribution starts.
                    if (message.isQos1RetainedClear()) {
                        awaitStorageOperation { retainedHandler.clearRetainedMessage(clientId, topic) }
                    }
                    // Local delivery commits owned inflight state before the transport write.
                    // A failed acceptance must leave the publisher able to retry without PUBACK.
                    messageProcessor.distributeMessage(clientId, topic, message, receivedAtMillis)
                }
                MqttQoS.EXACTLY_ONCE -> {
                    debug(clientId, "Processing QoS: 2 message: $messageId")
                    // Admission wrappers can still refuse or add metadata after next()
                    // returns. The processor commits only after the entire stack returns.
                    context.setAttribute("inboundQos2Ready", true)
                    return
                }
                MqttQoS.FAILURE -> {
                    warn(clientId, "Received message: $messageId with FAILURE QoS")
                    // 中止处理链，退出
                    context.terminate()
                    return
                }
            }

            // 继续执行下一个处理器
            next()
            if (qos == MqttQoS.AT_LEAST_ONCE) {
                check(!context.isTerminated() && !context.isDeferred()) { "QoS 1 publication was not fully accepted" }
                // Retained mutations and any registered tail handlers must accept the
                // publication before the publisher can discard its QoS 1 exchange.
                runCatching { client.endpoint.publishAcknowledge(messageId) }
                    .onFailure { ackFailure ->
                        if (!client.isConnected()) {
                            // The publication was already distributed and accepted by downstream handlers;
                            // if the publisher disconnected before PUBACK could be written, do not
                            // terminate the chain or drop rule-engine delivery.
                            debug(clientId, "Skipped PUBACK for message: $messageId because publisher already disconnected")
                        } else {
                            throw ackFailure
                        }
                    }
            }

        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            error(clientId, "Error processing QoS for message: $messageId", e)
            context.terminate()
            client.closeEndpoint()
        }
    }
}

/** MQTT 3.1.1 and QoS 0 cannot carry a negative publication acknowledgement. */
internal fun rejectPublish(context: ChainContext<MqttPublishMessage>, reason: MqttPubAckReasonCode) {
    val client = requireNotNull(context.client)
    val message = context.message
    when {
        message.qosLevel() == MqttQoS.AT_LEAST_ONCE && client.protocolVersion == 5 -> {
            client.endpoint.publishAcknowledge(message.messageId(), reason, null)
            context.setAttribute("publishRejectionAcknowledged", true)
        }
        message.qosLevel() == MqttQoS.EXACTLY_ONCE && client.protocolVersion == 5 -> {
            client.endpoint.publishReceived(message.messageId(), MqttPubRecReasonCode.valueOf(reason.value()), null)
            context.setAttribute("publishRejectionAcknowledged", true)
        }
        else -> client.closeEndpoint()
    }
    context.terminate()
}


