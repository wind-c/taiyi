package com.wind.taiyi.verticles.transport.handler.unsubscribe

import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.StepHandler
import io.vertx.core.Vertx
import io.vertx.mqtt.messages.MqttUnsubscribeMessage
import io.vertx.mqtt.messages.codes.MqttUnsubAckReasonCode
import kotlinx.coroutines.CancellationException

/**
 * 取消订阅Ack回复处理器：基于Auth步骤的结果发送UNSUBACK
 */
class UnsubscribeAckHandler(
    private val vertx: Vertx
) : StepHandler<MqttUnsubscribeMessage>() {

    override suspend fun handle(context: ChainContext<MqttUnsubscribeMessage>, next: suspend () -> Unit) {
        val client = requireNotNull(context.client)

        try {
            if (client.protocolVersion == 5) {
                val reasons = requireNotNull(context.getAttribute<List<MqttUnsubAckReasonCode>>(UNSUBSCRIBE_REASON_CODES))
                client.endpoint.unsubscribeAcknowledge(context.message.messageId(), reasons, null)
            } else {
                client.endpoint.unsubscribeAcknowledge(context.message.messageId())
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            context.terminate()
            error(client.clientId, "Failed to send notify", e)
            client.closeEndpoint()
            return
        }


        // 继续执行下一个处理器
        next()
    }
}
