package com.wind.taiyi.verticles.transport.handler.other

import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.StepHandler

class PubAckHandler : StepHandler<OtherMessage>() {

    override suspend fun handle(context: ChainContext<OtherMessage>, next: suspend () -> Unit) {
        val client= context.client!!
        val (clientId, messageId) = client.clientId to context.message.messageId()
        try {
            // Remove the completed message from the client subscriber's inflight messages
            client.removeInflightMessage(messageId)?.also{
              logger.debug("Client: $clientId - Message: $messageId qos: 1 completed successfully")
            }?: run{
              logger.warn("Client: $clientId - Received PUBACK for unknown message: $messageId")
            }

            // Update session access time
            client.refreshLastAccessTime()
        } catch (e: Exception) {
            logger.error("Client: $clientId - Failed to handle PUBACK", e)
        }

        // 继续执行下一个处理器
        next()
    }
}
