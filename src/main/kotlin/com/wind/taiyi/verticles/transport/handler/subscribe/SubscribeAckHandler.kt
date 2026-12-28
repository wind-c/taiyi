package com.wind.taiyi.verticles.transport.handler.subscribe

import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.StepHandler
import io.vertx.core.Vertx
import io.vertx.mqtt.messages.MqttSubscribeMessage

/**
 * 订阅Ack回复处理器：基于Auth步骤的结果发送SUBACK
 */
class SubscribeAckHandler(
    private val vertx: Vertx
) : StepHandler<MqttSubscribeMessage>() {

    override suspend fun handle(context: ChainContext<MqttSubscribeMessage>, next: suspend () -> Unit) {
        context as SubscribeChainContext // 直接类型转换，简化后续引用
        // 发送SUBACK
        context.subscribeAcknowledge()

        // 继续执行下一个处理器
        next()
    }
}
