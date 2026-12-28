package com.wind.taiyi.codec

import io.vertx.core.buffer.Buffer
import io.vertx.core.eventbus.MessageCodec
import io.vertx.mqtt.messages.impl.MqttPublishMessageImpl

/**
 * 本地传递专用 Codec - 仅支持同一 JVM 实例内的 EventBus 传递
 * 不支持集群模式
 */
class LocalOnlyMqttPublishMessageCodec : MessageCodec<MqttPublishMessageImpl, MqttPublishMessageImpl> {

    override fun encodeToWire(buffer: Buffer, s: MqttPublishMessageImpl) {
        throw UnsupportedOperationException(
            "LocalOnlyMqttPublishMessageCodec does not support cluster mode. " +
              "This codec is only for local EventBus communication within the same JVM."
        )
    }

    override fun decodeFromWire(pos: Int, buffer: Buffer): MqttPublishMessageImpl {
        throw UnsupportedOperationException(
            "LocalOnlyMqttPublishMessageCodec does not support cluster mode. " +
              "This codec is only for local EventBus communication within the same JVM."
        )
    }

    override fun transform(mpm: MqttPublishMessageImpl): MqttPublishMessageImpl {
        // 本地传递:直接返回原始对象,零拷贝
        return mpm
    }

    override fun name(): String {
        return "LocalOnlyMqttPublishMessageCodec"
    }

    override fun systemCodecID(): Byte {
        return -1 // 用户自定义 Codec
    }
}
