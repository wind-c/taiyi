package com.wind.taiyi.common

import com.wind.taiyi.utils.MqttPropertyWrapper.getPublicationExpiryInterval
import com.wind.taiyi.storage.PublicationDeliveryIdentity
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.mqtt.messages.MqttPublishMessage

/**
 * 飞行消息状态枚举
 * 表示QoS 1/2消息在传输过程中的不同阶段, PENDING→WAITING_PUBREC→WAITING_PUBCOMP→COMPLETED
 */
enum class InflightStatus {
    // 初始状态：消息已发送，等待确认
    PENDING,
    // 下行QoS 1专用：消息已下发，等待客户端回PUBACK
    WAITING_FOR_PUBACK,
    // 下行QoS 2专用：消息已下发，等待客户端回PUBREC
    WAITING_FOR_PUBREC,
    // QoS 2专用：已收到客户端的PUBREC，等待发送PUBREL
    WAITING_FOR_PUBREL,
    // QoS 2专用：已发送PUBREL，等待客户端的PUBCOMP
    WAITING_FOR_PUBCOMP,
    // 完成状态：所有确认流程已完成
    COMPLETED,
    // 失败状态：消息传输过程中出现错误
    FAILED,
    // Offline delivery persisted before any network write.
    WAITING_FOR_FIRST_SEND
}

data class InflightMessage(
    val messageId: Int,
    val message: MqttPublishMessage,
    val effectiveQos: MqttQoS,
    val actualTopic: String,
    val expiryInterval: Int = TimeConstant.MESSAGE_EXPIRY_INTERVAL,
    var retryCount: Int = 0, // 已重试次数
    var lastSendAt: Long = System.currentTimeMillis(), // 最后一次发送时间（重试用）
    val createdAt: Long = System.currentTimeMillis(),
    var status: InflightStatus = InflightStatus.PENDING,
    val deliveryIdentity: PublicationDeliveryIdentity? = null,
    val expiresAtMillis: Long? = null
) {
    companion object {
        fun fromMqttMessage(message: MqttPublishMessage, effectiveQos: Int, actualTopic: String): InflightMessage {
            val messageExpiryInterval = message.properties()?.getPublicationExpiryInterval()
                ?.takeIf { it != 0 } ?: TimeConstant.MESSAGE_EXPIRY_INTERVAL
            return InflightMessage(
                messageId = message.messageId(),
                message = message,
                expiryInterval = messageExpiryInterval,
                effectiveQos = MqttQoS.valueOf(effectiveQos),
                actualTopic = actualTopic
            )
        }
    }

    /**
     * 消息是否已过期（仅当 messageExpiryInterval > 0 时生效）
     * 逻辑：当前时间 - 消息首次发送时间 > 消息过期时间
     *
     * 注意：仅对 PENDING 状态生效。等待确认中的消息（WAITING_FOR_PUBACK /
     * WAITING_FOR_PUBREC / WAITING_FOR_PUBREL / WAITING_FOR_PUBCOMP）不能按
     * 过期清理 —— QoS2 的 4 段握手在批量场景下确认往返可达数十秒，超过默认
     * 10 秒过期阈值，会导致消息被误清理、订阅端永远收不到。
     */
    fun isMessageExpired(): Boolean {
        if (status != InflightStatus.PENDING) return false
        return System.currentTimeMillis() - createdAt > expiryInterval
    }

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (javaClass != other?.javaClass) return false

        other as InflightMessage

        if (messageId != other.messageId) return false
        if (message != other.message) return false
        if (expiryInterval != other.expiryInterval) return false
        if (createdAt != other.createdAt) return false
        if (effectiveQos != other.effectiveQos) return false
        if (deliveryIdentity != other.deliveryIdentity) return false
        if (expiresAtMillis != other.expiresAtMillis) return false
        return true
    }

    override fun hashCode(): Int {
        var result = messageId
        result = 31 * result + message.hashCode()
        result = 31 * result + effectiveQos.hashCode()
        result = 31 * result + expiryInterval.hashCode()
        result = 31 * result + createdAt.hashCode()
        result = 31 * result + (deliveryIdentity?.hashCode() ?: 0)
        result = 31 * result + (expiresAtMillis?.hashCode() ?: 0)
        return result
    }
}



