package com.wind.taiyi.codec

import io.vertx.mqtt.messages.impl.MqttPublishMessageImpl
import java.util.concurrent.atomic.AtomicLong
import com.wind.taiyi.storage.SessionIdentity
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.DurablePublication
import io.vertx.core.json.JsonArray

data class TransmissiblePublishMessage(
    var targetNodeId: String? = null,
    var subscriberIds: Set<String>? = null,
    val clientId: String,
    val nodeId: String,
    val actualTopic: String?,
    val timestamp: Long,
    val message: MqttPublishMessageImpl,
    /**
     * 消息在本节点内的唯一序号（见 [nextSequence]）。
     *
     * QoS0 消息没有协议层 messageId（恒为 -1），仅靠 timestamp 无法区分同一
     * 毫秒内的多条消息，跨节点去重会把它们误判为重复。序号在消息进入 broker
     * 时分配一次，之后经各 owner 节点转发（[copy]）保持不变。
     *
     * 默认 -1 表示未携带序号（规则引擎内部构造或旧版本节点发来的消息），
     * 此时没有可靠的消息身份，旁路普通投递的短窗口去重。
     */
    val sequence: Long = -1L,
    val subscriberOwners: Map<String, SessionOwner>? = null,
    /** Stable durable publication identity, present for outbox work and absent for legacy traffic. */
    val publicationId: String? = null,
    /** Carries the exact storage claim so remote targets use the same acceptance ledger. */
    val durablePublication: DurablePublication? = null,
    /** Offline persistent sessions assigned to the target node; the node re-matches stored filters. */
    val persistentTargets: List<SessionIdentity>? = null
) {
    companion object {
        private val sequenceGenerator = AtomicLong()

        /** 分配节点内单调递增的消息序号，从 1 开始。 */
        fun nextSequence(): Long = sequenceGenerator.incrementAndGet()
    }
}

/** Routing copies preserve this identity; unsequenced traffic cannot safely be deduplicated. */
internal fun buildMessageKey(message: TransmissiblePublishMessage): String? =
    if (message.sequence < 0) null else JsonArray(listOf(
        message.nodeId, message.clientId, message.timestamp, message.sequence
    )).encode()
