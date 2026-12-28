package com.wind.taiyi.verticles.sharding

import com.wind.taiyi.codec.TransmissiblePublishMessage
import com.wind.taiyi.codec.buildMessageKey
import io.netty.handler.codec.mqtt.MqttQoS
import io.netty.handler.codec.mqtt.MqttProperties
import io.vertx.core.buffer.Buffer
import io.vertx.mqtt.messages.impl.MqttPublishMessageImpl
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Test

/**
 * 跨节点去重 key 的构造测试。
 *
 * 背景：QoS0 消息不分配 messageId（恒为 -1），旧实现用
 * `clientId:timestamp:messageId` 作为 key，同一发布连接在同一毫秒内发出的
 * 多条 QoS0 消息会得到相同 key，被 [MessageDeduplicator] 误判为重复而丢弃。
 */
class MessageDedupKeyTest {

    private fun publishMessage(payload: String) = MqttPublishMessageImpl(
        -1,
        MqttQoS.AT_MOST_ONCE,
        false,
        false,
        "cluster/mix/test",
        Buffer.buffer(payload),
        MqttProperties.NO_PROPERTIES
    )

    private fun transmissible(
        payload: String,
        timestamp: Long = 1_700_000_000_000L,
        sequence: Long = -1L
    ) = TransmissiblePublishMessage(
        clientId = "pub-1",
        nodeId = "node-1",
        actualTopic = "cluster/mix/test",
        timestamp = timestamp,
        sequence = sequence,
        message = publishMessage(payload)
    )

    @Test
    fun `qos0 messages in the same millisecond must get different dedup keys`() {
        val first = transmissible("q0-1", sequence = 1)
        val second = transmissible("q0-2", sequence = 2)

        assertNotEquals(
            buildMessageKey(first),
            buildMessageKey(second),
            "同一毫秒内两条 QoS0 消息的 key 相同，会被去重逻辑误杀"
        )
    }

    @Test
    fun `same message routed by different owner nodes keeps the same dedup key`() {
        val message = transmissible("q0-1", sequence = 42)

        val viaOwnerA = message.copy(targetNodeId = "node-2", subscriberIds = setOf("sub-1"))
        val viaOwnerB = message.copy(targetNodeId = "node-3", subscriberIds = setOf("sub-1"))

        assertEquals(
            buildMessageKey(viaOwnerA),
            buildMessageKey(viaOwnerB),
            "同一条消息经不同 owner 转发后必须仍然能被识别为同一条"
        )
    }

    @Test
    fun `messages from different publishers never share a dedup key`() {
        val a = transmissible("same", sequence = 7)
        val b = a.copy(clientId = "pub-2")

        assertNotEquals(buildMessageKey(a), buildMessageKey(b))
    }

    @Test
    // 字段包含分隔符时，结构化身份仍不能碰撞。
    fun `source fields containing separators cannot collide`() {
        val a = transmissible("same", sequence = 7).copy(nodeId = "node:publisher", clientId = "client")
        val b = a.copy(nodeId = "node", clientId = "publisher:client")

        assertNotEquals(buildMessageKey(a), buildMessageKey(b))
    }

    @Test
    // 源计数器复用时，以时间戳区分不同消息。
    fun `reused source sequence at a different timestamp remains distinct`() {
        val a = transmissible("same", sequence = 7)

        assertNotEquals(buildMessageKey(a), buildMessageKey(a.copy(timestamp = a.timestamp + 1)))
    }

    @Test
    // 缺少可靠序号的流量不应被推测性去重。
    fun `unsequenced traffic has no reliable ordinary dedup identity`() {
        org.junit.jupiter.api.Assertions.assertNull(buildMessageKey(transmissible("same")))
    }
}
