package com.wind.taiyi.verticles.transport

import com.wind.taiyi.common.MqttClient
import io.vertx.mqtt.messages.MqttPublishMessage
import io.vertx.mqtt.messages.MqttSubscribeMessage
import io.vertx.mqtt.messages.MqttUnsubscribeMessage

// 1. 事件类型枚举：定义所有可能的MQTT事件类型
enum class MqttEventType {
    PUBLISH,       // 发布消息
    SUBSCRIBE,     // 订阅
    UNSUBSCRIBE,   // 取消订阅
    CONNECT,       // 连接
    DISCONNECT,    // 客户端主动断开连接
    CLOSE,         // 被动连接关闭，如果网络原因
    PUBACK,        // 发布确认
    PUBREC,        // 确认收到
    PUBREL,        // 发布释放
    PUBCOMP,       // 确认完成
}

// 2. 泛型密封类：用泛型T承载不同类型的消息体（支持null表示无消息体）
sealed class MqttMessageEvent<out T>(
    open val client: MqttClient,
    open val type: MqttEventType,
    open val data: T?,  // 消息体数据（不同事件类型对应不同数据类型）
    open val timestamp: Long = System.currentTimeMillis()
)

// 发布消息事件（数据类型为MqttPublishMessage）
data class PublishEvent(
    override val client: MqttClient,
    override val data: MqttPublishMessage,
    override val timestamp: Long = System.currentTimeMillis()
) : MqttMessageEvent<MqttPublishMessage>(client, MqttEventType.PUBLISH, data, timestamp)

// 订阅消息事件（数据类型为MqttSubscribeMessage）
data class SubscribeEvent(
    override val client: MqttClient,
    override val data: MqttSubscribeMessage,
    override val timestamp: Long = System.currentTimeMillis()
) : MqttMessageEvent<MqttSubscribeMessage>(client, MqttEventType.SUBSCRIBE, data, timestamp)

// 取消订阅消息事件（数据类型为MqttUnsubscribeMessage）
data class UnsubscribeEvent(
    override val client: MqttClient,
    override val data: MqttUnsubscribeMessage,
    override val timestamp: Long = System.currentTimeMillis()
) : MqttMessageEvent<MqttUnsubscribeMessage>(client, MqttEventType.UNSUBSCRIBE, data, timestamp)

// 发布确认事件（数据类型为Int，消息ID）
data class PubAckEvent(
    override val client: MqttClient,
    override val data: Int,
    override val timestamp: Long = System.currentTimeMillis()
) : MqttMessageEvent<Int>(client, MqttEventType.PUBACK, data, timestamp)

// 发布收到事件（数据类型为Int，消息ID）
data class PubRecEvent(
    override val client: MqttClient,
    override val data: Int,
    override val timestamp: Long = System.currentTimeMillis()
) : MqttMessageEvent<Int>(client, MqttEventType.PUBREC, data, timestamp)

// 发布释放事件（数据类型为Int，消息ID）
data class PubRelEvent(
    override val client: MqttClient,
    override val data: Int,
    override val timestamp: Long = System.currentTimeMillis()
) : MqttMessageEvent<Int>(client, MqttEventType.PUBREL, data, timestamp)


// 发布完成事件（数据类型为Int，消息ID）
data class PubCompEvent(
    override val client: MqttClient,
    override val data: Int,
    override val timestamp: Long = System.currentTimeMillis()
) : MqttMessageEvent<Int>(client, MqttEventType.PUBCOMP, data, timestamp)

// 被动关闭事件（数据类型为Int，消息ID）
data class CloseEvent(
    override val client: MqttClient,
    val reason: String? = null,
    override val timestamp: Long = System.currentTimeMillis()
) : MqttMessageEvent<String>(client, MqttEventType.CLOSE, reason, timestamp)

// 断开连接事件（数据为可选的原因字符串）
data class DisconnectEvent(
    override val client: MqttClient,
    val reason: String? = null,
    override val timestamp: Long = System.currentTimeMillis()
) : MqttMessageEvent<String?>(client, MqttEventType.DISCONNECT, reason, timestamp)
