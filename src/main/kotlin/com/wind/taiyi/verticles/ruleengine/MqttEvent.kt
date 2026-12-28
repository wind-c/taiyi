package com.wind.taiyi.verticles.ruleengine

import io.vertx.core.json.JsonObject
import kotlin.String

interface MqttEvent {
    val eventType: kotlin.String
    val clientid: kotlin.String
    val timestamp: Long
    val payload: kotlin.String? //  payload 转为字符串（兼容JSON/二进制）
    fun toSqlContext(): JsonObject // 转为 SQL 解析上下文（供变量提取）
}

// 消息发布事件（message.publish）
data class MqttPublishEvent(
    override val clientid: kotlin.String,
    val topic: kotlin.String,
    val qos: Int,
    val retain: Boolean,
    val payloadBytes: ByteArray,
    val node: kotlin.String, // 节点ID（Ignite 集群节点）
    override val timestamp: Long = System.currentTimeMillis(),
    override val eventType: kotlin.String = "message.publish"
) : MqttEvent {
    override val payload: kotlin.String = String(payloadBytes, Charsets.UTF_8)

    override fun toSqlContext(): JsonObject {
        // payload_json 采用惰性解析：只有规则真正引用 payload_json.xxx 字段时
        // 才需要那一次完整 JSON 解析（见 LazyPayloadMap）。
        val fields = LinkedHashMap<String, Any?>()
        fields["clientid"] = clientid
        fields["topic"] = topic
        fields["qos"] = qos
        fields["retain"] = retain
        fields["payload"] = payload
        fields["node"] = node
        fields["timestamp"] = timestamp
        return JsonObject(LazyPayloadMap(fields, payload))
    }

    override fun equals(other: Any?): Boolean {
        return when (other) {
            is MqttPublishEvent -> clientid == other.clientid
                    && topic == other.topic
                    && qos == other.qos
                    && retain == other.retain
                    && payload == other.payload
                    && node == other.node

            else -> false
        }
    }

    override fun hashCode(): Int {
        return clientid.hashCode() + topic.hashCode() + qos + retain.hashCode() + payload.hashCode() + node.hashCode() + timestamp.hashCode()
    }
}

data class MessageReceiveEvent(
    override val clientid: String,
    val topic: String,
    override val payload: String,
    val node: String,
    override val timestamp: Long
) : MqttEvent {
    override val eventType: String = "message.receive"

    override fun toSqlContext(): JsonObject {
        val fields = linkedMapOf<String, Any?>(
            "clientid" to clientid,
            "topic" to topic,
            "payload" to payload,
            "node" to node,
            "timestamp" to timestamp
        )
        return JsonObject(LazyPayloadMap(fields, payload))
    }
}

// 订阅事件（session.subscribed）
data class MqttSubscribeEvent(
    override val clientid: kotlin.String,
    val topic_filter: kotlin.String,
    val qos: Int,
    val node: kotlin.String,
    override val timestamp: Long = System.currentTimeMillis(),
    override val eventType: kotlin.String = "session.subscribed"
) : MqttEvent {
    override val payload: kotlin.String? = null
    override fun toSqlContext(): JsonObject {
        return JsonObject().apply {
            put("clientid", clientid)
            put("topic_filter", topic_filter)
            put("qos", qos)
            put("node", node)
            put("timestamp", timestamp)
        }
    }

    override fun equals(other: Any?): Boolean {
        return when (other) {
            is MqttSubscribeEvent -> clientid == other.clientid
                    && topic_filter == other.topic_filter
                    && qos == other.qos
                    && node == other.node

            else -> false
        }
    }

    override fun hashCode(): Int {
        return clientid.hashCode() + topic_filter.hashCode() + qos.hashCode() + node.hashCode() + timestamp.hashCode()
    }
}

data class MqttUnsubscribeEvent(
    override val clientid: String,
    val topic_filter: String,
    val node: String,
    override val timestamp: Long = System.currentTimeMillis()
) : MqttEvent {
    override val eventType: String = "session.unsubscribed"
    override val payload: String? = null

    override fun toSqlContext(): JsonObject = JsonObject()
        .put("clientid", clientid)
        .put("topic_filter", topic_filter)
        .put("node", node)
        .put("timestamp", timestamp)
}

// 连接事件（client.connected）
data class MqttConnectedEvent(
    override val clientid: kotlin.String,
    val node: kotlin.String,
    override val timestamp: Long = System.currentTimeMillis(),
    override val eventType: kotlin.String = "client.connected"
) : MqttEvent {
    override val payload: kotlin.String? = null

    override fun toSqlContext(): JsonObject {
        return JsonObject().apply {
            put("clientid", clientid)
            put("node", node)
            put("timestamp", timestamp)
        }
    }
}


// 断连事件（client.disconnected）
data class MqttDisconnectedEvent(
    override val clientid: kotlin.String,
    val node: kotlin.String,
    override val timestamp: Long = System.currentTimeMillis(),
    override val eventType: kotlin.String = "client.disconnected"
) : MqttEvent {
    override val payload: String? = null

    override fun toSqlContext(): JsonObject {
        return JsonObject().apply {
            put("clientid", clientid)
            put("node", node)
            put("timestamp", timestamp)
        }
    }
}
