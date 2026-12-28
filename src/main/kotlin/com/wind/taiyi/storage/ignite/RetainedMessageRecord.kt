package com.wind.taiyi.storage.ignite

import com.wind.taiyi.codec.MqttPropertiesJson
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.mqtt.messages.MqttPublishMessage
import java.io.Serializable

/**
 * Ignite 保留消息存储记录
 * 采用 Topic Level Decomposition 设计：将 MQTT 主题按 / 分解为 level0~level7 列，
 * 使通配符查询可编译为索引友好的 SQL 等值条件，避免 LIKE 全表扫描。
 *
 * 参考 EMQX retained message index 设计和 NATS subject token 匹配模式。
 */
class RetainedMessageRecord : Serializable {

    companion object {
        const val MAX_LEVELS = 8

        /** 从 MQTT 消息构造记录 */
        fun fromMessage(topic: String, message: MqttPublishMessage): RetainedMessageRecord {
            val levels = topic.split("/")
            return RetainedMessageRecord().apply {
                this.topic = topic
                this.payload = message.payload().bytes
                this.qosLevel = message.qosLevel().value()
                this.isRetain = message.isRetain()
                this.timestamp = System.currentTimeMillis()
                this.levelCount = levels.size
                this.propertiesJson = if (message.properties() != null
                    && message.properties().listAll().isNotEmpty()) {
                    MqttPropertiesJson.toJson(message.properties()).encode()
                } else {
                    ""
                }
                for (i in 0 until minOf(levels.size, MAX_LEVELS)) {
                    when (i) {
                        0 -> level0 = levels[i]
                        1 -> level1 = levels[i]
                        2 -> level2 = levels[i]
                        3 -> level3 = levels[i]
                        4 -> level4 = levels[i]
                        5 -> level5 = levels[i]
                        6 -> level6 = levels[i]
                        7 -> level7 = levels[i]
                    }
                }
            }
        }
    }

    /** MQTT 主题（完整路径，作为 cache key） */
    var topic: String = ""

    /** 消息载荷 */
    var payload: ByteArray = ByteArray(0)

    /** QoS 等级 */
    var qosLevel: Int = 0

    /** 是否保留标志 */
    var isRetain: Boolean = false

    /** 原始消息寿命起点，保存与重试不得重置 */
    var timestamp: Long = 0

    /** MQTT 5.0 属性 JSON 序列化（空字符串表示无属性） */
    var propertiesJson: String = ""

    /** 主题层级数 */
    var levelCount: Int = 0

    /** 主题第 0 级 */
    var level0: String = ""

    /** 主题第 1 级 */
    var level1: String = ""

    /** 主题第 2 级 */
    var level2: String = ""

    /** 主题第 3 级 */
    var level3: String = ""

    /** 主题第 4 级 */
    var level4: String = ""

    /** 主题第 5 级 */
    var level5: String = ""

    /** 主题第 6 级 */
    var level6: String = ""

    /** 主题第 7 级 */
    var level7: String = ""

    /** 转换回 MqttPublishMessage */
    fun toMqttPublishMessage(): MqttPublishMessage {
        val buffer = Buffer.buffer(payload)
        val mqttQos = when (qosLevel) {
            0 -> MqttQoS.AT_MOST_ONCE
            1 -> MqttQoS.AT_LEAST_ONCE
            2 -> MqttQoS.EXACTLY_ONCE
            else -> MqttQoS.AT_MOST_ONCE
        }
        val mqttProperties = if (propertiesJson.isNotEmpty()) {
            MqttPropertiesJson.fromJson(JsonArray(propertiesJson))
        } else {
            MqttProperties.NO_PROPERTIES
        }
        return MqttPublishMessage.create(
            -1, mqttQos, false, isRetain, topic, buffer, mqttProperties
        )
    }

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (javaClass != other?.javaClass) return false
        other as RetainedMessageRecord
        return topic == other.topic
    }

    override fun hashCode(): Int = topic.hashCode()
}
