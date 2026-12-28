package com.wind.taiyi.codec

import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.mqtt.messages.MqttPublishMessage

/**
 * 适配序列化的 MQTT 发布消息 DTO
 */
data class ForyPublishMessage(
  val messageId: Int,
  val qosLevel: MqttQoS,
  val isDup: Boolean,
  val isRetain: Boolean,
  val topicName: String,
  val payload: ByteArray, // 字节数组
  val properties: Collection<MqttProperties.MqttProperty<*>>? = null
) {

  companion object {
    /**
     * 从 Vert.x MqttPublishMessage 转换（精准提取协议字段）
     */
    fun from(mqttMessage: MqttPublishMessage): ForyPublishMessage {
      val properties = mqttMessage.properties()
        ?.listAll()
        ?.takeIf { it.isNotEmpty() } // 空集合直接置为 null，减少冗余

      return ForyPublishMessage(
        messageId = mqttMessage.messageId(),
        qosLevel = mqttMessage.qosLevel(), // 直接复用枚举，无需手动转 int
        isDup = mqttMessage.isDup(),
        isRetain = mqttMessage.isRetain(),
        topicName = mqttMessage.topicName(),
        payload = mqttMessage.payload().bytes, // Buffer → 字节数组（序列化通用）
        properties = properties
      )
    }
  }

  /**
   * 转换回 Vert.x MqttPublishMessage（用于 MQTT 协议交互）
   * 严格遵循 MqttProperties 特殊处理规则（UserProperty/SubscriptionIdentifier 多值支持）
   */
  fun toMqttPublishMessage(): MqttPublishMessage {
    val buffer = Buffer.buffer(payload) // 字节数组 → Vert.x Buffer
    val mqttProperties = buildMqttProperties() // 构建 Netty 兼容的 MqttProperties

    return MqttPublishMessage.create(
      messageId,
      qosLevel,
      isDup,
      isRetain,
      topicName,
      buffer,
      mqttProperties
    )
  }

  private fun buildMqttProperties(): MqttProperties {
    if (properties.isNullOrEmpty()) {
      return MqttProperties.NO_PROPERTIES // 空属性直接返回常量，避免创建空对象
    }

    return MqttProperties().apply {
      properties.forEach { property ->
        add(property)
      }
    }
  }

  override fun equals(other: Any?): Boolean {
    if (this === other) return true
    if (javaClass != other?.javaClass) return false

    other as ForyPublishMessage

    if (messageId != other.messageId) return false
    if (qosLevel != other.qosLevel) return false
    if (isDup != other.isDup) return false
    if (isRetain != other.isRetain) return false
    if (topicName != other.topicName) return false
    if (!payload.contentEquals(other.payload)) return false // ByteArray 需用 contentEquals
    if (properties != other.properties) return false // Collection 自然支持 equals

    return true
  }

  override fun hashCode(): Int {
    var result = messageId
    result = 31 * result + qosLevel.hashCode()
    result = 31 * result + isDup.hashCode()
    result = 31 * result + isRetain.hashCode()
    result = 31 * result + topicName.hashCode()
    result = 31 * result + payload.contentHashCode() // ByteArray 专用哈希方法
    result = 31 * result + (properties?.hashCode() ?: 0)
    return result
  }
}
