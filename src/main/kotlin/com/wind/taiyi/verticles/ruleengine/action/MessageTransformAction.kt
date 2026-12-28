package com.wind.taiyi.verticles.ruleengine.action

import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.codec.MqttPropertiesJson
import com.wind.taiyi.verticles.ruleengine.MqttPublishEvent
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.rule.RuleContext
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.json.JsonObject
import org.slf4j.LoggerFactory

/**
 * 消息转换动作：将 MQTT 消息转换后发送到EventBus，重发布
 */
class MessageTransformAction(
    override val config: ActionConfig,
    private val connector: Connector
) : Action {
    override val type = ActionType.MESSAGE_TRANSFORM

    private val logger = LoggerFactory.getLogger(javaClass)

    private companion object {
        val EXCLUDE_FIELDS = setOf("client_id", "qos", "is_dup", "is_retain")
        const val DEFAULT_EVENT_BUS_ADDRESS = "message.transform"
        const val PAYLOAD_PREFIX = "payload."
    }

    override suspend fun <T> execute(context: RuleContext, previousResult: Result<T>?): Result<T> {
        val mqttEvent = context.mqttEvent as? MqttPublishEvent
            ?: return Result.failure(IllegalStateException("MQTT事件类型不匹配，无法转换"))

        return runCatching {
            // 1. 构建自定义Payload
            val customPayload = buildCustomPayload(context.ruleMessage)

            // 2. 构建发布消息
            val publishMessage = JsonPublishMessage(
                messageId = getFieldValue(context.ruleMessage, "message_id", 0),
                qosLevel = getFieldValue(context.ruleMessage, "qos", mqttEvent.qos),
                isDup = getFieldValue(context.ruleMessage, "is_dup", false),
                isRetain = getFieldValue(context.ruleMessage, "is_retain", mqttEvent.retain),
                topicName = config.actionParams["target"] ?: mqttEvent.topic,
                payload = customPayload.toBuffer().bytes,
                properties = null
            )

            // 3. 构建EventBus消息并发布
            val jsonMessage = JsonObject().apply {
                put("clientId", context.ruleMessage["client_id"] ?: context.clientId)
                put("publishMessage", publishMessage.toJson())
            }
            val eventBusAddress = config.actionParams["event_bus_address"] ?: DEFAULT_EVENT_BUS_ADDRESS
            // Use send + localOnly to ensure only the local node's consumer processes the transform,
            // avoiding duplicate republish across cluster nodes
            context.eventBus.send(eventBusAddress, jsonMessage, DeliveryOptions().setLocalOnly(true))

            context.isSuccess = true

            logger.debug("消息转换并发布到EventBus成功，地址：{}，客户端ID：{}", eventBusAddress, context.clientId)

            "Ok" as T
        }.onFailure { e ->
            context.isSuccess = false
            logger.error("消息转换失败", e)
        }
    }

    /**
     * 安全获取ruleMessage中的字段值，类型不匹配时返回默认值
     */
    private inline fun <reified R> getFieldValue(
        ruleMessage: Map<String, Any?>,
        fieldName: String,
        defaultValue: R
    ): R {
        return try {
            ruleMessage[fieldName] as? R ?: defaultValue
        } catch (e: Exception) {
            logger.warn("获取字段[$fieldName]值失败，使用默认值：{}", defaultValue, e)
            defaultValue
        }
    }

    /**
     * 构建自定义Payload：过滤保留字段 + 去除payload.前缀
     */
    private fun buildCustomPayload(ruleMessage: Map<String, Any?>): JsonObject {
        return JsonObject().apply {
            ruleMessage.forEach { (fieldName, value) ->
                // 跳过保留字段或空值
                if (EXCLUDE_FIELDS.contains(fieldName) || value == null) return@forEach

                // 处理字段名前缀
                val targetField = fieldName.removePrefix(PAYLOAD_PREFIX)
                // 仅存入Vert.x JSON支持的类型
                if (value is String || value is Number || value is Boolean || value is JsonObject || value is List<*>) {
                    put(targetField, value)
                } else {
                    logger.warn("字段[$fieldName]值类型[${value.javaClass.name}]不支持JSON序列化，已跳过")
                }
            }
        }
    }
}
