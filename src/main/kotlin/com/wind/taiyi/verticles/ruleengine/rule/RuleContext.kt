package com.wind.taiyi.verticles.ruleengine.rule

import com.wind.taiyi.verticles.ruleengine.MqttEvent
import io.vertx.core.eventbus.EventBus
import io.vertx.core.json.JsonObject
import java.util.UUID

/**
 * 统一的规则执行上下文，贯穿整个规则引擎的核心载体
 * 传递 MQTT 事件、参数、执行状态，是解耦的核心载体
 */
data class RuleContext(
    val eventBus: EventBus,
    val clientId: String,
    val mqttEvent: MqttEvent,               // 替换 MqttMessage，使用 MqttEvent 体系
    val eventData: JsonObject,               // mqttEvent.toSqlContext() 的结果
    val ruleMessage: MutableMap<String, Any?>, // 规则评估后的输出（可被Action链修改）
    val executionId: String = UUID.randomUUID().toString(),
    val matchedRuleId: String = "",           // 匹配的规则ID
    var isSuccess: Boolean = true,
    var errorMsg: String? = null
)
