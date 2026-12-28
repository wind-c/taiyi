package com.wind.taiyi.verticles.ruleengine.rule

// 规则配置
data class RuleConfig(
    val ruleId: String,
    val name: String,
    val script: String, // SQL脚本或表达式脚本(AviatorScript)
    val actionIds: List<String>,
    val topicFilter: String = "#",
    val eventType: EventType = EventType.MESSAGE_PUBLISH,
    val conditionType: RuleConditionType = RuleConditionType.SQL, // 规则类型
    val enabled: Boolean = true,
    val priority: Int = 0,
    val description: String? = null
)

// 规则条件类型枚举
enum class RuleConditionType {
    SQL,
    SCRIPT
}

// 规则事件类型枚举
enum class EventType(string: String) {
    MESSAGE_PUBLISH("message.publish"),
    MESSAGE_RECEIVE("message.receive"),
    MESSAGE_ACK("message.ack"),
    MESSAGE_DROP("message.drop"),
    CLIENT_CONNECT("message.connect"),
    CLIENT_DISCONNECT("message.disconnect"),
    CLIENT_SUBSCRIBE("message.subscribe"),
    CLIENT_UNSUBSCRIBE("message.unsubscribe"),
    CLIENT_AUTH("message.auth"),
    CLIENT_ACL("message.acl");

    internal val usesTopicFilter: Boolean
        get() = this == MESSAGE_PUBLISH || this == MESSAGE_RECEIVE || this == CLIENT_SUBSCRIBE || this == CLIENT_UNSUBSCRIBE
}