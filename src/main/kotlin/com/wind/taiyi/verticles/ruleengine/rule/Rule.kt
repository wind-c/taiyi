package com.wind.taiyi.verticles.ruleengine.rule

import io.vertx.core.json.JsonObject

// 统一规则接口
interface Rule {
    val config: RuleConfig
    // 评估规则是否匹配
    fun evaluate(data: JsonObject): Pair<Boolean, Map<String, Any?>?>
}
