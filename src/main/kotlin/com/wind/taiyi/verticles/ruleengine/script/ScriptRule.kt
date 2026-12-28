package com.wind.taiyi.verticles.ruleengine.script

import com.wind.taiyi.verticles.ruleengine.rule.Rule
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import io.vertx.core.json.JsonObject

// 脚本规则
data class ScriptRule(
    override val config: RuleConfig,
    private val scriptEvaluator: ScriptExprEvaluator
) : Rule {

    override fun evaluate(data: JsonObject): Pair<Boolean, Map<String, Any?>?> {
        return scriptEvaluator.evaluate(data)
    }

}