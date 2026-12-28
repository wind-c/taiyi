package com.wind.taiyi.verticles.ruleengine.sql

import com.wind.taiyi.verticles.ruleengine.rule.Rule
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import com.wind.taiyi.verticles.ruleengine.rule.RuleEvaluator
import io.vertx.core.json.JsonObject

data class SqlRule(
    override val config: RuleConfig,
    val tableName: String,
    val selectFields: List<SelectField>,
    val evaluator: RuleEvaluator
) : Rule {

    override fun evaluate(data: JsonObject): Pair<Boolean, Map<String, Any?>?> {
        return evaluator.evaluate(data)
    }

}