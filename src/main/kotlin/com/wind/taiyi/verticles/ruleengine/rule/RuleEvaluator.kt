package com.wind.taiyi.verticles.ruleengine.rule

import io.vertx.core.json.JsonObject

interface RuleEvaluator {
    fun evaluate(extData: JsonObject): Pair<Boolean, Map<String, Any?>?>
}