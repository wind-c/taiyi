package com.wind.taiyi.verticles.ruleengine.script

import com.googlecode.aviator.Expression
import com.wind.taiyi.verticles.ruleengine.rule.RuleEvaluator
import io.vertx.core.json.JsonObject
import org.slf4j.LoggerFactory

class ScriptExprEvaluator(
    private val expression: Expression
) : RuleEvaluator {

    private val logger = LoggerFactory.getLogger(ScriptExprEvaluator::class.java)

    override fun evaluate(extData: JsonObject): Pair<Boolean, Map<String, Any?>?> {
        return try {
            // 准备执行环境
            val env = prepareEnvironment(extData)

            // 执行一体化AviatorScript表达式，表达式返回 [boolean, map] 或 [false, nil]
            val result = expression.execute(env)

            if ((result is Array<*> && result.size == 2) || (result is List<*> && result.size == 2)) {
                val matched = when (result) {
                    is Array<*> -> result[0] as? Boolean ?: false
                    is List<*> -> result[0] as? Boolean ?: false
                    else -> false
                }
                val output = if (matched) {
                    when (result) {
                        is Array<*> -> result[1] as? Map<String, Any?>
                        is List<*> -> result[1] as? Map<String, Any?>
                        else -> null
                    }
                } else null
                matched to output
            } else {
                // 兼容旧版本只返回boolean的表达式
                val matched = result as? Boolean ?: false
                matched to null
            }

        } catch (e: Exception) {
            logger.error("Failed to evaluate expression", e)
            false to null
        }
    }

    /**
     * 准备执行环境，将JSON数据转换为AviatorScript可访问的格式
     */
    private fun prepareEnvironment(data: JsonObject): Map<String, Any> {
        val env = mutableMapOf<String, Any>()

        // 展开所有字段到顶层，包括嵌套的JSON对象
        data.forEach { (key, value) ->
            env[key] = when (value) {
                is JsonObject -> value.map
                else -> value
            }
        }

        return env
    }

}
