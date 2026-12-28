package com.wind.taiyi.verticles.ruleengine.sql

import com.wind.taiyi.common.GlobalConstant
import com.wind.taiyi.verticles.ruleengine.rule.RuleEvaluator
import org.apache.calcite.DataContext
import org.apache.calcite.DataContexts
import java.math.BigDecimal
import io.vertx.core.json.JsonObject
import org.slf4j.LoggerFactory
import java.util.Locale
import java.util.TimeZone

/**
 * SQL表达式评估器
 */
class SqlExprEvaluator(
    private val compiledWhereExpr: SqlRuleCompiler.CompiledExpression?,
    private val compiledSelectExprs: List<SqlRuleCompiler.CompiledExpression>,
    private val variables: List<String>,
    private val fieldNames: List<String>
) : RuleEvaluator {
    private val logger = LoggerFactory.getLogger(SqlExprEvaluator::class.java)

    override fun evaluate(extData: JsonObject): Pair<Boolean, Map<String, Any?>?> {
      val dataContext = createOptimizedDataContext(extData)
      val whereResult = evaluateWhereExpression(dataContext)
      val selectResults = if (whereResult) evaluateSelectExpressions(dataContext) else null

      return whereResult to selectResults
    }

    /**
     * 评估WHERE条件
     */
    private fun evaluateWhereExpression(dataContext: DataContext): Boolean {
      return try {
         compiledWhereExpr?.evaluateWithData(dataContext)
          ?.let { extractBooleanValue(it) }
          ?: true
      } catch (e: Exception) {
        logger.error("Failed to evaluate where expression", e)
        false
      }
    }

    /**
     * 评估SELECT字段和表达式
     */
    private fun evaluateSelectExpressions(dataContext: DataContext): Map<String, Any?> {
      val results = mutableMapOf<String, Any?>()
      fieldNames.forEachIndexed { index, name ->
        try {
          val result = compiledSelectExprs[index].evaluateWithData(dataContext)
          results[name] = extractValue(result)
        } catch (e: Exception) {
          logger.error("Failed to evaluate select expression for $name", e)
          results[name] = null
        }
      }

      return results
    }

    /**
     * 优化的 DataContext，使用数组存储避免闭包查找
     */
    private fun createOptimizedDataContext(extData: JsonObject): DataContext {
        val values = arrayOfNulls<Any>(variables.size)

        // 预填充所有变量值
        variables.forEachIndexed { index, variable ->
            values[index] = getVariableValue(extData, variable)
        }

        val currentTime = System.currentTimeMillis()
        val chinaTimeZone = TimeZone.getTimeZone("Asia/Shanghai")
        val chinaOffset = chinaTimeZone.getOffset(currentTime)
        val defaultOffset = TimeZone.getDefault().getOffset(currentTime)

        return DataContexts.of { name ->
            when {
                name.startsWith("?") -> name.substring(1).toIntOrNull()?.takeIf { it < values.size }?.let { values[it] }
                name in listOf("currentTimestamp", "localTimestamp") -> currentTime + chinaOffset
                name == "utcTimestamp" -> currentTime
                name == "sysTimestamp" -> currentTime + defaultOffset
                name == "timeZone" -> chinaTimeZone
                name == "locale" -> Locale.CHINA
                else -> null
            }
        }
    }

    /**
     * 获取变量值
     */
    private fun getVariableValue(extData: JsonObject, variable: String): Any? {
        val varPrefix = "${GlobalConstant.PAYLOAD_OBJ_NAME}."  //"payload_json."
        return when {
            GlobalConstant.TOP_LEVEL_FIELD_TYPES.contains(variable) -> extData.getValue(variable)
            variable.startsWith(varPrefix) -> {
                val nestedPath = variable.substring(varPrefix.length)  // 截取 temp 或 nested.temp
                getNestedValue(extData, nestedPath)
            }
            else -> extData.getValue(variable)
        }
    }

    /**
     * 提取嵌套字段值（如 payload_json.temp → 从 context.payload_json 中取 temp）
     * @param context 顶层上下文
     * @param nestedPath 嵌套路径（如 "temp" 或 "nested.temp"）
     * @return 嵌套字段值（无则返回 null）
     */
    private fun getNestedValue(context: JsonObject, nestedPath: String): Any? {
        return try {
            // 先获取根节点，非JsonObject直接返回null
            var current = context.getJsonObject(GlobalConstant.PAYLOAD_OBJ_NAME) ?: return null
            // 获取嵌套字段
            nestedPath.split(".").forEach { part ->
                // 路径不存在返回null；非JsonObject（叶子节点）直接返回值
                val nextNode = current.getValue(part) ?: return null
                if (nextNode !is JsonObject) return nextNode
                current = nextNode
            }
            // 路径遍历完毕，返回最终JsonObject
            current
        } catch (e: Exception) {
            logger.warn("Failed to extract nested field [rootKey=${GlobalConstant.PAYLOAD_OBJ_NAME}, nestedPath=$nestedPath]", e)
            null
        }
    }

    /**
     * 提取布尔值
     */
    private fun extractBooleanValue(value: Any?): Boolean {
        return when (value) {
            is Boolean -> value
            is String -> value.equals("true", ignoreCase = true)
            else -> false
        }
    }

    /**
     * 提取值
     */
    private fun extractValue(value: Any?): Any? {
        return when (value) {
            is Double -> {
                if (value == value.toLong().toDouble()) {
                    value.toLong().takeIf { it in Int.MIN_VALUE..Int.MAX_VALUE }?.toInt() ?: value
                }
                else value
            }
            is BigDecimal -> {
                value.takeIf { it.scale() == 0 && it.toLong() in Int.MIN_VALUE..Int.MAX_VALUE }
                  ?.toInt() ?: value
            }
            is Boolean, is String, is Number -> value // 基础类型直接返回
            null -> null
            else -> value.toString()
        }
    }

}
