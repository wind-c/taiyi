package com.wind.taiyi.verticles.ruleengine.sql

import com.wind.taiyi.verticles.ruleengine.rule.RuleCompiler
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import org.apache.calcite.DataContext
import org.apache.calcite.DataContexts
import org.apache.calcite.jdbc.JavaTypeFactoryImpl
import org.apache.calcite.rel.type.RelDataTypeFactory
import org.apache.calcite.rex.RexBuilder
import org.apache.calcite.rex.RexExecutable
import org.apache.calcite.rex.RexExecutorImpl
import org.apache.calcite.rex.RexNode
import org.apache.calcite.sql.SqlCall
import org.apache.calcite.sql.SqlIdentifier
import org.apache.calcite.sql.SqlLiteral
import org.apache.calcite.sql.SqlNode
import org.apache.calcite.sql.SqlSelect
import org.apache.calcite.sql.parser.SqlParseException
import org.apache.calcite.sql.parser.SqlParser
import org.slf4j.LoggerFactory

/**
 * Sql规则编译器
 */
class SqlRuleCompiler : RuleCompiler<SqlRule> {
    private val logger = LoggerFactory.getLogger(SqlRuleCompiler::class.java)
    private val typeFactory: RelDataTypeFactory = JavaTypeFactoryImpl()
    private val rexBuilder: RexBuilder = RexBuilder(typeFactory)

    /**
     * 封装编译后的表达式，支持快速数据绑定
     */
    class CompiledExpression(private val executable: RexExecutable) {
        fun evaluateWithData(dataContext: DataContext): Any? {
            executable.setDataContext(dataContext)
            return executable.execute()?.firstOrNull()
        }
    }

    /**
     * 编译规则为预编译的ParsedRule
     */
    override fun compile(config: RuleConfig): SqlRule? {

        try {
            // 解析SQL
            val sqlNode = try {
                SqlParser.create(config.script).parseQuery() as SqlSelect
            } catch (e: SqlParseException) {
                // 无效 SQL 属于配置错误，向上抛出（RuleFactory.create 用 runCatching 兜底），
                // 不能静默返回 null，否则错误规则会无声消失
                logger.error("Failed to parse SQL: ${config.script}", e)
                throw e
            } catch (e: Exception) {
                logger.error("Failed to parse SQL: ${config.script}", e)
                return null
            }

            // 提取表名
            val tableName = extractFirstLevelTableNames(sqlNode).firstOrNull()
                ?: "mqtt_events"

            // 提取SELECT字段和WHERE变量
            val selectFields = extractSelectFields(sqlNode)
            val selectVariables = getSelectVariables(selectFields)
            val fieldNames = getAliasOrFieldNames(selectFields)
            val whereVariables = getWhereVariables(sqlNode)

            // 合并变量并分配索引
            val allVariables = (selectVariables + whereVariables).distinct()
            val variableToIndex = allVariables.withIndex().associate { (index, variable) ->
                variable to index
            }

            // 转换WHERE表达式
            val whereRexNode = sqlNode.where?.let { where ->
                convertToRexNode(where, variableToIndex)
            }

            // 转换SELECT表达式
            val selectRexNodes = mutableListOf<Pair<String, RexNode>>()
            for (field in selectFields) {
                val expression = SqlParser.create(field.expression).parseExpression()
                val rexNode = convertToRexNode(expression, variableToIndex)
                selectRexNodes.add(Pair(field.alias ?: field.expression, rexNode))
            }

//            logger.debug("WHERE: ${whereRexNode.toString()}")
//            logger.debug("SELECT: ${selectRexNodes.joinToString(", ") { (alias, rexNode) -> "$alias: ${rexNode.toString()}" }}")

            // 编译后的表达式，不绑定具体数据
            val compiledWhereExpr = whereRexNode?.let { compileExpression(it) }
            val compiledSelectExprs = selectRexNodes.map { (_, rexNode) -> compileExpression(rexNode) }

            // 创建Sql表达式评估器
            val evaluator = SqlExprEvaluator(
                compiledWhereExpr = compiledWhereExpr,
                compiledSelectExprs = compiledSelectExprs,
                variables = allVariables,
                fieldNames = fieldNames
            )

            return SqlRule(
                config = config,
                tableName = tableName,
                selectFields = selectFields,
                evaluator = evaluator
            )
        } catch (e: SqlParseException) {
            // 解析失败已在上面记录日志，这里保持向上抛出
            throw e
        } catch (e: Exception) {
            logger.error("Failed to compile rule", e)
            return null
        }
    }

    /**
     * 将SqlNode转换为RexNode
     */
    private fun convertToRexNode(sqlNode: SqlNode, variableToIndex: Map<String, Int>): RexNode {
      return when (sqlNode) {
        is SqlLiteral -> convertLiteral(sqlNode)  // 处理字面量
        is SqlCall -> convertCall(sqlNode, variableToIndex) // 处理函数调用
        is SqlIdentifier -> convertIdentifier(sqlNode, variableToIndex) // 处理标识符
        else -> convertExpressionWithoutValidation(sqlNode, variableToIndex)
      }
    }

    /**
     * 预编译表达式，返回可重用的编译对象
     */
    private fun compileExpression(rexNode: RexNode): CompiledExpression {
      try {
        val rowType = typeFactory.builder().build()
        val executable = RexExecutorImpl.getExecutable(rexBuilder, listOf(rexNode), rowType)
        executable.setDataContext(DataContexts.EMPTY)
        return CompiledExpression(executable)
      } catch (e: Exception) {
        throw e
      }
    }

}