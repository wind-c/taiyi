package com.wind.taiyi.verticles.ruleengine.sql

import org.apache.calcite.sql.SqlCall
import org.apache.calcite.sql.SqlDynamicParam
import org.apache.calcite.sql.SqlIdentifier
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.SqlNode
import org.apache.calcite.sql.SqlSelect
import org.apache.calcite.sql.parser.SqlParserPos
import org.apache.calcite.sql.util.SqlShuttle

class VariableParameterizer : SqlShuttle() {
    private var paramIndex = 0
    private val aliases = mutableSetOf<String>()

  fun getParameterCount(): Int = paramIndex

    private val validTopLevelFields = setOf(
        "clientid", "topic", "qos", "retain", "timestamp", "node", "topic_filter"
    )

    private fun isValidVariable(name: String): Boolean {
        return validTopLevelFields.contains(name)
          || name.startsWith("payload_json.")
          || aliases.contains(name.lowercase())
    }

    override fun visit(call: SqlCall): SqlNode {
        if (call.kind == SqlKind.AS && call.operandCount() == 2) {
            val expression = call.operand<SqlNode>(0)
            val alias = call.operand<SqlIdentifier>(1)
            // 记录别名到集合中
            aliases.add(alias.toString().lowercase())
            val newExpression = expression.accept(this)
            return call.getOperator().createCall(
                SqlParserPos.ZERO,
                newExpression,
                alias
            )
        }
        return super.visit(call) ?: call
    }

    override fun visit(identifier: SqlIdentifier): SqlNode {
        val name = identifier.toString().lowercase()
        return if (isValidVariable(name) && !identifier.isStar) {
            SqlDynamicParam(paramIndex++, identifier.parserPosition)
        } else {
            identifier
        }
    }
}

fun buildParameterizedSql(sqlNode: SqlSelect): String {
    val parameterizer = VariableParameterizer()
    val rs = sqlNode.accept(parameterizer)
    return rs.toString()
}
