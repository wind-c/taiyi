package com.wind.taiyi.verticles.ruleengine.sql

import org.apache.calcite.sql.SqlIdentifier
import org.apache.calcite.sql.util.SqlShuttle
import org.apache.calcite.sql.SqlNode
import org.apache.calcite.sql.SqlSelect

class WhereVariableExtractor : SqlShuttle() {
    private val variables = mutableSetOf<String>()

    override fun visit(identifier: SqlIdentifier): SqlNode {
        variables.add(identifier.toString().lowercase())
        return identifier
    }

    fun getVariables(): Set<String> = variables
}

/**
 * 提取 WHERE 语句中的变量
 * @param sqlNode SQL节点
 * @param aliasToExpressionMap 字段别名到表达式的映射表
 * @return 提取到的变量列表
 */
fun getWhereVariables(sqlNode: SqlSelect): Set<String> {
    return sqlNode.where?.let { where ->
        WhereVariableExtractor().apply { where.accept(this) }
          .getVariables()
    } ?: emptySet()
}
