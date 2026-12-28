package com.wind.taiyi.verticles.ruleengine.sql

import org.apache.calcite.sql.SqlIdentifier
import org.apache.calcite.sql.SqlSelect
import org.apache.calcite.sql.util.SqlShuttle
import org.apache.calcite.sql.SqlNode
import org.apache.calcite.sql.SqlCall
import org.apache.calcite.sql.SqlKind

class TableNameExtractor : SqlShuttle() {
    private val tableNames = mutableSetOf<String>()

    override fun visit(identifier: SqlIdentifier): SqlNode {
        // 只在 FROM 子句中收集一级表名，且不是别名
        if (identifier.names.size == 1 && isNotAlias(identifier)) {
            tableNames.add(identifier.toString().lowercase())
        }
        return identifier
    }

    override fun visit(call: SqlCall): SqlNode {
        // 检测是否进入 FROM 子句
        if (call.kind == SqlKind.AS) {
            // AS 调用中的第一个操作数是真实表名，第二个是别名
            val table = call.operand<SqlNode>(0)
            if (table is SqlIdentifier && table.names.size == 1) {
                tableNames.add(table.toString().lowercase())
            }
            // 不递归访问 AS 的子节点，避免收集别名
            return call
        }

        // 递归处理其他调用
        call.operandList.forEach { operand ->
            operand?.accept(this)
        }

        return call
    }

    private fun isNotAlias(identifier: SqlIdentifier): Boolean {
        // 简单的启发式方法：真实表名通常不是单个字母
        // 更准确的方法需要分析父节点上下文
        return identifier.toString().length > 1
    }

    fun getTableNames(): Set<String> = tableNames
}

// 使用方式
fun extractFirstLevelTableNames(sqlSelect: SqlSelect): Set<String> {
    val extractor = TableNameExtractor()
    sqlSelect.from?.accept(extractor)
    return extractor.getTableNames()
}
