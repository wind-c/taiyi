package com.wind.taiyi.verticles.ruleengine.sql

import org.apache.calcite.sql.SqlIdentifier
import org.apache.calcite.sql.SqlSelect
import org.apache.calcite.sql.SqlCall
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.util.SqlShuttle
import org.apache.calcite.sql.SqlNode
import org.apache.calcite.sql.SqlNodeList
import org.apache.calcite.sql.SqlLiteral
import org.apache.calcite.sql.SqlDataTypeSpec
import org.apache.calcite.sql.SqlDynamicParam
import org.apache.calcite.sql.SqlIntervalQualifier

data class SelectField(
    val alias: String?,
    val expression: String,
    val variables: List<String> = emptyList() // 提取的变量variables
)

class SelectFieldExtractor : SqlShuttle() {
    private val fields = mutableListOf<SelectField>()

    override fun visit(call: SqlCall): SqlNode {
        if (call.kind == SqlKind.AS && call.operandCount() == 2) {
            val expression = call.operand<SqlNode>(0)
            val alias = call.operand<SqlIdentifier>(1)

            fields.add(SelectField(
                alias = alias.simple.lowercase().replace("`", ""),
                expression = normalizeSqlText(expression.toString()),
                variables = extractVariablesFromNode(expression)
            ))
            // AS 别名处理完毕，直接返回，避免重复处理子节点
            return call
        }

        // 非 AS 的顶层表达式（函数调用、算术表达式等）整体作为一个字段。
        // 不能递归子节点：否则 SELECT UPPER(clientid) 会被拆成 clientid。
        fields.add(SelectField(
            alias = null,
            expression = normalizeSqlText(call.toString()),
            variables = extractVariablesFromNode(call)
        ))
        return call
    }

    override fun visit(identifier: SqlIdentifier): SqlNode {
        // 只处理非星号标识符（解析出的 * 是 isStar=true 的空名标识符）
        if (!identifier.isStar) {
            fields.add(SelectField(
                alias = null,
                expression = normalizeSqlText(identifier.toString()),
                variables = extractVariablesFromNode(identifier)
            ))
        }
        return identifier
    }

    override fun visit(literal: SqlLiteral): SqlNode {
        // SELECT 'literal' / SELECT 1：字面量本身就是一个输出字段
        fields.add(SelectField(
            alias = null,
            expression = literal.toString(),
            variables = emptyList()
        ))
        return literal
    }

    override fun visit(param: SqlDynamicParam): SqlNode {
        // SELECT ?0（SqlDynamicParam.toString() 只有 "?"，不带索引）
        fields.add(SelectField(
            alias = null,
            expression = "?${param.index}",
            variables = emptyList()
        ))
        return param
    }

    /**
     * 从节点中提取变量（保持出现顺序）
     */
    private fun extractVariablesFromNode(node: SqlNode): List<String> {
        val variables = mutableListOf<String>()
        val extractor = object : SqlShuttle() {
            override fun visit(identifier: SqlIdentifier): SqlNode {
                if (!identifier.isStar) {
                    variables.add(identifier.toString().lowercase())
                }
                return identifier
            }
        }
        node.accept(extractor)
        return variables
    }

    // 必须实现的所有抽象方法
    override fun visit(type: SqlDataTypeSpec): SqlNode = type
    override fun visit(intervalQualifier: SqlIntervalQualifier): SqlNode = intervalQualifier
    override fun visit(nodeList: SqlNodeList): SqlNode {
        // 递归处理列表中的每个节点
        for (node in nodeList) {
            node.accept(this)
        }
        return nodeList
    }

    fun getFields(): List<SelectField> = fields
}

/**
 * 把 SQL 文本中的标识符/函数名转小写，但保留字符串字面量内容的大小写。
 *
 * 之前直接对整条表达式 lowercase()，导致 TRIM('  Hello World  ') 变成
 * trim('  hello world  ')，输出值被错误改写。
 */
private fun normalizeSqlText(text: String): String {
    val sb = StringBuilder(text.length)
    var inQuote = false
    var i = 0
    while (i < text.length) {
        val c = text[i]
        if (c == '\'') {
            sb.append(c)
            // SQL 中连续两个单引号表示一个字面量单引号
            if (inQuote && i + 1 < text.length && text[i + 1] == '\'') {
                sb.append('\'')
                i += 2
                continue
            }
            inQuote = !inQuote
            i++
            continue
        }
        sb.append(if (inQuote) c else c.lowercaseChar())
        i++
    }
    return sb.toString().replace("`", "")
}

// 使用方式
fun extractSelectFields(sqlSelect: SqlSelect): List<SelectField> {
    val extractor = SelectFieldExtractor()
    sqlSelect.selectList.accept(extractor)
    return extractor.getFields()
}

fun getSelectVariables(selectFields: List<SelectField>): List<String> {
    return selectFields.flatMap { it.variables }
}

fun getAlias(selectFields: List<SelectField>): List<String> {
    return selectFields.mapNotNull { it.alias }
}

fun getAliasOrFieldNames(selectFields: List<SelectField>): List<String> {
    return selectFields.map { it.alias?: it.expression}
}
