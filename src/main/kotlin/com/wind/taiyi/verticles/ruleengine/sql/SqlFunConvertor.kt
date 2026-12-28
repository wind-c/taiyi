package com.wind.taiyi.verticles.ruleengine.sql

import com.wind.taiyi.common.GlobalConstant.TOP_LEVEL_FIELD_TYPES
import org.apache.calcite.avatica.util.TimeUnit
import org.apache.calcite.avatica.util.TimeUnitRange
import org.apache.calcite.jdbc.JavaTypeFactoryImpl
import org.apache.calcite.rel.type.RelDataTypeFactory
import org.apache.calcite.rex.RexBuilder
import org.apache.calcite.rex.RexLiteral
import org.apache.calcite.rex.RexNode
import org.apache.calcite.sql.SqlCall
import org.apache.calcite.sql.SqlIdentifier
import org.apache.calcite.sql.SqlIntervalQualifier
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.SqlLiteral
import org.apache.calcite.sql.SqlNode
import org.apache.calcite.sql.SqlNodeList
import org.apache.calcite.sql.`fun`.SqlBetweenOperator
import org.apache.calcite.sql.`fun`.SqlCase
import org.apache.calcite.sql.`fun`.SqlStdOperatorTable
import org.apache.calcite.sql.`fun`.SqlTrimFunction
import org.apache.calcite.sql.parser.SqlParserPos
import org.apache.calcite.sql.type.SqlTypeName
import org.apache.calcite.sql.type.SqlTypeUtil
import org.apache.calcite.util.NlsString
import java.math.BigDecimal

private val typeFactory: RelDataTypeFactory = JavaTypeFactoryImpl()
private val rexBuilder: RexBuilder = RexBuilder(JavaTypeFactoryImpl())

fun convertExpressionWithoutValidation(sqlNode: SqlNode, variableToIndex: Map<String, Int>): RexNode {
    return when (sqlNode) {
        is SqlLiteral -> convertLiteral(sqlNode)
        is SqlCall -> convertCall(sqlNode, variableToIndex)
        is SqlIdentifier -> convertIdentifier(sqlNode, variableToIndex)
        else -> rexBuilder.makeLiteral(sqlNode.toString())
    }
}

fun convertLiteral(literal: SqlLiteral): RexNode {
    return when (literal.typeName) {
        SqlTypeName.DECIMAL ->
            rexBuilder.makeExactLiteral(literal.value as BigDecimal)
        SqlTypeName.BOOLEAN ->
            rexBuilder.makeLiteral(literal.booleanValue())
        SqlTypeName.INTEGER, SqlTypeName.BIGINT ->
            rexBuilder.makeExactLiteral(BigDecimal.valueOf(literal.value as Long))
        SqlTypeName.FLOAT, SqlTypeName.DOUBLE ->
            rexBuilder.makeApproxLiteral(BigDecimal.valueOf(literal.value as Double))
        SqlTypeName.NULL ->
            rexBuilder.makeNullLiteral(typeFactory.createSqlType(SqlTypeName.NULL))
        SqlTypeName.CHAR, SqlTypeName.VARCHAR -> {
            val nlsString = literal.getValueAs(NlsString::class.java)
            // 带引号的字面量就是字符串，不能因为“看起来像数字”就转成数值：
            // 否则 '001' 会变成 1，CONCAT_WS('-', 'sensor', 'temp', '001')
            // 会拼出 sensor-temp-1。数值上下文由 coerce*Operands 显式转换。
            rexBuilder.makeCharLiteral(nlsString)
      }
      else -> rexBuilder.makeLiteral(literal.toString())
    }
}

fun convertIdentifier(identifier: SqlIdentifier, variableToIndex: Map<String, Int>): RexNode {
    val fieldName = identifier.toString().lowercase()
    // Handle system functions without parentheses
    when (fieldName.uppercase()) {
        "CURRENT_TIMESTAMP" -> {
            val timestampType = typeFactory.createSqlType(SqlTypeName.TIMESTAMP)
            val currentTsCall = rexBuilder.makeCall(SqlStdOperatorTable.CURRENT_TIMESTAMP)
            return rexBuilder.ensureType(timestampType, currentTsCall, true)
        }
        "CURRENT_DATE" -> {
            val dateType = typeFactory.createSqlType(SqlTypeName.DATE)
            val currentDateCall = rexBuilder.makeCall(SqlStdOperatorTable.CURRENT_DATE)
            return rexBuilder.ensureType(dateType, currentDateCall, true)
        }
        "CURRENT_TIME" -> {
            val timeType = typeFactory.createSqlType(SqlTypeName.TIME)
            val currentTimeCall = rexBuilder.makeCall(SqlStdOperatorTable.CURRENT_TIME)
            return rexBuilder.ensureType(timeType, currentTimeCall, true)
        }
    }

    val sqlType = when {
        TOP_LEVEL_FIELD_TYPES.keys.contains(fieldName) -> TOP_LEVEL_FIELD_TYPES[fieldName]
        fieldName.startsWith("payload_json.") -> SqlTypeName.ANY
        else -> SqlTypeName.ANY
    }
    val index = variableToIndex[fieldName] ?: 0
    // 直接返回动态参数
    return rexBuilder.makeDynamicParam(typeFactory.createSqlType(sqlType), index)  //表示运行时才能确定值和类型的参数
}

fun convertCall(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
//    println("Debug: call.operator = ${call.operator}")
//    println("Debug: call.operandList = ${call.operandList}")

    when (call.operator.name) {
        // 数值计算函数转换
        "ABS" -> return convertAbs(call, variableToIndex)
        "ROUND" -> return convertRound(call, variableToIndex)
        "MOD" -> return convertMod(call, variableToIndex)
        "FLOOR" -> return convertFloor(call, variableToIndex)
        "SQRT" -> return convertSqrt(call, variableToIndex)
        "SIGN" -> return convertSign(call, variableToIndex)
        "POWER" -> return convertPower(call, variableToIndex)
        "CEIL" -> return convertCeil(call, variableToIndex)
        "TRUNCATE" -> return convertTruncate(call, variableToIndex)
        // 字符串处理函数转换
        "COALESCE" -> return convertCoalesce(call, variableToIndex)
        "NULLIF" -> return convertNullIf(call, variableToIndex)
        "CASE" -> return convertCase (call, variableToIndex)
        "LOWER" -> return convertLower(call, variableToIndex)
        "UPPER" -> return convertUpper(call, variableToIndex)
        "CONCAT" -> return convertConcat(call, variableToIndex)
        "SUBSTRING" -> return convertSubstring(call, variableToIndex)
        "LENGTH" -> return convertLength(call, variableToIndex)
        "CHAR_LENGTH" -> return convertLength(call, variableToIndex)
        "CHARACTER_LENGTH" -> return convertLength(call, variableToIndex)
        "TRIM" -> return convertTrim(call, variableToIndex)
        "LTRIM" -> return convertLtrim(call, variableToIndex)
        "RTRIM" -> return convertRtrim(call, variableToIndex)
        "POSITION" -> return convertPosition(call, variableToIndex)
        "REPLACE" -> return convertReplace(call, variableToIndex)
        "LEFT" -> return convertLeft(call, variableToIndex)
        "RIGHT" -> return convertRight(call, variableToIndex)
        "CONCAT_WS" -> return convertConcatWs(call, variableToIndex)
        // 包含逻辑符转换
        "IN" -> return convertIn(call, variableToIndex, isNotIn = false)
        "NOT IN" -> return convertIn(call, variableToIndex, isNotIn = true)
        // 日期时间转换函数
        "FROM_UNIXTIME" -> return convertFromUnixTime(call, variableToIndex)
        "UNIX_TIMESTAMP" -> return convertUnixTimestamp(call, variableToIndex)
        "DATE_FORMAT" -> return convertDateFormat(call, variableToIndex)
        "CURRENT_DATE" -> return convertCurrentDate(call, variableToIndex)
        "CURRENT_TIME" -> return convertCurrentTime(call, variableToIndex)
        "CURRENT_TIMESTAMP" -> return convertCurrentTimestamp(call, variableToIndex)
        "TO_DATE" -> return convertToDate(call, variableToIndex)
        "TO_TIMESTAMP" -> return convertToTimestamp(call, variableToIndex)
        "EXTRACT" -> return convertExtract(call, variableToIndex)
        "DATE_ADD" -> return convertDateAdd(call, variableToIndex)
        "DATE_DIFF" -> return convertDateDiff(call, variableToIndex)
    }

    // BETWEEN 的特殊处理
    if (call.operator is SqlBetweenOperator) {
        return convertBetween(call, variableToIndex)
    }

    // 默认处理
    val coercedOperands = call.operandList.map {
        convertExpressionWithoutValidation(it, variableToIndex)
    }.let {
        // 应用类型强制转换
        when {
            call.operator.kind.belongsTo(SqlKind.BINARY_COMPARISON) -> {
                coerceComparisonOperands(it)
            }
            call.operator.kind.belongsTo(SqlKind.BINARY_ARITHMETIC) -> {
                coerceArithmeticOperands(it)
            }
            else -> it
        }
    }

    return rexBuilder.makeCall(call.operator, coercedOperands)
}

private fun coerceComparisonOperands(operands: List<RexNode>): List<RexNode> {
    if (operands.size < 2) return operands

    val leftType = operands[0].type
    val rightType = operands[1].type

    // 检查是否为字符串数字 vs 数字的比较
    val commonType = when {
        SqlTypeUtil.isString(leftType) && isNumericString(operands[0]) -> {
            // 左边是数字字符串，转换为右边类型
            rightType
        }
        SqlTypeUtil.isString(rightType) && isNumericString(operands[1]) -> {
            // 右边是数字字符串，转换为左边类型
            leftType
        }
        else -> {
            when {
                SqlTypeUtil.isString(leftType) && SqlTypeUtil.isNumeric(rightType) -> rightType
                SqlTypeUtil.isNumeric(leftType) && SqlTypeUtil.isString(rightType) -> leftType
                else -> leftType
            }
        }
    }

    return operands.map { operand ->
        if (operand.type != commonType) {
            rexBuilder.ensureType(commonType, operand, true)
        } else {
            operand
        }
    }
}

/**
 * 强制转换算术操作数为兼容类型
 */
private fun coerceArithmeticOperands(operands: List<RexNode>): List<RexNode> {
    if (operands.size < 2) return operands

    // 找到最通用的数值类型
    val numericType = if (operands.any { it.type.sqlTypeName in listOf(SqlTypeName.DOUBLE, SqlTypeName.FLOAT, SqlTypeName.DECIMAL) }) {
      typeFactory.createSqlType(SqlTypeName.DOUBLE)
    } else {
      typeFactory.createSqlType(SqlTypeName.INTEGER)
    }

    return operands.map { operand ->
        if (SqlTypeUtil.isNumeric(operand.type) || SqlTypeUtil.isCharacter(operand.type)) {
            rexBuilder.makeCast(numericType, operand, true, false)
        } else {
            operand
        }
    }
}

private fun isNumericString(node: RexNode): Boolean {
    if (node is RexLiteral && SqlTypeUtil.isCharacter(node.type)) {
        val value = node.getValueAs(String::class.java)?: ""
        return value.matches(Regex("-?\\d+")) || value.matches(Regex("-?\\d*\\.\\d+"))
    }
    return false
}

/**
 * 判断 RexNode 是否为 0（支持常量和字面量）
 */
private fun isZero(node: RexNode): Boolean {
    if (node is RexLiteral) {
        val value = node.value
        return when (value) {
            is Number -> value.toInt() == 0
            else -> false
        }
    }
    // 若为变量（如 $t0），可在运行时校验（见下文）
    return false
}

/**
 * 判断 RexNode 是否为负数（支持常量和字面量）
 */
private fun isNegative(node: RexNode): Boolean {
    if (node is RexLiteral) {
        val value = node.value
        return when (value) {
            is Number -> value.toDouble() < 0
            else -> false
        }
    }
    // 变量在运行时校验
    return false
}

/**
 * 判断是否为空字符串字面量（包括 '' 和 null 转换的空）
 */
private fun isEmptyString(node: RexNode): Boolean {
    return when (node) {
        is RexLiteral -> node.value?.toString().isNullOrEmpty() || node.toString() == "''"
        else -> false
    }
}

/**
 * 检测 RexNode 是否为 NULL 字面量
 */
private fun isNullOperand(node: RexNode): Boolean {
    return when {
        node is RexLiteral -> node.value == null
        node.toString().equals("NULL", ignoreCase = true) -> true
        else -> false
    }
}

// 取模函数 MOD(n, m)
private fun convertMod(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operands = call.operandList.map { convertExpressionWithoutValidation(it, variableToIndex) }
    if (isZero(operands[1])) {
        // 除数为 0，返回 NULL
        return rexBuilder.makeNullLiteral(typeFactory.createSqlType(SqlTypeName.INTEGER))
    }
    return rexBuilder.makeCall(SqlStdOperatorTable.MOD, *operands.toTypedArray())
}

// 向下取整函数 FLOOR(n)
private fun convertFloor(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operand = call.operandList.map { convertExpressionWithoutValidation(it, variableToIndex) }.first()
    return rexBuilder.makeCall(SqlStdOperatorTable.FLOOR, operand)
}

// 平方根函数 SQRT(n)
private fun convertSqrt(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operand = call.operandList.map { convertExpressionWithoutValidation(it, variableToIndex) }.first()
    val doubleType = typeFactory.createSqlType(SqlTypeName.DOUBLE)
    if (isNegative(operand)) {
        // 负数，返回 NULL
        return rexBuilder.makeNullLiteral(doubleType)
    }
    // 核心：用 POWER(x, 0.5) 替代 SQRT(x)——因为 Calcite 能翻译 POWER
    val half = rexBuilder.makeLiteral(0.5, doubleType, true)
    return rexBuilder.makeCall(SqlStdOperatorTable.POWER, operand, half)
}

// 符号函数 SIGN(n)
private fun convertSign(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operand = call.operandList.map { convertExpressionWithoutValidation(it, variableToIndex) }.first()
    return rexBuilder.makeCall(SqlStdOperatorTable.SIGN, operand)
}

// 幂函数 POWER(n, m)（也支持 POW 别名）
private fun convertPower(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operands = call.operandList.map { convertExpressionWithoutValidation(it, variableToIndex) }
    return rexBuilder.makeCall(SqlStdOperatorTable.POWER, *operands.toTypedArray())
}

/**
 * 转换数值 CEIL/CEILING 函数：CEIL(number) / CEILING(number)
 * 向上取整，返回大于等于数值的最小整数
 */
private fun convertCeil(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    // 转换操作数为 RexNode（仅需单个数值参数）
    val operands = call.operandList.map { convertExpressionWithoutValidation(it, variableToIndex) }
    val numericType = typeFactory.createSqlType(SqlTypeName.DOUBLE)

    // 处理参数（兜底：空参数返回 0）
    val numberOperand = operands.firstOrNull() ?: rexBuilder.makeLiteral(0.0, numericType, true)

    // 类型转换：确保为数值类型（DOUBLE）
    val coercedNumber = rexBuilder.makeCast(numericType, numberOperand, true, false)

    // 构建 Calcite 原生 CEIL 函数调用（SqlStdOperatorTable.CEIL 已支持）
    return rexBuilder.makeCall(
      SqlStdOperatorTable.CEIL,
      coercedNumber
    )
}

/**
* 转换数值 TRUNC/TRUNCATE 函数：TRUNC(number [, decimals])
* 功能：截断数值到指定小数位数，不四舍五入（默认截断为整数）
* 兼容：TRUNC(3.1415) → 3；TRUNC(3.1415, 2) → 3.14；TRUNC(3.1415, -1) → 0
*/
private fun convertTruncate(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    // 转换操作数为 RexNode（number: 目标数值，decimals: 小数位数，可选）
    val operands = call.operandList.map { convertExpressionWithoutValidation(it, variableToIndex) }
    val doubleType = typeFactory.createSqlType(SqlTypeName.DOUBLE)
    val intType = typeFactory.createSqlType(SqlTypeName.INTEGER)

    // 处理参数（number 必选，decimals 可选，默认 0）
    val numberOperand = operands.getOrNull(0) ?: rexBuilder.makeLiteral(0.0, doubleType, true)
    val decimalsOperand = operands.getOrNull(1) ?: rexBuilder.makeLiteral(0, intType, true)

    // 类型转换：确保数值为 DOUBLE，位数为 INTEGER
    val coercedNumber = rexBuilder.makeCast(doubleType, numberOperand, true, false)
    val coercedDecimals = rexBuilder.makeCast(intType, decimalsOperand, true, false)

    // 构建 TRUNC 逻辑：复用 Calcite 的数学函数实现
    // 逻辑：TRUNC(n, d) = ROUND(n - 0.5 * SIGN(n) * 10^(-d), d)（简化版，直接调用 Calcite 原生 TRUNC）
    return rexBuilder.makeCall(
      SqlStdOperatorTable.TRUNCATE,
      coercedNumber,
      coercedDecimals
    )
}

/**
 * 转换 COALESCE 函数
 */
private fun convertCoalesce(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operands = call.operandList.map { convertExpressionWithoutValidation(it, variableToIndex) }
    return rexBuilder.makeCall(SqlStdOperatorTable.COALESCE, *operands.toTypedArray())
}

/**
 * 转换 NULLIF 函数：NULLIF(expr1, expr2)
 * 如果 expr1 = expr2 则返回 NULL，否则返回 expr1
 * 等价于 CASE WHEN expr1 = expr2 THEN NULL ELSE expr1 END
 */
private fun convertNullIf(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operands = call.operandList.map { convertExpressionWithoutValidation(it, variableToIndex) }
    if (operands.size != 2) {
        throw IllegalArgumentException("NULLIF function requires exactly 2 arguments")
    }

    // 转换为 CASE 表达式以避免代码生成问题
    // NULLIF(a, b) → CASE WHEN a = b THEN NULL ELSE a END
    val equalsCondition = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, operands[0], operands[1])
    val nullLiteral = rexBuilder.makeNullLiteral(operands[0].type)

    return rexBuilder.makeCall(
        SqlStdOperatorTable.CASE,
        equalsCondition,
        nullLiteral,
        operands[0]
    )
}

/**
 * 转换 LOWER 函数
 */
private fun convertLower(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operand = convertExpressionWithoutValidation(call.operandList[0], variableToIndex)
    val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)
    val coercedOperand = rexBuilder.makeCast(varcharType, operand, true, false)
    return rexBuilder.makeCall(SqlStdOperatorTable.LOWER, coercedOperand)
}

/**
 * 转换 UPPER 函数
 */
private fun convertUpper(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operand = convertExpressionWithoutValidation(call.operandList[0], variableToIndex)
    val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)
    val coercedOperand = rexBuilder.makeCast(varcharType, operand, true, false)
    return rexBuilder.makeCall(SqlStdOperatorTable.UPPER, coercedOperand)
}

/**
 * 转换 CONCAT 函数
 */
private fun convertConcat(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operands = call.operandList.map {
        val operand = convertExpressionWithoutValidation(it, variableToIndex)
        val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)
        rexBuilder.makeCast(varcharType, operand, true, false)
    }

    // 多参数拆解为嵌套的二元 CONCAT（||）调用
    return if (operands.size > 2) {
        operands.reduce { acc, operand ->
            rexBuilder.makeCall(SqlStdOperatorTable.CONCAT, acc, operand)
        }
    } else {
        // 2个及以下参数直接调用
        rexBuilder.makeCall(SqlStdOperatorTable.CONCAT, operands)
    }
}

/**
 * 转换 SUBSTRING 函数（兼容 SQL 标准语法和扩展语法）
 */
private fun convertSubstring(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    // 转换所有操作数并做类型校验
    val operands = call.operandList.map { convertExpressionWithoutValidation(it, variableToIndex) }
    // 处理操作数：确保第一个操作数是字符串（VARCHAR），后两个是整数（INTEGER）
    val stringOperand = operands[0].let {
        val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)
        rexBuilder.makeCast(varcharType, it, true, false)
    }
    // 处理起始位置（第二个操作数，SQL 标准中起始索引为 1）
    val startOperand = operands.getOrNull(1)?.let {
        val intType = typeFactory.createSqlType(SqlTypeName.INTEGER)
        rexBuilder.makeCast(intType, it, true, false)
    } ?: rexBuilder.makeExactLiteral(BigDecimal.ONE)  // 缺省起始位置为 1
    // 处理长度（第三个操作数，可选，缺省时取到末尾）
    val lengthOperand = operands.getOrNull(2)?.let {
        val intType = typeFactory.createSqlType(SqlTypeName.INTEGER)
        rexBuilder.makeCast(intType, it, true, false)
    }
    // 构建 SUBSTRING 调用：Calcite 支持两种方式（根据操作数数量）
    return if (lengthOperand != null) {
        // 有长度参数：SUBSTRING(string, start, length)
        rexBuilder.makeCall(SqlStdOperatorTable.SUBSTRING, stringOperand, startOperand, lengthOperand)
    } else {
        // 无长度参数：SUBSTRING(string, start)（取到末尾）
        rexBuilder.makeCall(SqlStdOperatorTable.SUBSTRING, stringOperand, startOperand)
    }
}

/**
 * 转换 LENGTH 函数（可选：返回字节数，兼容 MySQL 习惯）
 */
/**
 * 转换长度相关函数：兼容 CHAR_LENGTH、CHARACTER_LENGTH、LENGTH
 * 1. CHAR_LENGTH/CHARACTER_LENGTH：直接映射到 Calcite 原生运算符（返回字符数）
 * 2. LENGTH：默认映射到 CHAR_LENGTH（返回字符数），可配置为映射到 OCTET_LENGTH（返回字节数，兼容 MySQL）
 */
private fun convertLength(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    // 转换并校验操作数：仅需处理第一个（也是唯一的）操作数
    val operand = convertExpressionWithoutValidation(call.operandList[0], variableToIndex)
    // 强制转换为 VARCHAR 类型（确保输入是字符串，避免非字符串类型导致的执行错误）
    val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)
    val coercedOperand = rexBuilder.makeCast(varcharType, operand, true, false)

    // 根据函数名选择对应的 Calcite 运算符
    val operator = when (call.operator.name.uppercase()) {
        // 直接使用 Calcite 原生的 CHARACTER_LENGTH 运算符
        "CHARACTER_LENGTH" -> SqlStdOperatorTable.CHARACTER_LENGTH
        // 直接使用 Calcite 原生的 CHAR_LENGTH 运算符
        "CHAR_LENGTH" -> SqlStdOperatorTable.CHAR_LENGTH
        // LENGTH 函数：根据配置映射到 CHAR_LENGTH（字符数）或 OCTET_LENGTH（字节数）
        "LENGTH" -> SqlStdOperatorTable.CHAR_LENGTH
        // 兜底：默认使用 CHAR_LENGTH
        else -> SqlStdOperatorTable.CHAR_LENGTH
    }

    // 构建函数调用并返回
    return rexBuilder.makeCall(operator, coercedOperand)
}

private fun convertCase(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    if (call !is SqlCase) {
        // 如果不是 SqlCase，使用通用处理
        val operands = call.operandList.filterNotNull().map {
            convertExpressionWithoutValidation(it, variableToIndex)
        }
        return rexBuilder.makeCall(call.operator, operands)
    }

    val exprList = mutableListOf<RexNode>()

    // 分别处理每个 WHEN 和 THEN 对
    for (i in 0 until call.whenOperands.size) {
        val whenExpr = convertExpressionWithoutValidation(call.whenOperands[i], variableToIndex)
        val thenExpr = convertExpressionWithoutValidation(call.thenOperands[i], variableToIndex)

        // 确保 WHEN 条件保持布尔类型
        if (whenExpr.type.sqlTypeName != SqlTypeName.BOOLEAN) {
            // 如果不是布尔类型，尝试转换
            val booleanType = typeFactory.createSqlType(SqlTypeName.BOOLEAN)
            exprList.add(rexBuilder.makeCast(booleanType, whenExpr, true, false))
        } else {
            exprList.add(whenExpr)
        }

        // THEN 结果转换为字符串
        val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)
        exprList.add(rexBuilder.makeCast(varcharType, thenExpr, true, false))
    }

    // 处理 ELSE 子句
    call.elseOperand?.let {
        val elseExpr = convertExpressionWithoutValidation(it, variableToIndex)
        val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)
        exprList.add(rexBuilder.makeCast(varcharType, elseExpr, true, false))
    }

    return rexBuilder.makeCall(call.operator, exprList)
}

private fun convertAbs(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operand = convertExpressionWithoutValidation(call.operandList[0], variableToIndex)
    // 确保操作数是数值类型
    val numericType = when {
        SqlTypeUtil.isNumeric(operand.type) && operand.type.sqlTypeName != SqlTypeName.ANY -> operand.type
        else -> typeFactory.createSqlType(SqlTypeName.DOUBLE)
    }
    val coercedOperand = rexBuilder.makeCast(numericType, operand, true, false)
    return rexBuilder.makeCall(SqlStdOperatorTable.ABS, coercedOperand)
}

private fun convertRound(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    // 转换第一个参数：待四舍五入的数值
    val valueOperand = convertExpressionWithoutValidation(call.operandList[0], variableToIndex)
    // 转换第二个参数：保留的小数位数（默认为0）
    val scaleOperand = if (call.operandList.size > 1) {
        convertExpressionWithoutValidation(call.operandList[1], variableToIndex)
    } else {
        // 若未指定小数位数，默认使用0
        rexBuilder.makeLiteral(0, typeFactory.createSqlType(SqlTypeName.INTEGER), true)
    }

    // 确保数值参数为 numeric 类型
    val numericType = when {
        SqlTypeUtil.isNumeric(valueOperand.type) -> valueOperand.type
        else -> typeFactory.createSqlType(SqlTypeName.DOUBLE)
    }
    val coercedValue = rexBuilder.makeCast(numericType, valueOperand, true, false)

    // 确保小数位数为整数类型
    val integerType = typeFactory.createSqlType(SqlTypeName.INTEGER)
    val coercedScale = rexBuilder.makeCast(integerType, scaleOperand, true, false)

    // 构建ROUND函数调用
    return rexBuilder.makeCall(SqlStdOperatorTable.ROUND, coercedValue, coercedScale)
}

/**
 * 转换 BETWEEN 操作符为比较表达式
 */
private fun convertBetween(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    // x被比较的值, y下界, z上界
    val (x, y, z) = call.operandList.map { convertExpressionWithoutValidation(it, variableToIndex) }

    // BETWEEN 等价于 x >= y AND x <= z
    val ge = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, x, y)
    val le = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, x, z)

    return rexBuilder.makeCall(SqlStdOperatorTable.AND, ge, le)
}

/**
 * 转换 LEFT 函数：LEFT(string, n) → SUBSTRING(string FROM 1 FOR n)
 */
private fun convertLeft(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val strOperand = convertExpressionWithoutValidation(call.operandList[0], variableToIndex)
    val nOperand = convertExpressionWithoutValidation(call.operandList[1], variableToIndex)

    val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)
    val intType = typeFactory.createSqlType(SqlTypeName.INTEGER)

    // 类型转换
    val coercedStr = rexBuilder.makeCast(varcharType, strOperand, true, false)
    val coercedN = rexBuilder.makeCast(intType, nOperand, true, false)

    // 构建 SUBSTRING(string, 1, n)
    return rexBuilder.makeCall(
      SqlStdOperatorTable.SUBSTRING,
      coercedStr,
      rexBuilder.makeExactLiteral(BigDecimal.ONE), // 起始位置 1
      coercedN
    )
}

/**
 * 转换 RIGHT 函数：RIGHT(string, n) → SUBSTRING(string FROM (CHAR_LENGTH(string) - n + 1) FOR n)
 */
private fun convertRight(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val strOperand = convertExpressionWithoutValidation(call.operandList[0], variableToIndex)
    val nOperand = convertExpressionWithoutValidation(call.operandList[1], variableToIndex)

    val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)
    val intType = typeFactory.createSqlType(SqlTypeName.INTEGER)

    // 类型转换
    val coercedStr = rexBuilder.makeCast(varcharType, strOperand, true, false)
    val coercedN = rexBuilder.makeCast(intType, nOperand, true, false)

    // 计算起始位置：CHAR_LENGTH(string) - n + 1
    val lengthCall = rexBuilder.makeCall(SqlStdOperatorTable.CHAR_LENGTH, coercedStr)
    val startPosition = rexBuilder.makeCall(
      SqlStdOperatorTable.PLUS,
      rexBuilder.makeCall(
        SqlStdOperatorTable.MINUS,
        lengthCall,
        coercedN
      ),
      rexBuilder.makeExactLiteral(BigDecimal.ONE)
    )

    // 构建 SUBSTRING(string, startPosition, n)
    return rexBuilder.makeCall(
      SqlStdOperatorTable.SUBSTRING,
      coercedStr,
      startPosition,
      coercedN
    )
}

/**
 * 转换 POSITION 函数：POSITION(substring IN string)
 * 返回子串起始位置（SQL 标准 1 索引，不存在返回 0）
 */
private fun convertPosition(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    // 显式指定 Pair 的类型参数为 <RexNode, RexNode>
    val (subOperand, strOperand) = if (call.operandList.size >= 2) {
        Pair<RexNode, RexNode>(
          convertExpressionWithoutValidation(call.operandList[0], variableToIndex),
          convertExpressionWithoutValidation(call.operandList[1], variableToIndex)
        )
    } else {
        // 兜底：空字符串匹配
        Pair<RexNode, RexNode>(
          rexBuilder.makeLiteral("", typeFactory.createSqlType(SqlTypeName.VARCHAR), true),
          convertExpressionWithoutValidation(call.operandList[0], variableToIndex)
        )
    }

    val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)
    // 类型转换：确保两个参数都是 VARCHAR
    val coercedSub = rexBuilder.makeCast(varcharType, subOperand, true, false)
    val coercedStr = rexBuilder.makeCast(varcharType, strOperand, true, false)

    // 构建 Calcite 原生 POSITION 调用
    return rexBuilder.makeCall(
        SqlStdOperatorTable.POSITION,
        coercedSub,
        coercedStr
    )
}

/**
 * 转换 REPLACE 函数：REPLACE(string, old_sub, new_sub)
 */
private fun convertReplace(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operands = call.operandList.map { convertExpressionWithoutValidation(it, variableToIndex) }
    val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)

    // 显式指定 Triple 的类型参数为 <RexNode, RexNode, RexNode>
    val (strOperand, oldOperand, newOperand) = when (operands.size) {
        2 -> Triple<RexNode, RexNode, RexNode>(
          operands[0],
          operands[1],
          rexBuilder.makeLiteral("", varcharType, true)
        )
        3 -> Triple<RexNode, RexNode, RexNode>(
          operands[0],
          operands[1],
          operands[2]
        )
        else -> Triple<RexNode, RexNode, RexNode>(
          operands.first(),
          rexBuilder.makeLiteral("", varcharType, true),
          rexBuilder.makeLiteral("", varcharType, true)
        )
    }

    // 类型转换
    val coercedStr = rexBuilder.makeCast(varcharType, strOperand, true, false)
    val coercedOld = rexBuilder.makeCast(varcharType, oldOperand, true, false)
    val coercedNew = rexBuilder.makeCast(varcharType, newOperand, true, false)

    // 构建 Calcite 原生 REPLACE 调用
    return rexBuilder.makeCall(
        SqlStdOperatorTable.REPLACE,
        coercedStr,
        coercedOld,
        coercedNew
    )
}

/**
 * 转换 CONCAT_WS 函数：CONCAT_WS(sep, str1, str2, ...)
 * 用分隔符拼接多个字符串（忽略 null 值），适配 Calcite 二元 CONCAT 运算符
 */
private fun convertConcatWs(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operands = call.operandList.map { convertExpressionWithoutValidation(it, variableToIndex) }
    val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)

    if (operands.isEmpty()) {
        return rexBuilder.makeLiteral("", varcharType, true)
    }

    // 提取分隔符和待拼接字符串，过滤 null 值
    val sepOperand = operands[0]
    val strOperands = operands.drop(1).filter {
        it !is RexLiteral || it.value != null
    }

    if (strOperands.isEmpty()) {
       return rexBuilder.makeLiteral("", varcharType, true)
    }

    // 类型转换
    val coercedSep = rexBuilder.makeCast(varcharType, sepOperand, true, false)
    val coercedStrs = strOperands.map {
        rexBuilder.makeCast(varcharType, it, true, false)
    }

    // 拆解为嵌套的二元 CONCAT 调用
    return coercedStrs.reduce { acc, str ->
        val accWithSep = rexBuilder.makeCall(SqlStdOperatorTable.CONCAT, acc, coercedSep)
        rexBuilder.makeCall(SqlStdOperatorTable.CONCAT, accWithSep, str)
    }
}

/**
 * 转换 TRIM 函数：支持 TRIM([BOTH/LEADING/TRAILING] [trim_char] FROM string)
 */
private fun convertTrim(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operands = call.operandList.map { convertExpressionWithoutValidation(it, variableToIndex) }
    val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)
    val char1Type = typeFactory.createSqlType(SqlTypeName.CHAR, 1)
    val emptyString = rexBuilder.makeLiteral("", varcharType, true)
    val spaceChar = rexBuilder.makeLiteral(" ", char1Type, true)

    val finalOperands = when (operands.size) {
        3 -> {
            // Calcite 的 TRIM 三参形式为 TRIM(flag trimChar FROM string)，
            // flag 是 SqlLiteral 包装的 SqlTrimFunction.Flag。之前硬编码 BOTH，
            // 导致 LEADING/TRAILING 也被两侧裁剪。
            val flag = (call.operandList[0] as? SqlLiteral)?.value as? SqlTrimFunction.Flag
                ?: SqlTrimFunction.Flag.BOTH
            listOf(
                rexBuilder.makeFlag(flag),
                rexBuilder.makeCast(char1Type, operands[1], true, false),
                if (isEmptyString(operands[2])) emptyString else operands[2]
            )
        }
        2 -> {
            listOf(
                rexBuilder.makeFlag(SqlTrimFunction.Flag.BOTH),
                rexBuilder.makeCast(char1Type, operands[0], true, false),
                if (isEmptyString(operands[1])) emptyString else operands[1]
            )
        }
        1 -> {
            listOf(
                rexBuilder.makeFlag(SqlTrimFunction.Flag.BOTH),
                spaceChar,
                if (isEmptyString(operands[0])) emptyString else operands[0]
            )
        }
        else -> {
            listOf(
                rexBuilder.makeFlag(SqlTrimFunction.Flag.BOTH),
                spaceChar,
                emptyString
            )
        }
    }

    return rexBuilder.makeCall(
      SqlStdOperatorTable.TRIM,
      *finalOperands.toTypedArray()
    )
}

/**
 * 转换 LTRIM 函数：等价于 TRIM(LEADING ' ' FROM string)
 */
private fun convertLtrim(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operand = convertExpressionWithoutValidation(call.operandList[0], variableToIndex)
    val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)
    val char1Type = typeFactory.createSqlType(SqlTypeName.CHAR, 1)

    return rexBuilder.makeCall(
        SqlStdOperatorTable.TRIM,
        rexBuilder.makeFlag(SqlTrimFunction.Flag.LEADING),  // Use makeFlag
        rexBuilder.makeLiteral(" ", char1Type, true),
        rexBuilder.makeCast(varcharType, operand, true, false)
    )
}

/**
 * 转换 RTRIM 函数：等价于 TRIM(TRAILING ' ' FROM string)
 */
private fun convertRtrim(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operand = convertExpressionWithoutValidation(call.operandList[0], variableToIndex)
    val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)
    val char1Type = typeFactory.createSqlType(SqlTypeName.CHAR, 1)

    return rexBuilder.makeCall(
        SqlStdOperatorTable.TRIM,
        rexBuilder.makeFlag(SqlTrimFunction.Flag.TRAILING),  // Use makeFlag
        rexBuilder.makeLiteral(" ", char1Type, true),
        rexBuilder.makeCast(varcharType, operand, true, false)
    )
}

/**
 * 转换 IN/NOT IN 操作符：
 * - IN: value IN (v1, v2, v3)
 * - NOT IN: value NOT IN (v1, v2, v3)
 */
private fun convertIn(call: SqlCall, variableToIndex: Map<String, Int>, isNotIn: Boolean): RexNode {
    val valueOperand = convertExpressionWithoutValidation(call.operandList[0], variableToIndex)

    // 正确处理 IN 列表 - 第二个操作数可能是 SqlNodeList
    val listOperands = when (val secondOperand = call.operandList[1]) {
        is SqlNodeList -> secondOperand.map { convertExpressionWithoutValidation(it, variableToIndex) }
        else -> listOf(convertExpressionWithoutValidation(secondOperand, variableToIndex))
    }.filter { !isNullOperand(it) }

    if (listOperands.isEmpty()) {
        return rexBuilder.makeLiteral(isNotIn)
    }

    // 统一类型处理
    val targetType = listOperands.firstOrNull { it.type.sqlTypeName != SqlTypeName.ANY }?.type
        ?: valueOperand.type.takeIf { it.sqlTypeName != SqlTypeName.ANY }
        ?: typeFactory.createSqlType(SqlTypeName.VARCHAR)
    val coercedValue = rexBuilder.makeCast(targetType, valueOperand, true, false)
    val coercedList = listOperands.map {
        rexBuilder.makeCast(targetType, it, true, false)
    }

    // 创建 OR 表达式
    val equalityExprs = coercedList.map { listOperand ->
        rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, coercedValue, listOperand)
    }
    val orExpression = equalityExprs.reduce { acc, expr ->
        rexBuilder.makeCall(SqlStdOperatorTable.OR, acc, expr)
    }

    return if (isNotIn) {
        rexBuilder.makeCall(SqlStdOperatorTable.NOT, orExpression)
    } else {
        orExpression
    }
}

/**
* FROM_UNIXTIME(unix_timestamp) - 将Unix时间戳转换为日期时间字符串
*/
private fun convertFromUnixTime(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
  val operand = convertExpressionWithoutValidation(call.operandList[0], variableToIndex)
  val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)

  // Convert seconds to milliseconds (multiply by 1000)
  val bigintType = typeFactory.createSqlType(SqlTypeName.BIGINT)
  val secondsToMillis = rexBuilder.makeCall(
    SqlStdOperatorTable.MULTIPLY,
    operand,
    rexBuilder.makeLiteral(1000, bigintType, true)
  )

  // Apply timezone offset for China (GMT+8 = 8 hours = 8*3600*1000 milliseconds)
  val chinaOffset = rexBuilder.makeLiteral(8 * 3600 * 1000, bigintType, true)
  val adjustedTime = rexBuilder.makeCall(
    SqlStdOperatorTable.PLUS,
    secondsToMillis,
    chinaOffset
  )

  // Convert milliseconds to TIMESTAMP, then to VARCHAR
  val timestampType = typeFactory.createSqlType(SqlTypeName.TIMESTAMP)
  val timestampExpr = rexBuilder.makeCast(timestampType, adjustedTime)
  return rexBuilder.makeCast(varcharType, timestampExpr)
}

/**
 * UNIX_TIMESTAMP([date_str]) - 将日期字符串转换为Unix时间戳
 */
private fun convertUnixTimestamp(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
  val operand = convertExpressionWithoutValidation(call.operandList[0], variableToIndex)
  val bigintType = typeFactory.createSqlType(SqlTypeName.BIGINT)

  // Convert string to TIMESTAMP (milliseconds), then to seconds
  val timestampType = typeFactory.createSqlType(SqlTypeName.TIMESTAMP)
  val timestampExpr = rexBuilder.makeCast(timestampType, operand)

  // Convert milliseconds to seconds (divide by 1000)
  return rexBuilder.makeCall(
    SqlStdOperatorTable.DIVIDE_INTEGER,
    timestampExpr,
    rexBuilder.makeLiteral(1000, bigintType, true)
  )
}

/**
 * DATE_FORMAT(date, format) - 格式化日期
 * 注意：Calcite标准中没有TO_CHAR，需要使用自定义实现或替代方案
 */
private fun convertDateFormat(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
  val dateOperand = convertExpressionWithoutValidation(call.operandList[0], variableToIndex)
  val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)

  // Simple implementation: just convert TIMESTAMP to string
  // For complex formatting, you'd need custom implementation
  val timestampOperand = rexBuilder.makeCast(
    typeFactory.createSqlType(SqlTypeName.TIMESTAMP),
    dateOperand
  )

  return rexBuilder.makeCast(varcharType, timestampOperand)
}

/**
 * CURRENT_DATE()/CURRENT_DATE() - 返回当前日期（SQL 标准，支持无参/空参写法）
 */
private fun convertCurrentDate(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    // 构建 CURRENT_DATE 调用（无参函数，操作数为空）
    val currentDateOp = SqlStdOperatorTable.CURRENT_DATE
    val currentDateCall = rexBuilder.makeCall(currentDateOp) // 仅传递操作符，无操作数

    // 显式强制转换为 DATE 类型（确保返回类型正确）
    val dateType = typeFactory.createSqlType(SqlTypeName.DATE)
    return rexBuilder.ensureType(dateType, currentDateCall, true)
}

/**
 * CURRENT_TIME()/CURRENT_TIME(n) - 返回当前时间（支持小数秒精度参数，SQL 标准）
 */
private fun convertCurrentTime(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operands = call.operandList.map { convertExpressionWithoutValidation(it, variableToIndex) }
    val currentTimeOp = SqlStdOperatorTable.CURRENT_TIME

    // 1. 处理精度参数（n 为 0-6 的整数，默认 0）
    val precision = if (operands.isNotEmpty()) {
        (operands[0] as? RexLiteral)?.value as? Int ?: 0
    } else {
        0
    }.coerceIn(0, 6) // 确保精度在 0-6 范围内

    // 2. 构建 CURRENT_TIME 调用
    val currentTimeCall = if (precision == 0) {
        // 无精度参数：直接调用无参操作符
        rexBuilder.makeCall(currentTimeOp)
    } else {
        // 带精度参数：传递精度字面量作为操作数
        val precisionLiteral = rexBuilder.makeExactLiteral(BigDecimal.valueOf(precision.toLong()))
        rexBuilder.makeCall(currentTimeOp, precisionLiteral)
    }

    // 3. 显式强制转换为 TIME 类型
    val timeType = typeFactory.createSqlType(SqlTypeName.TIME)
    return rexBuilder.ensureType(timeType, currentTimeCall, true)
}

/**
 * CURRENT_TIMESTAMP()/CURRENT_TIMESTAMP(n) - 返回当前时间戳（支持小数秒精度参数，SQL 标准）
 */
private fun convertCurrentTimestamp(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
  val operands = call.operandList.map { convertExpressionWithoutValidation(it, variableToIndex) }
  val currentTsOp = SqlStdOperatorTable.CURRENT_TIMESTAMP

  // 处理精度参数
  val precision = if (operands.isNotEmpty()) {
    (operands[0] as? RexLiteral)?.value as? Int ?: 0
  } else {
    0
  }.coerceIn(0, 6)

  // 构建 CURRENT_TIMESTAMP 调用
  val currentTsCall = if (precision == 0) {
    rexBuilder.makeCall(currentTsOp)
  } else {
    val precisionLiteral = rexBuilder.makeExactLiteral(BigDecimal.valueOf(precision.toLong()))
    rexBuilder.makeCall(currentTsOp, precisionLiteral)
  }

  // 确保返回类型是 TIMESTAMP 而不是 ANY
  val timestampType = typeFactory.createSqlType(SqlTypeName.TIMESTAMP, precision)
  return rexBuilder.ensureType(timestampType, currentTsCall, true)
}

/**
 * TO_DATE(string) - 将字符串转换为日期字符串
 */
private fun convertToDate(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operand = convertExpressionWithoutValidation(call.operandList[0], variableToIndex)
    val dateType = typeFactory.createSqlType(SqlTypeName.DATE)
    val dateExpr = rexBuilder.makeCast(dateType, operand)
    val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)
    return rexBuilder.makeCast(varcharType, dateExpr)
}

/**
 * TO_TIMESTAMP(string) - 将字符串转换为时间戳字符串
 */
private fun convertToTimestamp(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val operand = convertExpressionWithoutValidation(call.operandList[0], variableToIndex)
    val timestampType = typeFactory.createSqlType(SqlTypeName.TIMESTAMP)
    val timestampExpr = rexBuilder.makeCast(timestampType, operand)
    val varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR)
    return rexBuilder.makeCast(varcharType, timestampExpr)
}

/**
 * EXTRACT(unit FROM datetime) - 提取日期时间部分
 */
private fun convertExtract(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    // Extract the time unit from first operand
    val unitSqlNode = call.operandList[0]
    var datetimeOperand = convertExpressionWithoutValidation(call.operandList[1], variableToIndex)

    // TO_DATE / TO_TIMESTAMP 为了输出格式化会转成 VARCHAR，
    // 但 EXTRACT 需要 DATE/TIMESTAMP 操作数，否则 Calcite 在生成
    // 可执行表达式时抛 "unexpected VARCHAR"。这里对字符型操作数先转 TIMESTAMP。
    if (SqlTypeUtil.isCharacter(datetimeOperand.type)) {
        datetimeOperand = rexBuilder.makeCast(
            typeFactory.createSqlType(SqlTypeName.TIMESTAMP),
            datetimeOperand,
            true,
            false
        )
    }

    // Convert the unit to TimeUnitRange
    val timeUnitRange = when (unitSqlNode) {
        is SqlIntervalQualifier -> {
            unitSqlNode.timeUnitRange
        }

        is SqlLiteral -> {
            // Convert string literal to TimeUnitRange
            val unitStr = unitSqlNode.value.toString().uppercase()
            TimeUnitRange.valueOf(unitStr)
        }

        else -> throw IllegalArgumentException("Invalid time unit specification")
    }

    // Create the TimeUnitRange flag using makeFlag (public method)
    val unitRexNode = rexBuilder.makeFlag(timeUnitRange)

    // Build EXTRACT call
    return rexBuilder.makeCall(
        SqlStdOperatorTable.EXTRACT,
        unitRexNode,
        datetimeOperand
    )
}

/**
 * DATE_ADD(date, interval) - 日期增加
 */
private fun convertDateAdd(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val dateOperand = convertExpressionWithoutValidation(call.operandList[0], variableToIndex)

    // Handle INTERVAL '7' DAY expression
    val intervalOperand = if (call.operandList[1] is SqlCall) {
        val intervalCall = call.operandList[1] as SqlCall

        // Extract numeric value
        val valueNode = convertExpressionWithoutValidation(intervalCall.operand(0), variableToIndex)
        val value = (valueNode as RexLiteral).value as BigDecimal

        // Extract interval qualifier
        val qualifier = intervalCall.operand(1) as SqlIntervalQualifier

        // Create interval literal using public API
        rexBuilder.makeIntervalLiteral(value, qualifier)
    } else {
        // For non-SqlCall interval operands, we need to ensure proper type handling
        val originalInterval = convertExpressionWithoutValidation(call.operandList[1], variableToIndex)

        // If it's already a RexLiteral that represents an interval, we need to handle it properly
        if (originalInterval is RexLiteral && originalInterval.value is BigDecimal) {
            // Create a day interval qualifier using TimeUnit
            val intervalQualifier = SqlIntervalQualifier(TimeUnit.DAY, null, SqlParserPos.ZERO)
            rexBuilder.makeIntervalLiteral(originalInterval.value as BigDecimal, intervalQualifier)
        } else {
            originalInterval
        }
    }

    // Ensure intervalOperand has the correct type before making the call
    return rexBuilder.makeCall(SqlStdOperatorTable.DATETIME_PLUS, dateOperand, intervalOperand)
}

/**
 * DATE_DIFF(date1, date2, unit) - 计算两个日期之间的差值，以指定单位返回
 * 注意：根据SQL语法，DATE_DIFF的第一个参数是日期，第二个参数是日期，第三个参数是单位
 */
private fun convertDateDiff(call: SqlCall, variableToIndex: Map<String, Int>): RexNode {
    val date1Operand = convertExpressionWithoutValidation(call.operandList[0], variableToIndex)
    val date2Operand = convertExpressionWithoutValidation(call.operandList[1], variableToIndex)

    // Get the time unit from third operand as string
    val unitNode = call.operandList[2]
    val unitString = when (unitNode) {
        is SqlIdentifier -> unitNode.simple.uppercase()
        is SqlLiteral -> unitNode.value.toString().uppercase()
        else -> "DAY"
    }

    // Create string literal for the time unit to avoid literal extraction issues
    val unitRexNode = rexBuilder.makeLiteral(unitString,
      typeFactory.createSqlType(SqlTypeName.VARCHAR))

    // Use TIMESTAMP_DIFF with correct parameter order: (unit, date2, date1)
    return rexBuilder.makeCall(
        SqlStdOperatorTable.TIMESTAMP_DIFF,
        unitRexNode,
        date2Operand,  // Note: TIMESTAMP_DIFF uses (t2 - t1) order
        date1Operand
    )
}
