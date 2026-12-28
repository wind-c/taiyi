package com.wind.taiyi.verticles.ruleengine.sql

import org.apache.calcite.sql.SqlBasicCall
import org.apache.calcite.sql.SqlIdentifier
import org.apache.calcite.sql.SqlNodeList
import org.apache.calcite.sql.SqlSelect
import org.apache.calcite.sql.SqlDynamicParam
import org.apache.calcite.sql.SqlLiteral
import org.apache.calcite.sql.`fun`.SqlStdOperatorTable
import org.apache.calcite.sql.parser.SqlParserPos
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.util.regex.Pattern

class ExtractSelectFieldsTest {

  @Test
  fun `test regex match`() {
    val pattern = Pattern.compile(
      "\\b(clientid|topic|qos|retain|timestamp|node|topic_filter|payload_json\\.[a-zA-Z0-9_.]+)\\b",
      Pattern.CASE_INSENSITIVE
    )

//    val testSql = "topic LIKE 'sensor/%' AND payload_json.temp > 30 AND qos >= 1"
    val testSql = "`TOPIC` LIKE 'sensor/%' AND `PAYLOAD_JSON.TEMP` > 30 AND `QOS` >= 1"
    val matcher = pattern.matcher(testSql)

    while (matcher.find()) {
      println("匹配到: ${matcher.group()}")
    }
  }

  @Test
  fun `test extract simple identifier`() {
    // 创建简单的标识符节点
    val identifier = SqlIdentifier("clientid", SqlParserPos.ZERO)
    val selectList = SqlNodeList.of(identifier)

    val select = SqlSelect(
      SqlParserPos.ZERO,
      null, // keywordList
      selectList,
      null, // from
      null, // where
      null, // groupBy
      null, // having
      null, // windowDecls
      null, // qualify
      null, // orderBy
      null, // offset
      null, // fetch
      null  // hints
    )

    val fields = extractSelectFields(select)

    assertEquals(1, fields.size)
//    assertEquals("clientid", fields[0].fieldName)
    assertEquals("clientid", fields[0].expression)
    assertNull(fields[0].alias)
  }

  @Test
  fun `test extract identifier with alias`() {
    val expr = SqlIdentifier("payload_json.temp", SqlParserPos.ZERO)
    val alias = SqlIdentifier("temperature", SqlParserPos.ZERO)
    val aliasCall = SqlBasicCall(
      SqlStdOperatorTable.AS,
      listOf(expr, alias),
      SqlParserPos.ZERO
    )

    val selectList = SqlNodeList.of(aliasCall)

    val select = SqlSelect(
      SqlParserPos.ZERO,
      null, // keywordList
      selectList,
      null, // from
      null, // where
      null, // groupBy
      null, // having
      null, // windowDecls
      null, // qualify
      null, // orderBy
      null, // offset
      null, // fetch
      null  // hints
    )

    val fields = extractSelectFields(select)

    assertEquals(1, fields.size)
//    assertEquals("temperature", fields[0].fieldName)
    assertEquals("payload_json.temp", fields[0].expression)
    assertEquals("temperature", fields[0].alias)
  }

  @Test
  fun `test extract wildcard`() {
    val wildcard = SqlIdentifier("*", SqlParserPos.ZERO)
    val selectList = SqlNodeList.of(wildcard)

    val select = SqlSelect(
      SqlParserPos.ZERO,
      null, // keywordList
      selectList,
      null, // from
      null, // where
      null, // groupBy
      null, // having
      null, // windowDecls
      null, // qualify
      null, // orderBy
      null, // offset
      null, // fetch
      null  // hints
    )

    val fields = extractSelectFields(select)

    assertEquals(1, fields.size)
//    assertEquals("*", fields[0].fieldName)
    assertEquals("*", fields[0].expression)
  }

  @Test
  fun `test extract dynamic param`() {
    val param = SqlDynamicParam(0, SqlParserPos.ZERO)
    val selectList = SqlNodeList.of(param)

    val select = SqlSelect(
      SqlParserPos.ZERO,
      null, // keywordList
      selectList,
      null, // from
      null, // where
      null, // groupBy
      null, // having
      null, // windowDecls
      null, // qualify
      null, // orderBy
      null, // offset
      null, // fetch
      null  // hints
    )

    val fields = extractSelectFields(select)

    assertEquals(1, fields.size)
//    assertEquals("?0", fields[0].fieldName)
    assertEquals("?0", fields[0].expression)
  }

  @Test
  fun `test extract literal`() {
    val literal = SqlLiteral.createCharString("test", SqlParserPos.ZERO)
    val selectList = SqlNodeList.of(literal)

    val select = SqlSelect(
      SqlParserPos.ZERO,
      null, // keywordList
      selectList,
      null, // from
      null, // where
      null, // groupBy
      null, // having
      null, // windowDecls
      null, // qualify
      null, // orderBy
      null, // offset
      null, // fetch
      null  // hints
    )

    val fields = extractSelectFields(select)

    assertEquals(1, fields.size)
//    assertEquals("'test'", fields[0].fieldName)
    assertEquals("'test'", fields[0].expression)
  }
}
