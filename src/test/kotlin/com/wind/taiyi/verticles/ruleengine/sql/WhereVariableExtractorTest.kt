package com.wind.taiyi.verticles.ruleengine.sql

import org.apache.calcite.sql.SqlIdentifier
import org.apache.calcite.sql.parser.SqlParser
import org.apache.calcite.sql.parser.SqlParserPos
import org.apache.calcite.sql.SqlSelect
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach

class WhereVariableExtractorTest {

  private lateinit var extractor: WhereVariableExtractor

  @BeforeEach
  fun setUp() {
    extractor = WhereVariableExtractor()
  }

  @Test
  fun testExtractSimpleVariables() {
    // Create simple identifiers
    val clientId = SqlIdentifier("clientid", SqlParserPos.ZERO)
    val topic = SqlIdentifier("topic", SqlParserPos.ZERO)
    val qos = SqlIdentifier("qos", SqlParserPos.ZERO)

    // Visit identifiers
    clientId.accept(extractor)
    topic.accept(extractor)
    qos.accept(extractor)

    val variables = extractor.getVariables()

    assertEquals(3, variables.size)
    assertTrue(variables.contains("clientid"))
    assertTrue(variables.contains("topic"))
    assertTrue(variables.contains("qos"))
  }

  @Test
  fun testExtractPayloadJsonVariables() {
    // Create nested field identifiers
    val temp = SqlIdentifier("payload_json.temp", SqlParserPos.ZERO)
    val humidity = SqlIdentifier("payload_json.humidity", SqlParserPos.ZERO)
    val nested = SqlIdentifier("payload_json.nested.deep.value", SqlParserPos.ZERO)

    // Visit identifiers
    temp.accept(extractor)
    humidity.accept(extractor)
    nested.accept(extractor)

    val variables = extractor.getVariables()

    assertEquals(3, variables.size)
    assertTrue(variables.contains("payload_json.temp"))
    assertTrue(variables.contains("payload_json.humidity"))
    assertTrue(variables.contains("payload_json.nested.deep.value"))
  }

  @Test
  fun testCaseInsensitiveExtraction() {
    // Create identifiers with different cases
    val upperCase = SqlIdentifier("CLIENTID", SqlParserPos.ZERO)
    val mixedCase = SqlIdentifier("Topic", SqlParserPos.ZERO)
    val lowerCase = SqlIdentifier("qos", SqlParserPos.ZERO)

    // Visit identifiers
    upperCase.accept(extractor)
    mixedCase.accept(extractor)
    lowerCase.accept(extractor)

    val variables = extractor.getVariables()

    assertEquals(3, variables.size)
    assertTrue(variables.contains("clientid"))
    assertTrue(variables.contains("topic"))
    assertTrue(variables.contains("qos"))
  }

  @Test
  fun testExtractFromCompleteSql() {
    val sql = """
            SELECT * FROM mqtt_events
            WHERE topic LIKE 'sensor/%'
            AND payload_json.temp > 30
            AND qos >= 1
        """.trimIndent()

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      sqlNode.where?.accept(extractor)
    }

    val variables = extractor.getVariables()

    assertEquals(3, variables.size)
    assertTrue(variables.contains("topic"))
    assertTrue(variables.contains("payload_json.temp"))
    assertTrue(variables.contains("qos"))
  }

  @Test
  fun testExtractFromComplexSql() {
    val sql = """
            SELECT clientid FROM mqtt_events
            WHERE (topic LIKE 'sensor/%' OR topic LIKE 'device/%')
            AND (payload_json.temp > 30 OR payload_json.humidity < 80)
            AND qos IN (0, 1, 2)
        """.trimIndent()

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      sqlNode.where?.accept(extractor)
    }

    val variables = extractor.getVariables()

    assertEquals(4, variables.size)
    assertTrue(variables.contains("topic"))
    assertTrue(variables.contains("payload_json.temp"))
    assertTrue(variables.contains("payload_json.humidity"))
    assertTrue(variables.contains("qos"))
  }

  @Test
  fun testEmptyWhereClause() {
    val sql = "SELECT * FROM mqtt_events"

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      sqlNode.where?.accept(extractor)
    }

    val variables = extractor.getVariables()

    assertTrue(variables.isEmpty())
  }

  @Test
  fun testDuplicateVariableHandling() {
    // Create duplicate identifiers
    val topic1 = SqlIdentifier("topic", SqlParserPos.ZERO)
    val topic2 = SqlIdentifier("TOPIC", SqlParserPos.ZERO)
    val temp1 = SqlIdentifier("payload_json.temp", SqlParserPos.ZERO)
    val temp2 = SqlIdentifier("payload_json.temp", SqlParserPos.ZERO)

    // Visit all identifiers
    topic1.accept(extractor)
    topic2.accept(extractor)
    temp1.accept(extractor)
    temp2.accept(extractor)

    val variables = extractor.getVariables()

    assertEquals(2, variables.size)
    assertTrue(variables.contains("topic"))
    assertTrue(variables.contains("payload_json.temp"))
  }

  @Test
  fun testExtractFromSubquery() {
    val sql = """
            SELECT * FROM (
                SELECT clientid, topic FROM mqtt_events
                WHERE payload_json.temp > 30
            ) subq
            WHERE subq.topic LIKE 'sensor/%'
        """.trimIndent()

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      sqlNode.where?.accept(extractor)
    }

    val variables = extractor.getVariables()

    assertEquals(1, variables.size)
    assertTrue(variables.contains("subq.topic"))
  }
}
