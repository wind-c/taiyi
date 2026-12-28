package com.wind.taiyi.verticles.ruleengine.sql

import org.apache.calcite.sql.SqlIdentifier
import org.apache.calcite.sql.SqlSelect
import org.apache.calcite.sql.parser.SqlParser
import org.apache.calcite.sql.parser.SqlParserPos
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach

class SelectFieldExtractorTest {

  private lateinit var extractor: SelectFieldExtractor

  @BeforeEach
  fun setUp() {
    extractor = SelectFieldExtractor()
  }

  @Test
  fun `test extract fields without alias`() {
    // 创建简单标识符
    val clientId = SqlIdentifier("clientid", SqlParserPos.ZERO)
    val topic = SqlIdentifier("topic", SqlParserPos.ZERO)

    // 访问标识符
    clientId.accept(extractor)
    topic.accept(extractor)

    val fields = extractor.getFields()

    assertEquals(2, fields.size)
    assertEquals("clientid", fields[0].expression)
    assertNull(fields[0].alias)
    assertEquals("topic", fields[1].expression)
    assertNull(fields[1].alias)
  }

  @Test
  fun `test extract fields with alias`() {
    val sql = """
            SELECT clientid,
                   payload_json.temp AS temperature,
                   (payload_json.temp + qos + 1) AS pq1,
                   qos
            FROM mqtt_events
        """.trimIndent()

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      sqlNode.selectList.accept(extractor)
    }

    val fields = extractor.getFields()

    assertEquals(4, fields.size)
    assertEquals("clientid", fields[0].expression)
    assertNull(fields[0].alias)
    assertEquals("payload_json.temp", fields[1].expression)
    assertEquals("temperature", fields[1].alias)
    assertEquals("payload_json.temp + qos + 1", fields[2].expression)
    assertEquals("pq1", fields[2].alias)
    assertNull(fields[3].alias)
  }

  @Test
  fun `test filter star wildcard`() {
    val sql = "SELECT *, clientid FROM mqtt_events"

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      sqlNode.selectList.accept(extractor)
    }

    val fields = extractor.getFields()

    assertEquals(1, fields.size)
    assertEquals("clientid", fields[0].expression)
    assertNull(fields[0].alias)
  }

  @Test
  fun `test complex expressions`() {
    val sql = """
            SELECT COUNT(*) AS total,
                   AVG(PAYLOAD_JSON.TEMP) AS avg_temp,
                   clientid
            FROM mqtt_events
        """.trimIndent()

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      sqlNode.selectList.accept(extractor)
    }

    val fields = extractor.getFields()

    assertEquals(3, fields.size)
    assertEquals("COUNT(*)", fields[0].expression?.uppercase())
    assertEquals("total", fields[0].alias)
    assertEquals("AVG(PAYLOAD_JSON.TEMP)", fields[1].expression?.uppercase())
    assertEquals("avg_temp", fields[1].alias)
    assertEquals("clientid", fields[2].expression)
    assertNull(fields[2].alias)
  }

  @Test
  fun `test extract variables with expression`() {
    val sql = """
            SELECT clientid,
                   payload_json.temp AS temperature,
                   AVG(PAYLOAD_JSON.TEMP) AS avg_temp,
                   (payload_json.temp + qos + 1) AS pq1,
                   qos
            FROM mqtt_events
        """.trimIndent()

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      sqlNode.selectList.accept(extractor)
    }

    val fields = extractor.getFields()

    assertEquals(5, fields.size)

    assertEquals("clientid", fields[0].expression)
    assertNull(fields[0].alias)

    assertEquals("payload_json.temp", fields[1].expression)
    assertEquals("temperature", fields[1].alias)

    assertEquals("avg_temp", fields[2].alias)
    assertEquals("avg(payload_json.temp)", fields[2].expression)
    assertEquals("payload_json.temp", fields[2].variables[0])

    assertEquals("pq1", fields[3].alias)
    assertEquals("payload_json.temp + qos + 1", fields[3].expression)
    assertEquals("payload_json.temp", fields[3].variables[0])
    assertEquals("qos", fields[3].variables[1])

    assertEquals("qos", fields[4].expression)
    assertNull(fields[4].alias)
  }
}
