package com.wind.taiyi.verticles.ruleengine.sql

import org.apache.calcite.sql.SqlIdentifier
import org.apache.calcite.sql.SqlSelect
import org.apache.calcite.sql.parser.SqlParser
import org.apache.calcite.sql.parser.SqlParserPos
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach

class VariableParameterizerTest {

  private lateinit var parameterizer: VariableParameterizer

  @BeforeEach
  fun setUp() {
    parameterizer = VariableParameterizer()
  }

  @Test
  fun `test parameterize simple identifiers`() {
    // 创建简单标识符
    val clientId = SqlIdentifier("clientid", SqlParserPos.ZERO)
    val topic = SqlIdentifier("topic", SqlParserPos.ZERO)

    // 访问标识符
    val result1 = clientId.accept(parameterizer)
    val result2 = topic.accept(parameterizer)

    assertEquals("?", result1.toString())
    assertEquals("?", result2.toString())
    assertEquals(2, parameterizer.getParameterCount())
  }

  @Test
  fun `test parameterize select with alias`() {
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
      val result = sqlNode.selectList.accept(parameterizer)

      assertEquals("?, ? AS `TEMPERATURE`, ? + ? + 1 AS `PQ1`, ?", result.toString())
      assertEquals(5, parameterizer.getParameterCount())
    }
  }

  @Test
  fun `test star wildcard not parameterized`() {
    val sql = "SELECT *, clientid FROM mqtt_events"

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      val result = sqlNode.selectList.accept(parameterizer)

      assertEquals("*, ?", result.toString())
      assertEquals(1, parameterizer.getParameterCount())
    }
  }

  @Test
  fun `test where with alias parameterized`() {
    val sql = "SELECT payload_json.temp AS temperature FROM mqtt_events WHERE temperature > 30"

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      val result = sqlNode.accept(parameterizer)

      assertEquals("SELECT ? AS `TEMPERATURE` FROM `MQTT_EVENTS` WHERE ? > 30", result.toString().replace("\r\n", " "))
      assertEquals(2, parameterizer.getParameterCount())
    }
  }

  @Test
  fun `test complex expressions parameterization`() {
    val sql = """
            SELECT COUNT(*) AS total,
                   AVG(PAYLOAD_JSON.TEMP) AS avg_temp,
                   clientid
            FROM mqtt_events
        """.trimIndent()

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      val result = sqlNode.selectList.accept(parameterizer)

      assertEquals("COUNT(*) AS `TOTAL`, AVG(?) AS `AVG_TEMP`, ?", result.toString())
      assertEquals(2, parameterizer.getParameterCount())
    }
  }

  @Test
  fun `test complete sql parameterization`() {
    val sql = "SELECT * FROM mqtt_events WHERE clientid = 'c001' AND payload_json.status = 'active'"

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      val result = sqlNode.accept(parameterizer)

      assertEquals("SELECT * FROM `MQTT_EVENTS` WHERE ? = 'c001' AND ? = 'active'", result.toString().replace("\r\n", " "))
      assertEquals(2, parameterizer.getParameterCount())
    }
  }

  @Test
  fun `test where clause parameterization`() {
    val sql = "SELECT * FROM mqtt_events WHERE clientid = 'c001' AND payload_json.status = 'active'"

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      val result = sqlNode.where?.accept(parameterizer)

      assertEquals("? = 'c001' AND ? = 'active'", result.toString().replace("\r\n", " "))
      assertEquals(2, parameterizer.getParameterCount())
    }
  }

  @Test
  fun `test invalid fields not parameterized`() {
    val sql = "SELECT clientid, invalid_field FROM mqtt_events"

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      val result = sqlNode.selectList.accept(parameterizer)

      assertEquals("?, `INVALID_FIELD`", result.toString())
      assertEquals(1, parameterizer.getParameterCount())
    }
  }

  @Test
  fun `test nested expressions parameterization`() {
    val sql = "SELECT COUNT(*) + payload_json.temp * 2 AS rt FROM mqtt_events"

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      val result = sqlNode.selectList.accept(parameterizer)

      assertEquals("COUNT(*) + ? * 2 AS `RT`", result.toString())
      assertEquals(1, parameterizer.getParameterCount())
    }
  }

  @Test
  fun `test multiple payload json fields`() {
    val sql = "SELECT payload_json.temp, payload_json.humidity FROM mqtt_events"

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      val result = sqlNode.selectList.accept(parameterizer)

      assertEquals("?, ?", result.toString())
      assertEquals(2, parameterizer.getParameterCount())
    }
  }

  @Test
  fun `test sum with duplicate variables`() {
    val sql = "SELECT SUM(payload_json.temperature1 + payload_json.temperature1) / 2 AS temp FROM mqtt_events"

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      val result = sqlNode.selectList.accept(parameterizer)

      assertEquals("SUM(? + ?) / 2 AS `TEMP`", result.toString())
      assertEquals(2, parameterizer.getParameterCount())
    }

  }
}

