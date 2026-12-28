package com.wind.taiyi.verticles.ruleengine.sql

import org.apache.calcite.sql.SqlIdentifier
import org.apache.calcite.sql.SqlSelect
import org.apache.calcite.sql.parser.SqlParser
import org.apache.calcite.sql.parser.SqlParserPos
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach

class TableNameExtractorTest {

  private lateinit var extractor: TableNameExtractor

  @BeforeEach
  fun setUp() {
    extractor = TableNameExtractor()
  }

  @Test
  fun testExtractSimpleTableNames() {
    // Create simple table identifiers
    val users = SqlIdentifier("users", SqlParserPos.ZERO)
    val orders = SqlIdentifier("orders", SqlParserPos.ZERO)
    val products = SqlIdentifier("products", SqlParserPos.ZERO)

    // Visit identifiers
    users.accept(extractor)
    orders.accept(extractor)
    products.accept(extractor)

    val tableNames = extractor.getTableNames()

    assertEquals(3, tableNames.size)
    assertTrue(tableNames.contains("users"))
    assertTrue(tableNames.contains("orders"))
    assertTrue(tableNames.contains("products"))
  }

  @Test
  fun testFilterOutAliases() {
    // Create alias identifiers (single letters)
    val aliasU = SqlIdentifier("u", SqlParserPos.ZERO)
    val aliasO = SqlIdentifier("o", SqlParserPos.ZERO)
    val aliasT = SqlIdentifier("t", SqlParserPos.ZERO)

    // Visit alias identifiers
    aliasU.accept(extractor)
    aliasO.accept(extractor)
    aliasT.accept(extractor)

    val tableNames = extractor.getTableNames()

    // Aliases should be filtered out
    assertTrue(tableNames.isEmpty())
  }

  @Test
  fun testFilterOutFieldNames() {
    // Create field identifiers (multi-part)
    val userField = SqlIdentifier(listOf("users", "id"), SqlParserPos.ZERO)
    val orderField = SqlIdentifier(listOf("orders", "user_id"), SqlParserPos.ZERO)
    val nestedField = SqlIdentifier(listOf("schema", "table", "column"), SqlParserPos.ZERO)

    // Visit field identifiers
    userField.accept(extractor)
    orderField.accept(extractor)
    nestedField.accept(extractor)

    val tableNames = extractor.getTableNames()

    // Field names should be filtered out
    assertTrue(tableNames.isEmpty())
  }

  @Test
  fun testExtractFromTopicTableNameSql() {
    val sql = """
            SELECT u.id, o.order_id
            FROM home_s_living_s_temperature u
            JOIN home_s__p__s_humidity o ON u.id = o.user_id
            WHERE u.status = 'active'
        """.trimIndent()

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      sqlNode.from?.accept(extractor)
    }

    val tableNames = extractor.getTableNames()

    assertEquals(2, tableNames.size)
    assertTrue(tableNames.contains("home_s_living_s_temperature"))
    assertTrue(tableNames.contains("home_s__p__s_humidity"))
    // Should not contain aliases "u" and "o"
  }

  @Test
  fun testExtractFromCompleteSql() {
    val sql = """
            SELECT u.id, o.order_id
            FROM users u
            JOIN orders o ON u.id = o.user_id
            WHERE u.status = 'active'
        """.trimIndent()

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      sqlNode.from?.accept(extractor)
    }

    val tableNames = extractor.getTableNames()

    assertEquals(2, tableNames.size)
    assertTrue(tableNames.contains("users"))
    assertTrue(tableNames.contains("orders"))
    // Should not contain aliases "u" and "o"
  }

  @Test
  fun testHandleAsClauses() {
    val sql = """
            SELECT * FROM employees AS emp
            JOIN departments AS dept ON emp.dept_id = dept.id
        """.trimIndent()

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      sqlNode.from?.accept(extractor)
    }

    val tableNames = extractor.getTableNames()

    assertEquals(2, tableNames.size)
    assertTrue(tableNames.contains("employees"))
    assertTrue(tableNames.contains("departments"))
    // Should not contain aliases "emp" and "dept"
  }

  @Test
  fun testMixedTableAndFieldNames() {
    // Mix of table names and field names
    val users = SqlIdentifier("users", SqlParserPos.ZERO) // table
    val userId = SqlIdentifier(listOf("users", "id"), SqlParserPos.ZERO) // field
    val orders = SqlIdentifier("orders", SqlParserPos.ZERO) // table
    val aliasU = SqlIdentifier("u", SqlParserPos.ZERO) // alias

    // Visit all identifiers
    users.accept(extractor)
    userId.accept(extractor)
    orders.accept(extractor)
    aliasU.accept(extractor)

    val tableNames = extractor.getTableNames()

    assertEquals(2, tableNames.size)
    assertTrue(tableNames.contains("users"))
    assertTrue(tableNames.contains("orders"))
  }

  @Test
  fun testEmptyFromClause() {
    val sql = "SELECT 1"

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      sqlNode.from?.accept(extractor)
    }

    val tableNames = extractor.getTableNames()

    assertTrue(tableNames.isEmpty())
  }

  @Test
  fun testSubqueryHandling() {
    val sql = """
            SELECT * FROM (SELECT * FROM users) u
            JOIN orders o ON u.id = o.user_id
        """.trimIndent()

    val parser = SqlParser.create(sql)
    val sqlNode = parser.parseQuery()

    if (sqlNode is SqlSelect) {
      sqlNode.from?.accept(extractor)
    }

    val tableNames = extractor.getTableNames()

    assertEquals(1, tableNames.size)
    assertTrue(tableNames.contains("orders"))
    // Subquery "users" should not be extracted as it's in a subquery
  }
}
