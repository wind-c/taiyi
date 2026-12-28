package com.wind.taiyi.e2e

import java.sql.Connection
import java.sql.DriverManager
import java.sql.ResultSet

/**
 * JDBC查询验证辅助
 *
 * 使用JDBC验证数据写入MySQL表。
 * 提供建表、查询、轮询等待行出现等功能。
 * 每次查询使用新连接，避免与Camel HikariCP连接池的事务隔离问题。
 */
class MysqlVerificationHelper(
    private val url: String,
    private val username: String,
    private val password: String
) {

    private fun getConnection(): Connection {
        val conn = DriverManager.getConnection(url, username, password)
        conn.autoCommit = true
        return conn
    }

    /**
     * 确保表存在（CREATE TABLE IF NOT EXISTS）
     */
    fun ensureTable(tableName: String, schema: String) {
        val sql = "CREATE TABLE IF NOT EXISTS $tableName ($schema)"
        getConnection().use { conn ->
            conn.createStatement().executeUpdate(sql)
        }
    }

    /**
     * 执行DDL/DML
     */
    fun executeUpdate(sql: String) {
        getConnection().use { conn ->
            conn.createStatement().executeUpdate(sql)
        }
    }

    /**
     * 清空表
     */
    fun truncateTable(tableName: String) {
        getConnection().use { conn ->
            conn.createStatement().executeUpdate("TRUNCATE TABLE $tableName")
        }
    }

    /**
     * 查询单行
     */
    fun queryOne(sql: String): Map<String, Any>? {
        getConnection().use { conn ->
            val stmt = conn.createStatement()
            val rs = stmt.executeQuery(sql)
            return if (rs.next()) {
                resultSetToMap(rs)
            } else null
        }
    }

    /**
     * 轮询等待行出现
     */
    fun awaitRow(
        sql: String,
        timeoutMs: Long = E2eTestConfig.TEST_TIMEOUT_MS,
        intervalMs: Long = E2eTestConfig.POLL_INTERVAL_MS
    ): Map<String, Any>? {
        val deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < deadline) {
            val row = queryOne(sql)
            if (row != null) return row
            Thread.sleep(intervalMs)
        }
        return null
    }

    /**
     * 轮询等待行数量达到指定值
     */
    fun awaitRowCount(
        sql: String,
        expectedCount: Int,
        timeoutMs: Long = E2eTestConfig.TEST_TIMEOUT_MS,
        intervalMs: Long = E2eTestConfig.POLL_INTERVAL_MS
    ): Int {
        val deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < deadline) {
            getConnection().use { conn ->
                val stmt = conn.createStatement()
                val rs = stmt.executeQuery(sql)
                if (rs.next()) {
                    val count = rs.getInt(1)
                    if (count >= expectedCount) return count
                }
            }
            Thread.sleep(intervalMs)
        }
        return 0
    }

    private fun resultSetToMap(rs: ResultSet): Map<String, Any> {
        val meta = rs.metaData
        val map = mutableMapOf<String, Any>()
        for (i in 1..meta.columnCount) {
            map[meta.getColumnLabel(i)] = rs.getObject(i)
        }
        return map
    }

    fun close() {
        // 无需关闭长连接，每次查询使用独立连接并自动关闭
    }
}
