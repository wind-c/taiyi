package com.wind.taiyi.verticles.ruleengine.connector.producer

import com.wind.taiyi.verticles.ruleengine.connector.ConnectionTestResult
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import org.apache.camel.CamelContext
import com.zaxxer.hikari.HikariDataSource
import com.zaxxer.hikari.HikariConfig

class PostgreSqlConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : Connector {
    override val type = ConnectorType.POSTGRESQL

    private data class ParsedParams(
        val jdbcUrl: String,
        val dataSourceRef: String,
        val sql: String,
        val username: String?,
        val password: String?,
        // 连接池配置参数
        val maximumPoolSize: Int?,
        val minimumIdle: Int?,
        val connectionTimeout: Long?,
        val idleTimeout: Long?,
        val maxLifetime: Long?,
        val poolName: String?,
        val currentSchema: String? // PG特有
    )

    private val parsedParams: ParsedParams by lazy {
        val jdbcUrl = config.configParams["url"] ?: throw IllegalArgumentException("配置缺失：url参数未配置")
        val dataSourceRef = config.configParams["dataSourceRef"] ?: throw IllegalArgumentException("配置缺失：dataSourceRef参数未配置")
        val sql = config.configParams["sql"] ?: throw IllegalArgumentException("配置缺失：sql参数未配置")

        ParsedParams(
            jdbcUrl = jdbcUrl,
            dataSourceRef = dataSourceRef,
            sql = sql,
            username = config.configParams["username"],
            password = config.configParams["password"],
            maximumPoolSize = config.configParams["maximumPoolSize"]?.toIntOrNull(),
            minimumIdle = config.configParams["minimumIdle"]?.toIntOrNull(),
            connectionTimeout = config.configParams["connectionTimeout"]?.toLongOrNull(),
            idleTimeout = config.configParams["idleTimeout"]?.toLongOrNull(),
            maxLifetime = config.configParams["maxLifetime"]?.toLongOrNull(),
            poolName = config.configParams["poolName"],
            currentSchema = config.configParams["currentSchema"]
        )
    }

    private val endpointUri: String by lazy {
        val uriBuilder = StringBuilder("sql:${parsedParams.sql}?dataSource=#${parsedParams.dataSourceRef}")
        // PostgreSQL特有参数
        parsedParams.currentSchema?.let { uriBuilder.append("&currentSchema=$it") }

        uriBuilder.toString()
    }

    override fun getCamelEndpointUri(): String {
        return endpointUri
    }

    override fun toDataSourceRef(): String {
        return parsedParams.dataSourceRef
    }

    override fun registerToCamelRegistry() {
        if (camelContext.registry.lookupByName(toDataSourceRef()) == null) {
            val dataSource = createHikariDataSource(parsedParams)
            camelContext.registry.bind(toDataSourceRef(), dataSource)
        }
    }

    private fun createHikariDataSource(parsedParams: ParsedParams): HikariDataSource {
        val hikariConfig = HikariConfig()

        // 基本数据库配置
        hikariConfig.jdbcUrl = parsedParams.jdbcUrl
        parsedParams.username?.let { hikariConfig.username = it }
        parsedParams.password?.let { hikariConfig.password = it }

        // PostgreSQL特有配置
        parsedParams.currentSchema?.let {
            hikariConfig.addDataSourceProperty("currentSchema", it)
        }

        // 连接池配置
        parsedParams.maximumPoolSize?.let { hikariConfig.maximumPoolSize = it }
        parsedParams.minimumIdle?.let { hikariConfig.minimumIdle = it }
        parsedParams.connectionTimeout?.let { hikariConfig.connectionTimeout = it }
        parsedParams.idleTimeout?.let { hikariConfig.idleTimeout = it }
        parsedParams.maxLifetime?.let { hikariConfig.maxLifetime = it }
        parsedParams.poolName?.let { hikariConfig.poolName = it }

        // 默认配置（如果未指定）
        if (hikariConfig.maximumPoolSize == 0) {
            hikariConfig.maximumPoolSize = 10
        }
        if (hikariConfig.minimumIdle == 0) {
            hikariConfig.minimumIdle = 5
        }
        if (hikariConfig.connectionTimeout == 0L) {
            hikariConfig.connectionTimeout = 30000
        }

        return HikariDataSource(hikariConfig)
    }

    override fun testConnection(): ConnectionTestResult {
        return testCamelConnection()
    }

    override fun getTestPayload(): Any {
        return "SELECT 1"
    }

    override fun transformMessage(message: Any): Any {
        val sql = parsedParams.sql.trim().uppercase()

        return when {
            // INSERT/UPDATE/DELETE - 命名参数直接使用 Map
            sql.startsWith("INSERT") || sql.startsWith("UPDATE") || sql.startsWith("DELETE") -> {
                when (message) {
                    is Map<*, *> -> message  // 命名参数直接使用 Map
                    is List<*> -> message    // 批量操作
                    else -> mapOf("data" to message)  // 单个值包装
                }
            }

            // SELECT 查询
            sql.startsWith("SELECT") -> {
                when (message) {
                    is Map<*, *> -> message
                    else -> mapOf("param" to message)
                }
            }

            else -> message
        }
    }

    override fun cleanup() {
        // 移除Camel端点缓存，避免重建connector时引用旧资源。
        // 必须先移除端点：否则端点缓存仍持有已关闭的DataSource，
        // 重建后 getEndpoint 会返回旧端点，导致 "HikariDataSource has been closed"。
        runCatching { camelContext.removeEndpoints(endpointUri) }

        // 关闭连接池
        val dataSource = camelContext.registry.lookupByName(toDataSourceRef()) as? HikariDataSource
        dataSource?.close()

        // 从注册表移除
        camelContext.registry.unbind(toDataSourceRef())
    }

}
