package com.wind.taiyi.verticles.ruleengine.connector.producer

import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import com.zaxxer.hikari.HikariDataSource
import org.apache.camel.CamelContext
import org.apache.camel.impl.DefaultCamelContext
import org.apache.camel.support.SimpleRegistry
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class MysqlConnectorTest {

    private lateinit var camelContext: CamelContext
    private lateinit var registry: SimpleRegistry

    @BeforeEach
    fun setUp() {
        registry = SimpleRegistry()
        camelContext = DefaultCamelContext(registry)
    }

    @Test
    fun `should create connector with valid config`() {
        val config = ConnectorConfig(
            id = "test-mysql",
            name = "Test MySQL",
            type = ConnectorType.MYSQL,
            configParams = mapOf(
                "url" to "jdbc:hsqldb:mem:testdb",
                "dataSourceRef" to "testDataSource",
                "sql" to "SELECT * FROM users",
                "username" to "sa",
                "password" to ""
            )
        )

        val connector = MysqlConnector(config, camelContext)

        assertEquals(ConnectorType.MYSQL, connector.type)
        assertEquals("sql:SELECT * FROM users?dataSource=#testDataSource", connector.getCamelEndpointUri())
        assertEquals("testDataSource", connector.toDataSourceRef())
    }

    @Test
    fun `should throw exception when url is missing`() {
        val config = ConnectorConfig(
            id = "test-mysql",
            name = "Test MySQL",
            type = ConnectorType.MYSQL,
            configParams = mapOf(
                "dataSourceRef" to "testDataSource",
                "sql" to "SELECT * FROM users"
            )
        )

        assertThrows<IllegalArgumentException> {
            MysqlConnector(config, camelContext)
        }
    }

    @Test
    fun `should throw exception when dataSourceRef is missing`() {
        val config = ConnectorConfig(
            id = "test-mysql",
            name = "Test MySQL",
            type = ConnectorType.MYSQL,
            configParams = mapOf(
                "url" to "jdbc:hsqldb:mem:testdb",
                "sql" to "SELECT * FROM users"
            )
        )

        assertThrows<IllegalArgumentException> {
            MysqlConnector(config, camelContext)
        }
    }

    @Test
    fun `should register datasource to registry`() {
        val config = ConnectorConfig(
            id = "test-mysql",
            name = "Test MySQL",
            type = ConnectorType.MYSQL,
            configParams = mapOf(
                "url" to "jdbc:hsqldb:mem:testdb",
                "dataSourceRef" to "testDataSource",
                "sql" to "SELECT * FROM users",
                "username" to "sa",
                "password" to ""
            )
        )

        val connector = MysqlConnector(config, camelContext)
        connector.registerToCamelRegistry()

        val dataSource = registry.lookupByName("testDataSource")
        assertNotNull(dataSource)
        assertTrue(dataSource is HikariDataSource)
    }

    @Test
    fun `should transform INSERT message correctly`() {
        val config = ConnectorConfig(
            id = "test-mysql",
            name = "Test MySQL",
            type = ConnectorType.MYSQL,
            configParams = mapOf(
                "url" to "jdbc:hsqldb:mem:testdb",
                "dataSourceRef" to "testDataSource",
                "sql" to "INSERT INTO users (name, email) VALUES (:#name, :#email)",
                "username" to "sa",
                "password" to ""
            )
        )

        val connector = MysqlConnector(config, camelContext)
        val message = mapOf("name" to "John", "email" to "john@example.com")

        val result = connector.transformMessage(message)

        assertEquals(message, result)
    }

    @Test
    fun `should transform SELECT message correctly`() {
        val config = ConnectorConfig(
            id = "test-mysql",
            name = "Test MySQL",
            type = ConnectorType.MYSQL,
            configParams = mapOf(
                "url" to "jdbc:hsqldb:mem:testdb",
                "dataSourceRef" to "testDataSource",
                "sql" to "SELECT * FROM users WHERE id = :#id",
                "username" to "sa",
                "password" to ""
            )
        )

        val connector = MysqlConnector(config, camelContext)
        val message = mapOf("id" to 123)

        val result = connector.transformMessage(message)

        assertEquals(message, result)
    }

    @Test
    fun `should transform single value to map for SELECT`() {
        val config = ConnectorConfig(
            id = "test-mysql",
            name = "Test MySQL",
            type = ConnectorType.MYSQL,
            configParams = mapOf(
                "url" to "jdbc:hsqldb:mem:testdb",
                "dataSourceRef" to "testDataSource",
                "sql" to "SELECT * FROM users",
                "username" to "sa",
                "password" to ""
            )
        )

        val connector = MysqlConnector(config, camelContext)
        val message = "test-value"

        val result = connector.transformMessage(message)

        assertEquals(mapOf("param" to "test-value"), result)
    }

    @Test
    fun `should cleanup datasource correctly`() {
        val config = ConnectorConfig(
            id = "test-mysql",
            name = "Test MySQL",
            type = ConnectorType.MYSQL,
            configParams = mapOf(
                "url" to "jdbc:hsqldb:mem:testdb",
                "dataSourceRef" to "testDataSource",
                "sql" to "SELECT * FROM users",
                "username" to "sa",
                "password" to ""
            )
        )

        val connector = MysqlConnector(config, camelContext)
        connector.registerToCamelRegistry()

        // Verify datasource is registered
        assertNotNull(registry.lookupByName("testDataSource"))

        // Cleanup
        connector.cleanup()

        // Verify datasource is removed
        assertNull(registry.lookupByName("testDataSource"))
    }

    @Test
    fun `should create datasource with custom pool settings`() {
        val config = ConnectorConfig(
            id = "test-mysql",
            name = "Test MySQL",
            type = ConnectorType.MYSQL,
            configParams = mapOf(
                "url" to "jdbc:hsqldb:mem:testdb",
                "dataSourceRef" to "testDataSource",
                "sql" to "SELECT * FROM users",
                "username" to "sa",
                "password" to "",
                "maximumPoolSize" to "20",
                "minimumIdle" to "8",
                "connectionTimeout" to "60000",
                "poolName" to "customPool"
            )
        )

        val connector = MysqlConnector(config, camelContext)
        connector.registerToCamelRegistry()

        val dataSource = registry.lookupByName("testDataSource") as HikariDataSource
        assertEquals(20, dataSource.maximumPoolSize)
        assertEquals(8, dataSource.minimumIdle)
        assertEquals(60000, dataSource.connectionTimeout)
        assertEquals("customPool", dataSource.poolName)
    }
}