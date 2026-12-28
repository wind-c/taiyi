package com.wind.taiyi.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.ConnectorConfigStorage
import com.wind.taiyi.storage.ignite.IgniteConnectorConfigStorage
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

/**
 * IgniteConnectorConfigStorage 集成测试
 *
 * TDD: 定义 ConnectorConfig 持久化存储的期望行为
 */
class IgniteConnectorConfigStorageTest : AbstractIgniteTest() {

    override fun getTestSuffix(): String = "connector-config"

    private lateinit var storage: ConnectorConfigStorage

    override fun afterIgniteStarted() {
        val cacheConfig = CacheConfig(
            name = "CONNECTOR_CONFIGS",
            cacheMode = "PARTITIONED",
            backups = 0,
            atomicityMode = "ATOMIC",
            writeSynchronizationMode = "PRIMARY_SYNC",
            statisticsEnabled = false,
            indexedTypes = emptyList(),
            expiryPolicy = null,
            evictionPolicy = null
        )
        storage = IgniteConnectorConfigStorage(ignite, cacheConfig)
    }

    @Test
    fun `test save and retrieve connector config`() {
        val config = createConnectorConfig("kafka-1", "Kafka Producer", ConnectorType.KAFKA_PRODUCER)

        assertTrue(storage.saveConnectorConfig(config))

        val retrieved = storage.getConnectorConfig("kafka-1")
        assertNotNull(retrieved)
        assertEquals("kafka-1", retrieved!!.id)
        assertEquals("Kafka Producer", retrieved.name)
        assertEquals(ConnectorType.KAFKA_PRODUCER, retrieved.type)
    }

    @Test
    fun `test get non-existent connector config returns null`() {
        assertNull(storage.getConnectorConfig("non-existent"))
    }

    @Test
    fun `test update connector config`() {
        val original = createConnectorConfig("redis-1", "Redis Original", ConnectorType.REDIS)
        storage.saveConnectorConfig(original)

        val updated = createConnectorConfig("redis-1", "Redis Updated", ConnectorType.REDIS)
        assertTrue(storage.updateConnectorConfig("redis-1", updated))

        val retrieved = storage.getConnectorConfig("redis-1")
        assertEquals("Redis Updated", retrieved!!.name)
    }

    @Test
    fun `test delete connector config`() {
        val config = createConnectorConfig("mysql-1", "MySQL", ConnectorType.MYSQL)
        storage.saveConnectorConfig(config)

        assertTrue(storage.deleteConnectorConfig("mysql-1"))
        assertNull(storage.getConnectorConfig("mysql-1"))
    }

    @Test
    fun `test get all connector configs`() {
        storage.saveConnectorConfig(createConnectorConfig("c1", "Kafka", ConnectorType.KAFKA_PRODUCER))
        storage.saveConnectorConfig(createConnectorConfig("c2", "Redis", ConnectorType.REDIS))
        storage.saveConnectorConfig(createConnectorConfig("c3", "MySQL", ConnectorType.MYSQL))

        val all = storage.getAllConnectorConfigs()
        assertEquals(3, all.size)
    }

    @Test
    fun `test get connector configs by type`() {
        storage.saveConnectorConfig(createConnectorConfig("k1", "Kafka 1", ConnectorType.KAFKA_PRODUCER))
        storage.saveConnectorConfig(createConnectorConfig("k2", "Kafka 2", ConnectorType.KAFKA_PRODUCER))
        storage.saveConnectorConfig(createConnectorConfig("r1", "Redis", ConnectorType.REDIS))

        val kafkaConnectors = storage.getConnectorConfigsByType(ConnectorType.KAFKA_PRODUCER)
        assertEquals(2, kafkaConnectors.size)
        assertTrue(kafkaConnectors.all { it.type == ConnectorType.KAFKA_PRODUCER })

        val redisConnectors = storage.getConnectorConfigsByType(ConnectorType.REDIS)
        assertEquals(1, redisConnectors.size)
    }

    @Test
    fun `test connector config preserves configParams`() {
        val config = ConnectorConfig(
            id = "pg-1",
            name = "PostgreSQL",
            type = ConnectorType.POSTGRESQL,
            configParams = mapOf(
                "url" to "jdbc:postgresql://localhost:5432/mydb",
                "username" to "postgres",
                "password" to "secret",
                "maximumPoolSize" to "20"
            )
        )
        storage.saveConnectorConfig(config)

        val retrieved = storage.getConnectorConfig("pg-1")
        assertNotNull(retrieved)
        assertEquals(4, retrieved!!.configParams.size)
        assertEquals("jdbc:postgresql://localhost:5432/mydb", retrieved.configParams["url"])
        assertEquals("20", retrieved.configParams["maximumPoolSize"])
    }

    private fun createConnectorConfig(id: String, name: String, type: ConnectorType): ConnectorConfig {
        return ConnectorConfig(
            id = id,
            name = name,
            type = type,
            configParams = mapOf("host" to "localhost", "port" to "9092")
        )
    }
}
