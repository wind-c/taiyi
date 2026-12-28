package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.exception.StorageQuotaResource
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.ConnectorConfigStorage
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.cache.QueryEntity
import org.apache.ignite.cache.QueryIndex
import org.apache.ignite.configuration.CacheConfiguration
import org.slf4j.LoggerFactory

/**
 * ConnectorConfig 的 Ignite 持久化存储实现
 */
class IgniteConnectorConfigStorage(
    private val ignite: Ignite,
    private val cacheConfig: CacheConfig,
    private val quotaLedger: IgniteQuotaLedger? = null
) : ConnectorConfigStorage {

    private val logger = LoggerFactory.getLogger(IgniteConnectorConfigStorage::class.java)
    private val tableName = CacheName.CONNECTOR_CONFIGS.uppercase()

    val cache: IgniteCache<String, ConnectorConfig> = run {
        ignite.getOrCreateCache(createCacheConfiguration(cacheConfig))
    }

    override fun saveConnectorConfig(config: ConnectorConfig): Boolean {
        return try {
            // Config changes are low-volume; write synchronously so callers can
            // publish a cluster-wide reload only after the entry is persisted.
            if (quotaLedger != null) {
                quotaLedger.putConfig(StorageQuotaResource.CONNECTOR_CONFIGS, cache, config.id, config)
            } else {
                cache.put(config.id, config)
            }
            logger.debug("ConnectorConfig: ${config.id} - Saved")
            true
        } catch (e: IgniteException) {
            logger.error("ConnectorConfig: ${config.id} - Error saving", e)
            false
        }
    }

    override fun getConnectorConfig(connectorId: String): ConnectorConfig? {
        return try {
            cache.get(connectorId)
        } catch (e: IgniteException) {
            logger.error("ConnectorConfig: $connectorId - Error getting", e)
            null
        }
    }

    override fun updateConnectorConfig(connectorId: String, config: ConnectorConfig): Boolean {
        val sql = """
            UPDATE $tableName
            SET name = ?, type = ?, configParams = ?
            WHERE connectorId = ?
        """.trimIndent().replace("\n", " ")

        return try {
            val result = cache.query(
                SqlFieldsQuery(sql).setArgs(
                    config.name, config.type, config.configParams,
                    connectorId
                )
            ).all

            if (result.isNotEmpty()) {
                val updateCount = (result.firstOrNull()?.first() as? Long) ?: 0L
                updateCount > 0
            } else {
                // Fallback: put the whole object through the same quota admission.
                if (quotaLedger != null) {
                    quotaLedger.putConfig(StorageQuotaResource.CONNECTOR_CONFIGS, cache, connectorId, config)
                } else {
                    cache.put(connectorId, config)
                }
                true
            }
        } catch (e: Exception) {
            logger.error("ConnectorConfig: $connectorId - Error updating", e)
            // Fallback: put the whole object through the same quota admission.
            try {
                if (quotaLedger != null) {
                    quotaLedger.putConfig(StorageQuotaResource.CONNECTOR_CONFIGS, cache, connectorId, config)
                } else {
                    cache.put(connectorId, config)
                }
                true
            } catch (ex: IgniteException) {
                logger.error("ConnectorConfig: $connectorId - Fallback put also failed", ex)
                false
            }
        }
    }

    override fun replaceConnectorConfig(expected: ConnectorConfig, replacement: ConnectorConfig): Boolean {
        require(expected.id == replacement.id) { "Connector ID cannot change during replacement" }
        return cache.withNoRetries().replace(expected.id, expected, replacement)
    }

    override fun deleteConnectorConfig(connectorId: String): Boolean {
        return try {
            if (quotaLedger != null) {
                quotaLedger.removeConfig(StorageQuotaResource.CONNECTOR_CONFIGS, cache, connectorId)
            } else {
                cache.remove(connectorId)
            }
            true
        } catch (e: IgniteException) {
            logger.error("ConnectorConfig: $connectorId - Error deleting", e)
            false
        }
    }

    override fun getAllConnectorConfigs(): List<ConnectorConfig> {
        val cursor = cache.query(SqlFieldsQuery("SELECT * FROM $tableName"))
        return cursor.all.map { row -> mapRowToConnectorConfig(row) }
    }

    override fun getConnectorConfigsByType(type: ConnectorType): List<ConnectorConfig> {
        val sql = "SELECT * FROM $tableName WHERE type = ?"
        return try {
            val cursor = cache.query(SqlFieldsQuery(sql).setArgs(type))
            cursor.all.map { row -> mapRowToConnectorConfig(row) }
        } catch (e: IgniteException) {
            logger.error("Error getting connector configs by type: $type", e)
            emptyList()
        }
    }

    @Suppress("UNCHECKED_CAST")
    private fun mapRowToConnectorConfig(row: List<Any?>): ConnectorConfig {
        val configParams = (row[3] as? Map<String, String>) ?: emptyMap()
        val typeVal = row[2]
        return ConnectorConfig(
            id = row[0] as String,
            name = row[1] as String,
            type = when (typeVal) {
                is ConnectorType -> typeVal
                is String -> ConnectorType.valueOf(typeVal)
                else -> ConnectorType.HTTP
            },
            configParams = configParams
        )
    }

    companion object {
        internal fun createCacheConfiguration(cacheConfig: CacheConfig): CacheConfiguration<String, ConnectorConfig> {
            return CacheConfiguration<String, ConnectorConfig>(CacheName.CONNECTOR_CONFIGS).apply {
                queryEntities = listOf(
                    QueryEntity(String::class.java, ConnectorConfig::class.java).apply {
                        tableName = CacheName.CONNECTOR_CONFIGS.uppercase()
                        keyFieldName = "connectorId"
                        fields = linkedMapOf(
                            "connectorId" to String::class.java.name,
                            "name" to String::class.java.name,
                            "type" to ConnectorType::class.java.name,
                            "configParams" to "java.util.Map"
                        )

                        fieldsPrecision = mapOf(
                            "connectorId" to 64,
                            "name" to 128
                        )

                        indexes = listOf(
                            QueryIndex("type"),
                            QueryIndex("name")
                        )
                    }
                )
                IgniteConfigurator.applyCacheExternalConfiguration(this, cacheConfig)
            }
        }
    }
}
