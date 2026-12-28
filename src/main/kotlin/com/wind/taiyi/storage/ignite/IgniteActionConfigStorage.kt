package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.exception.StorageQuotaResource
import com.wind.taiyi.storage.ActionConfigStorage
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import com.wind.taiyi.verticles.ruleengine.action.ActionType
import com.wind.taiyi.verticles.ruleengine.action.ExecutionMode
import com.wind.taiyi.verticles.ruleengine.action.RetryConfig
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.cache.QueryEntity
import org.apache.ignite.cache.QueryIndex
import org.slf4j.LoggerFactory

/**
 * ActionConfig 的 Ignite 持久化存储实现
 */
class IgniteActionConfigStorage(
    private val ignite: Ignite,
    private val cacheConfig: CacheConfig,
    private val quotaLedger: IgniteQuotaLedger? = null
) : ActionConfigStorage {

    private val logger = LoggerFactory.getLogger(IgniteActionConfigStorage::class.java)
    private val tableName = CacheName.ACTION_CONFIGS.uppercase()

    val cache: IgniteCache<String, ActionConfig> = run {
        ignite.getOrCreateCache(createCacheConfiguration(cacheConfig))
    }

    override fun saveActionConfig(config: ActionConfig): Boolean {
        return try {
            // Config changes are low-volume; write synchronously so callers can
            // publish a cluster-wide reload only after the entry is persisted.
            if (quotaLedger != null) {
                quotaLedger.putConfig(StorageQuotaResource.ACTION_CONFIGS, cache, config.id, config)
            } else {
                cache.put(config.id, config)
            }
            logger.debug("ActionConfig: ${config.id} - Saved")
            true
        } catch (e: IgniteException) {
            logger.error("ActionConfig: ${config.id} - Error saving", e)
            false
        }
    }

    override fun getActionConfig(actionId: String): ActionConfig? {
        return try {
            cache.get(actionId)
        } catch (e: IgniteException) {
            logger.error("ActionConfig: $actionId - Error getting", e)
            null
        }
    }

    override fun updateActionConfig(actionId: String, config: ActionConfig): Boolean {
        val sql = """
            UPDATE $tableName
            SET name = ?, type = ?, connectorId = ?, actionParams = ?,
                maxAttempts = ?, initialDelayMs = ?, delayMultiplier = ?,
                executionMode = ?, enabled = ?
            WHERE actionId = ?
        """.trimIndent().replace("\n", " ")

        return try {
            val retry = config.retry ?: RetryConfig()
            val result = cache.query(
                SqlFieldsQuery(sql).setArgs(
                    config.name, config.type, config.connectorId,
                    config.actionParams,
                    retry.maxAttempts, retry.initialDelayMs, retry.delayMultiplier,
                    config.executionMode, config.enabled,
                    actionId
                )
            ).all

            if (result.isNotEmpty()) {
                val updateCount = (result.firstOrNull()?.first() as? Long) ?: 0L
                updateCount > 0
            } else {
                // Fallback: put the whole object through the same quota admission.
                if (quotaLedger != null) {
                    quotaLedger.putConfig(StorageQuotaResource.ACTION_CONFIGS, cache, actionId, config)
                } else {
                    cache.put(actionId, config)
                }
                true
            }
        } catch (e: Exception) {
            logger.error("ActionConfig: $actionId - Error updating", e)
            // Fallback: put the whole object through the same quota admission.
            try {
                if (quotaLedger != null) {
                    quotaLedger.putConfig(StorageQuotaResource.ACTION_CONFIGS, cache, actionId, config)
                } else {
                    cache.put(actionId, config)
                }
                true
            } catch (ex: IgniteException) {
                logger.error("ActionConfig: $actionId - Fallback put also failed", ex)
                false
            }
        }
    }

    override fun replaceActionConfig(expected: ActionConfig, replacement: ActionConfig): Boolean {
        require(expected.id == replacement.id) { "Action ID cannot change during replacement" }
        return cache.withNoRetries().replace(expected.id, expected, replacement)
    }

    override fun deleteActionConfig(actionId: String): Boolean {
        return try {
            if (quotaLedger != null) {
                quotaLedger.removeConfig(StorageQuotaResource.ACTION_CONFIGS, cache, actionId)
            } else {
                cache.remove(actionId)
            }
            true
        } catch (e: IgniteException) {
            logger.error("ActionConfig: $actionId - Error deleting", e)
            false
        }
    }

    override fun getAllActionConfigs(): List<ActionConfig> {
        return queryActionConfigs(SqlFieldsQuery("SELECT _val FROM $tableName"))
    }

    override fun getActionConfigsByConnectorId(connectorId: String): List<ActionConfig> {
        val sql = "SELECT _val FROM $tableName WHERE connectorId = ?"
        return try {
            queryActionConfigs(SqlFieldsQuery(sql).setArgs(connectorId))
        } catch (e: IgniteException) {
            logger.error("Error getting action configs by connectorId: $connectorId", e)
            emptyList()
        }
    }

    private fun queryActionConfigs(query: SqlFieldsQuery): List<ActionConfig> {
        return cache.query(query).all.map { row -> row.single() as ActionConfig }
    }

    companion object {
        internal fun createCacheConfiguration(cacheConfig: CacheConfig): CacheConfiguration<String, ActionConfig> {
            return CacheConfiguration<String, ActionConfig>(CacheName.ACTION_CONFIGS).apply {
                queryEntities = listOf(
                    QueryEntity(String::class.java, ActionConfig::class.java).apply {
                        tableName = CacheName.ACTION_CONFIGS.uppercase()
                        keyFieldName = "actionId"
                        fields = linkedMapOf(
                            "actionId" to String::class.java.name,
                            "name" to String::class.java.name,
                            "type" to ActionType::class.java.name,
                            "connectorId" to String::class.java.name,
                            "actionParams" to "java.util.Map",
                            "maxAttempts" to Int::class.java.name,
                            "initialDelayMs" to Long::class.java.name,
                            "delayMultiplier" to Double::class.java.name,
                            "executionMode" to ExecutionMode::class.java.name,
                            "enabled" to Boolean::class.java.name
                        )

                        fieldsPrecision = mapOf(
                            "actionId" to 64,
                            "name" to 128,
                            "connectorId" to 64
                        )

                        indexes = listOf(
                            QueryIndex("connectorId"),
                            QueryIndex("type"),
                            QueryIndex("enabled")
                        )
                    }
                )
                IgniteConfigurator.applyCacheExternalConfiguration(this, cacheConfig)
            }
        }
    }
}
