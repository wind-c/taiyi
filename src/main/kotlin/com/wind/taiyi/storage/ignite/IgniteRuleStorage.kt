package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.exception.StorageQuotaResource
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import com.wind.taiyi.verticles.ruleengine.rule.RuleConditionType
import com.wind.taiyi.verticles.ruleengine.rule.EventType
import com.wind.taiyi.storage.RuleStorage
import org.apache.ignite.Ignite
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.cache.QueryEntity
import org.apache.ignite.cache.QueryIndex
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.slf4j.LoggerFactory

class IgniteRuleStorage(
    private val ignite: Ignite,
    private val cacheConfig: CacheConfig,
    private val quotaLedger: IgniteQuotaLedger? = null
): RuleStorage {
    private val logger = LoggerFactory.getLogger(IgniteRuleStorage::class.java)
    private val tableName = CacheName.RULES.uppercase()

    val cache: IgniteCache<String, RuleConfig> = run {
        ignite.getOrCreateCache(createCacheConfiguration(cacheConfig))
    }

    override fun saveRule(rule: RuleConfig): Boolean {
        return try {
            // Config changes are low-volume; write synchronously so callers can
            // publish a cluster-wide reload only after the entry is persisted.
            if (quotaLedger != null) {
                quotaLedger.putConfig(StorageQuotaResource.RULES, cache, rule.ruleId, rule)
            } else {
                cache.put(rule.ruleId, rule)
            }
            logger.debug("Rule: ${rule.ruleId} - Saved")
            true
        } catch (e: IgniteException) {
            logger.error("Rule: ${rule.ruleId} - Error saving rule info", e)
            false
        }
    }

    override fun getRule(ruleId: String): RuleConfig? {
        return try {
            cache.get(ruleId)
        } catch (e: IgniteException) {
            logger.error("Rule: $ruleId - Error getting rule info", e)
            null
        }
    }

    override fun updateRule(ruleId: String, rule: RuleConfig): Boolean {
        val sql = """  
            UPDATE $tableName   
            SET name = ?, script = ?, actionIds = ?, topicFilter = ?,   
                eventType = ?, conditionType = ?, enabled = ?,   
                priority = ?, description = ?  
            WHERE ruleId = ?  
        """.trimIndent().replace("\n", " ")

        return try {
            val result = cache.query(
                SqlFieldsQuery(sql).setArgs(
                    rule.name, rule.script, rule.actionIds, rule.topicFilter,
                    rule.eventType, rule.conditionType, rule.enabled,
                    rule.priority, rule.description, ruleId
                )
            ).all

            if (result.isNotEmpty()) {
                val updateCount = (result.firstOrNull()?.first() as? Long) ?: 0L
                updateCount > 0
            } else {
                false
            }
        } catch (e: Exception) {
            logger.error("Rule: $ruleId - Error updating rule", e)
            false
        }
    }

    override fun deleteRule(ruleId: String): Boolean {
        return try {
            if (quotaLedger != null) {
                quotaLedger.removeConfig(StorageQuotaResource.RULES, cache, ruleId)
            } else {
                val exists = cache.containsKey(ruleId)
                if (exists) {
                    cache.remove(ruleId)
                }
                exists
            }
        } catch (e: IgniteException) {
            logger.error("Rule: $ruleId - Error deleting rule", e)
            false
        }
    }

    override fun enableRule(ruleId: String): Boolean {
        val sql = "UPDATE $tableName SET enabled = true WHERE ruleId = ?"
        return executeUpdate(sql, ruleId)
    }

    override fun disableRule(ruleId: String): Boolean {
        val sql = "UPDATE $tableName SET enabled = false WHERE ruleId = ?"
        return executeUpdate(sql, ruleId)
    }

    override fun getRulesByEventType(eventType: EventType): List<RuleConfig> {
        val sql = "SELECT * FROM $tableName WHERE eventType = ? AND enabled = true ORDER BY priority DESC"
        return executeQuery(sql, eventType)
    }

    override fun getAllEnabledRules(): List<RuleConfig> {
        val sql = "SELECT * FROM $tableName WHERE enabled = true ORDER BY priority DESC"
        return executeQuery(sql)
    }

    override fun getAllRules(): List<RuleConfig> {
        val sql = "SELECT * FROM $tableName ORDER BY priority DESC"
        return executeQuery(sql)
    }

    private fun executeUpdate(sql: String, vararg args: Any): Boolean {
        return try {
            val result = cache.query(SqlFieldsQuery(sql).setArgs(*args)).all
            if (result.isNotEmpty()) {
                val updateCount = (result.firstOrNull()?.first() as? Long) ?: 0L
                updateCount > 0
            } else {
                false
            }
        } catch (e: IgniteException) {
            logger.error("Error executing update: $sql", e)
            false
        }
    }

    private fun executeQuery(sql: String, vararg args: Any): List<RuleConfig> {
        val cursor = cache.query(SqlFieldsQuery(sql).setArgs(*args))
        return cursor.all.map { row ->
            val eventTypeVal = row[5]
            val conditionTypeVal = row[6]
            RuleConfig(
                ruleId = row[0] as String,
                name = row[1] as String,
                script = row[2] as String,
                actionIds = row[3] as List<String>,
                topicFilter = row[4] as String,
                eventType = when (eventTypeVal) {
                    is EventType -> eventTypeVal
                    is String -> EventType.valueOf(eventTypeVal)
                    else -> EventType.MESSAGE_PUBLISH
                },
                conditionType = when (conditionTypeVal) {
                    is RuleConditionType -> conditionTypeVal
                    is String -> RuleConditionType.valueOf(conditionTypeVal)
                    else -> RuleConditionType.SQL
                },
                enabled = row[7] as Boolean,
                priority = row[8] as Int,
                description = row[9] as? String
            )
        }
    }

    companion object {
        internal fun createCacheConfiguration(cacheConfig: CacheConfig): CacheConfiguration<String, RuleConfig> {
            return CacheConfiguration<String, RuleConfig>(CacheName.RULES).apply {
                queryEntities = listOf(
                    QueryEntity(String::class.java, RuleConfig::class.java).apply {
                        tableName = CacheName.RULES.uppercase()
                        keyFieldName = "ruleId"
                        fields = linkedMapOf(
                            "ruleId" to String::class.java.name,
                            "name" to String::class.java.name,
                            "script" to String::class.java.name,
                            "actionIds" to "java.util.List<String>",
                            "topicFilter" to String::class.java.name,
                            "eventType" to EventType::class.java.name,
                            "conditionType" to RuleConditionType::class.java.name,
                            "enabled" to Boolean::class.java.name,
                            "priority" to Int::class.java.name,
                            "description" to String::class.java.name
                        )

                        fieldsPrecision = mapOf(
                            "ruleId" to 64,
                            "name" to 128,
                            "topicFilter" to 256,
                            "description" to 512
                        )

                        indexes = listOf(
                            QueryIndex("name"),
                            QueryIndex("eventType"),
                            QueryIndex("enabled"),
                            QueryIndex("priority"),
                            QueryIndex("conditionType")
                        )
                    }
                )
                IgniteConfigurator.applyCacheExternalConfiguration(this, cacheConfig)
            }
        }
    }
}
