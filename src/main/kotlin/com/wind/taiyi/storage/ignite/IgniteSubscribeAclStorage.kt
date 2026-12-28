package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.exception.StorageQuotaResource
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.SubscribeAclRule
import com.wind.taiyi.storage.SubscribeAclStorage
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.cache.CacheKeyConfiguration
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.IgniteException
import org.slf4j.LoggerFactory
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.cache.QueryEntity
import org.apache.ignite.cache.QueryIndex
import org.apache.ignite.cache.QueryIndexType

class IgniteSubscribeAclStorage(
    private val ignite: Ignite,
    private val cacheConfig: CacheConfig,
    private val quotaLedger: IgniteQuotaLedger? = null
) : SubscribeAclStorage {

    private val tableName = CacheName.SUBSCRIBE_ACL.uppercase()
    val cache: IgniteCache<String, SubscribeAclRule> = run {
        ignite.getOrCreateCache(createCacheConfiguration(cacheConfig))
    }

    override fun saveAclRule(rule: SubscribeAclRule) {
        val id = rule.id ?: generateId(rule.clientId, rule.topicPattern)
        try {
            if (quotaLedger != null) {
                quotaLedger.putConfig(StorageQuotaResource.SUBSCRIBE_ACL, cache, id, rule)
            } else {
                cache.put(id, rule)
            }
            logger.debug("SubscribeAclRule: $id - Saved")
        } catch (e: IgniteException) {
            logger.error("SubscribeAclRule: $id - Error saving", e)
            throw e
        }
    }

    override fun getAclRule(clientId: String, topicPattern: String): SubscribeAclRule? {
        val sql = "SELECT * FROM $tableName WHERE clientId = ? AND topicPattern = ?"
        val cursor = cache.query(SqlFieldsQuery(sql).setArgs(clientId, topicPattern))

        return cursor.all.firstOrNull()?.let { row ->
            SubscribeAclRule(
                id = row[0] as String,
                clientId = row[1] as String,
                topicPattern = row[2] as String,
                allowed = row[3] as Boolean,
                createdAt = row[4] as Long
            )
        }
    }

    override fun removeAclRule(clientId: String, topicPattern: String): Boolean {
        if (quotaLedger != null) {
            quotaLedger.removeConfigEntries(StorageQuotaResource.SUBSCRIBE_ACL, cache) {
                val query = "SELECT id FROM $tableName WHERE clientId = ? AND topicPattern = ?"
                cache.query(SqlFieldsQuery(query).setArgs(clientId, topicPattern)).use { cursor ->
                    cursor.all.map { it[0] as String }
                }
            }
            return true
        }
        val sql = "DELETE FROM $tableName WHERE clientId = ? AND topicPattern = ?"
        cache.query(SqlFieldsQuery(sql).setArgs(clientId, topicPattern)).all
        return true
    }

    override fun removeAclRuleById(id: String): Boolean {
        if (quotaLedger != null) {
            quotaLedger.removeConfigEntries(StorageQuotaResource.SUBSCRIBE_ACL, cache) { listOf(id) }
            return true
        }
        val sql = "DELETE FROM $tableName WHERE id = ?"
        cache.query(SqlFieldsQuery(sql).setArgs(id)).all
        return true
    }

    override fun updateAclRule(clientId: String, topicPattern: String, allowed: Boolean): Boolean {
        val sql = """
                UPDATE $tableName
                SET allowed = ?
                WHERE clientId = ? AND topicPattern = ?
            """.trimIndent().replace("\n", " ")
        cache.query(SqlFieldsQuery(sql).setArgs(allowed, clientId, topicPattern)).all
        return true
    }

    override fun updateAclRuleById(id: String, allowed: Boolean): Boolean {
        val sql = """
                UPDATE $tableName
                SET allowed = ?
                WHERE id = ?
            """.trimIndent().replace("\n", " ")
        cache.query(SqlFieldsQuery(sql).setArgs(allowed, id)).all
        return true
    }

    override fun getClientAclRules(clientId: String): Map<String, SubscribeAclRule> {
        val sql = "SELECT * FROM $tableName WHERE clientId = ?"
        val cursor = cache.query(SqlFieldsQuery(sql).setArgs(clientId))

        return cursor.all.associate { row ->
            val topicPattern = row[2] as String
            val rule = SubscribeAclRule(
                id = row[0] as String,
                clientId = row[1] as String,
                topicPattern = topicPattern,
                allowed = row[3] as Boolean,
                createdAt = row[4] as Long
            )
            topicPattern to rule
        }
    }

    override fun getSimpleAclRulesByClient(clientId: String): List<Pair< String, Boolean>> {
        val sql = "SELECT topicPattern, allowed FROM $tableName WHERE clientId = ?"
        val cursor = cache.query(SqlFieldsQuery(sql).setArgs(clientId))

        return cursor.all.map { row ->
            val topicPattern = row[0] as String
            val allowed = row[1] as Boolean
            topicPattern to allowed
        }
    }

    override fun getAllAclRules(): List<SubscribeAclRule> {
        val sql = "SELECT * FROM $tableName"
        val cursor = cache.query(SqlFieldsQuery(sql))

        return cursor.all.map { row ->
            SubscribeAclRule(
                id = row[0] as String,
                clientId = row[1] as String,
                topicPattern = row[2] as String,
                allowed = row[3] as Boolean,
                createdAt = row[4] as Long
            )
        }
    }

    private fun generateId(clientId: String, topicPattern: String): String {
        return "$clientId:$topicPattern"
    }

    companion object {
        private val logger = org.slf4j.LoggerFactory.getLogger(IgniteSubscribeAclStorage::class.java)

        internal fun createCacheConfiguration(cacheConfig: CacheConfig): CacheConfiguration<String, SubscribeAclRule> {
            return CacheConfiguration<String, SubscribeAclRule>(CacheName.SUBSCRIBE_ACL).apply {
                setKeyConfiguration(CacheKeyConfiguration("String", "clientId"))
                queryEntities = listOf(
                    QueryEntity(String::class.java, SubscribeAclRule::class.java).apply {
                        tableName = CacheName.SUBSCRIBE_ACL.uppercase()
                        keyFieldName = "id"
                        fields = linkedMapOf(
                            "id" to String::class.java.name,
                            "clientId" to String::class.java.name,
                            "topicPattern" to String::class.java.name,
                            "allowed" to Boolean::class.java.name,
                            "createdAt" to Long::class.java.name
                        )
                        indexes = listOf(
                            QueryIndex("clientId"),
                            QueryIndex("topicPattern"),
                            QueryIndex(listOf("clientId", "topicPattern"), QueryIndexType.SORTED),
                        )
                    }
                )
                IgniteConfigurator.applyCacheExternalConfiguration(this, cacheConfig)
            }
        }
    }
}
