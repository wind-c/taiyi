package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.SubscriptionAggInfo
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.storage.SubscriptionRecord.Companion.generateId
import com.wind.taiyi.storage.SubscriptionStorage
import io.vertx.mqtt.MqttTopicSubscription
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.cache.CacheKeyConfiguration
import org.apache.ignite.cache.QueryEntity
import org.apache.ignite.cache.QueryIndex
import org.apache.ignite.cache.QueryIndexType
import org.apache.ignite.cache.query.FieldsQueryCursor
import org.slf4j.LoggerFactory
import javax.cache.CacheException

class IgniteSubscriptionStorage(
    private val ignite: Ignite,
    private val cacheConfig: CacheConfig
): SubscriptionStorage {
    private val logger = LoggerFactory.getLogger(IgniteSubscriptionStorage::class.java)
    private val tableName = CacheName.SUBSCRIPTIONS.uppercase()
    val cache: IgniteCache<String, SubscriptionRecord> = run {
        val cacheConfiguration = createCacheConfiguration().apply {
            IgniteConfigurator.applyCacheExternalConfiguration(this, cacheConfig)
        }
        ignite.getOrCreateCache(cacheConfiguration)
    }

    private fun createCacheConfiguration(): CacheConfiguration<String, SubscriptionRecord> {
        return CacheConfiguration<String, SubscriptionRecord>(CacheName.SUBSCRIPTIONS).apply {
            setKeyConfiguration(CacheKeyConfiguration("String", "shardKey"))
            queryEntities = listOf(
                QueryEntity(String::class.java, SubscriptionRecord::class.java).apply {
                    tableName = this@IgniteSubscriptionStorage.tableName
                    keyFieldName = "id"
                    fields = linkedMapOf(
                        "id" to String::class.java.name,
                        "clientId" to String::class.java.name,
                        "topicFilter" to String::class.java.name,
                        "qos" to Int::class.java.name,
                        "nodeId" to String::class.java.name,
                        "shardKey" to String::class.java.name,
                        "noLocal" to Boolean::class.java.name,
                        "retainAsPublished" to Boolean::class.java.name,
                        "retainHandling" to Int::class.java.name,
                        "createdAt" to Long::class.java.name
                    )

                    indexes = listOf(
                        QueryIndex("clientId"),
                        QueryIndex("topicFilter"),
                        QueryIndex("nodeId"),
                        QueryIndex("shardKey"),
                        QueryIndex(listOf("clientId", "topicFilter"), QueryIndexType.SORTED),
                    )
                }
            )
        }
    }

    override fun addSubscription(clientId: String, subscription: MqttTopicSubscription) {
        val record = SubscriptionRecord.from(clientId, subscription)
        try {
            cache.put(record.id, record)
        } catch (e: CacheException) {
            logger.error("Client: $clientId - Error inserting subscription ${record.topicFilter} into cache", e)
            throw e
        }
    }

    override fun batchAddSubscriptions(clientId: String, subs: List<MqttTopicSubscription>) {
        if (subs.isEmpty()) return

        try {
            val recordMap = subs.associate { sub ->
                val record = SubscriptionRecord.from(clientId, sub)
                record.id to record
            }
            cache.putAll(recordMap)
        } catch (e: CacheException) {
            logger.error("Client: $clientId - Error batch inserting subscriptions", e)
            throw e
        }
    }

    override fun removeSubscription(clientId: String, topicFilter: String) {
        try {
            cache.remove(generateId(clientId, topicFilter))
        } catch (e: CacheException) {
            logger.error("Client: $clientId - Error deleting subscription $topicFilter of $clientId from cache", e)
            throw e
        }
    }

    override fun removeSubscriptionsByClient(clientId: String) {
        val sql = "DELETE FROM $tableName WHERE clientId = ?"
        cache.query(SqlFieldsQuery(sql).setArgs(clientId)).use { it.all }
    }

    override fun getNodeIdsByTopic(topic: String): Set<String> {
        val matchingNodeIds = mutableSetOf<String>()
        val sql = "SELECT DISTINCT nodeId FROM $tableName WHERE topicFilter = ?"
        val cursor = cache.query(SqlFieldsQuery(sql).setArgs(topic))
        cursor.all.forEach{ row ->
            matchingNodeIds.add(row[0] as String)
        }

        return matchingNodeIds
    }

    override fun getSubscriptionsByClient(clientId: String): List<SubscriptionRecord> {
        val sql = "SELECT * FROM $tableName WHERE clientId = ?"
        val cursor = cache.query(SqlFieldsQuery(sql).setArgs(clientId))
        return rowsToRecords(cursor)
    }

    override fun getSubscriptionsByNode(nodeId: String): List<SubscriptionRecord> {
        val sql = "SELECT * FROM $tableName WHERE nodeId = ?"
        val cursor = cache.query(SqlFieldsQuery(sql).setArgs(nodeId))
        return rowsToRecords(cursor)
    }

    override fun getSubscriptionsByTopicNode(localNodeId: String): List<SubscriptionAggInfo> {
        val sql = """
              SELECT topicFilter, nodeId, ARRAY_AGG(clientId) as clientIds
              FROM $tableName
              WHERE nodeId IS NOT NULL AND nodeId != ?
              GROUP BY topicFilter, nodeId
              """.trimIndent().replace("\n", " ")
        val cursor = cache.query(SqlFieldsQuery(sql).setArgs(localNodeId))
        return cursor.all.map { row ->
            // Safely obtain and convert clientIds (handle null and type mismatch situations)
            val clientIds = when (val value = row[2]) {
                is List<*> -> value.filterIsInstance<String>().toMutableSet() // Filter out non-String elements
                else -> mutableSetOf() // Return an empty set when the types do not match.
            }
            SubscriptionAggInfo(
                topicFilter = row[0] as String,
                nodeId = row[1] as String,
                clientIds = clientIds
            )
        }
    }

    override fun getAllSubscriptions(): Map<String, Set<String>> {
        val sql = "SELECT clientId, topicFilter FROM $tableName"
        val cursor = cache.query(SqlFieldsQuery(sql))
        return cursor.all.groupBy({ row -> row[1] as String }, { row -> row[0] as String })
            .mapValues { (_, clientIds) -> clientIds.toSet() }
    }

    override fun getAllShardKeys(): Set<String> {
        val shardKeys = mutableSetOf<String>()
        val sql = "SELECT DISTINCT shardKey FROM $tableName"
        val cursor = cache.query(SqlFieldsQuery(sql))
        cursor.all.forEach{ row ->
            shardKeys.add(row[0] as String)
        }
        return shardKeys
    }

    override fun getSubscriptionsByShardKey(shardKey: String): List<SubscriptionRecord> {
        val sql = "SELECT * FROM $tableName WHERE shardKey = ?"
        val cursor = cache.query(SqlFieldsQuery(sql).setArgs(shardKey))
        return rowsToRecords(cursor)
    }

    private fun rowsToRecords(cursor: FieldsQueryCursor<List<*>>): List<SubscriptionRecord> {
        return cursor.all.map { row ->
            SubscriptionRecord(
                id = row[0] as String,
                clientId = row[1] as String,
                topicFilter = row[2] as String,
                qos = row[3] as Int,
                nodeId = row[4] as String,
                shardKey = row[5] as String,
                noLocal = row[6] as Boolean,
                retainAsPublished = row[7] as Boolean,
                retainHandling = row[8] as Int,
                createdAt = row[9] as Long
            )
        }
    }

    override fun getSubscriptionsAggByShardKey(shardKey: String): List<SubscriptionAggInfo> {
        val sql = """
            SELECT topicFilter, nodeId, clientId
            FROM $tableName
            WHERE shardKey = ?
            """.trimIndent().replace("\n", " ")
        val cursor = cache.query(SqlFieldsQuery(sql).setArgs(shardKey))
        
        val grouped = mutableMapOf<Pair<String, String>, MutableSet<String>>()
        cursor.all.forEach { row ->
            val topicFilter = row[0] as String
            val nodeId = row[1] as String
            val clientId = row[2] as String
            grouped.computeIfAbsent(topicFilter to nodeId) { mutableSetOf() }.add(clientId)
        }
        
        return grouped.map { (key, clientIds) ->
            SubscriptionAggInfo(
                topicFilter = key.first,
                nodeId = key.second,
                clientIds = clientIds
            )
        }
    }

}
