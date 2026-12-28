package com.wind.taiyi.storage.ignite

import com.wind.taiyi.Application
import com.wind.taiyi.codec.MqttPropertiesJson
import com.wind.taiyi.codec.expiresAtMillis
import com.wind.taiyi.common.GlobalConstant
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.RetainedMessage
import com.wind.taiyi.storage.RetainedMessageStorage
import com.wind.taiyi.storage.RetainedMaintenance
import com.wind.taiyi.storage.RetainedMaintenanceResult
import com.wind.taiyi.storage.RetainedReplayPage
import com.wind.taiyi.utils.MqttPropertyWrapper
import com.wind.taiyi.utils.MqttPropertyWrapper.setSingleIntegerProp
import com.wind.taiyi.utils.TopicMatcher
import io.vertx.mqtt.messages.MqttPublishMessage
import io.vertx.core.json.JsonArray
import io.netty.handler.codec.mqtt.MqttProperties
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.apache.ignite.cache.QueryEntity
import org.apache.ignite.cache.QueryIndex
import org.apache.ignite.cache.CacheAtomicityMode
import org.apache.ignite.cache.CacheMode
import org.apache.ignite.cache.CacheWriteSynchronizationMode
import org.apache.ignite.cache.PartitionLossPolicy
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.cache.query.ScanQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.lang.IgniteClosure
import org.slf4j.LoggerFactory
import java.io.Serializable
import java.time.Clock
import javax.cache.processor.EntryProcessor
import javax.cache.processor.MutableEntry
import javax.cache.Cache
import javax.cache.expiry.Duration

/** 基于 Ignite 的保留消息存储。通配符回放按主题索引分页，再校验匹配和过期时间。 */
class IgniteRetainedMessageStorage(
    private val ignite: Ignite,
    private val cacheConfig: CacheConfig,
    private val clock: Clock = Clock.systemUTC(),
    private val quotaLedger: IgniteQuotaLedger? = null
) : RetainedMessageStorage {

    private val logger = LoggerFactory.getLogger(IgniteRetainedMessageStorage::class.java)
    private val tableName = CacheName.RETAINED_MESSAGES.uppercase()

    override fun openMaintenance(): RetainedMaintenance = ExpiryMaintenance()

    private inner class ExpiryMaintenance : RetainedMaintenance {
        private val scan = MaintenanceScan {
            cache.query(ScanQuery<String, RetainedMessageRecord>().setPageSize(32), RetainedExpiryProjection())
        }
        private var topology = ignite.cluster().topologyVersion()
        private var resetRequired = false
        private var closed = false

        override fun step(maxScanned: Int): RetainedMaintenanceResult {
            check(!closed) { "Retained maintenance is closed" }
            require(maxScanned in 1..1000) { "Retained scan budget must be between 1 and 1000" }
            var scanned = 0
            var removed = 0
            var failedRecords = 0
            try {
                val currentTopology = ignite.cluster().topologyVersion()
                if (resetRequired || currentTopology != topology) {
                    scan.close()
                    topology = currentTopology
                    resetRequired = false
                }
                var exhausted = false
                while (scanned < maxScanned) {
                    val candidate = scan.nextOrNull()
                    if (candidate == null) {
                        exhausted = true
                        break
                    }
                    scanned++
                    val deleted = try {
                        val nowMillis = clock.millis()
                        val expired = remainingExpirySeconds(candidate.propertiesJson, candidate.timestamp, nowMillis) == 0L
                        if (expired) {
                            if (quotaLedger != null) {
                                quotaLedger.removeExpiredRetained(cache, candidate.topic, nowMillis)
                            } else {
                                cache.invoke(candidate.topic, RemoveExpiredRetainedProcessor(nowMillis)) == true
                            }
                        } else false
                    } catch (failure: Exception) {
                        // Keep the cursor past a poison row so it cannot starve later records.
                        failedRecords++
                        logger.warn("Failed to expire retained message for topic: {}", candidate.topic, failure)
                        continue
                    }
                    if (deleted) {
                        removed++
                        Application.metricsCollector?.decrementRetainedMessages()
                    }
                }
                if (!exhausted) exhausted = scan.finishPassIfExhausted()
                return RetainedMaintenanceResult(scanned, removed, failedRecords, !exhausted)
            } catch (failure: Exception) {
                resetRequired = true
                runCatching { scan.close() }.onFailure { if (it !== failure) failure.addSuppressed(it) }
                throw failure
            }
        }

        override fun close() {
            closed = true
            scan.close()
        }
    }

    val cache: IgniteCache<String, RetainedMessageRecord> = run {
        ignite.getOrCreateCache(createCacheConfiguration(cacheConfig))
    }

    override fun saveRetainedMessage(topic: String, message: MqttPublishMessage, receivedAtMillis: Long?) {
        val record = RetainedMessageRecord.fromMessage(topic, message).apply {
            timestamp = receivedAtMillis ?: clock.millis()
        }
        try {
            val isNew = if (quotaLedger != null) {
                quotaLedger.putRetained(cache, topic, record)
            } else {
                val created = !cache.containsKey(topic)
                cache.put(topic, record)
                created
            }
            if (isNew) {
                Application.metricsCollector?.incrementRetainedMessages()
            }
        } catch (e: IgniteException) {
            logger.error("Failed to save retained message for topic: $topic", e)
            throw e
        }
    }

    override fun saveRetainedMessageBatch(messages: Map<String, MqttPublishMessage>) {
        if (messages.isEmpty()) return
        val nowMillis = clock.millis()
        val records = messages.mapValues { RetainedMessageRecord.fromMessage(it.key, it.value).apply { timestamp = nowMillis } }
        try {
            val newCount = if (quotaLedger != null) {
                quotaLedger.putRetainedBatch(cache, records)
            } else {
                val created = messages.keys.count { !cache.containsKey(it) }
                cache.putAll(records)
                created
            }
            repeat(newCount) { Application.metricsCollector?.incrementRetainedMessages() }
        } catch (e: IgniteException) {
            logger.error("Failed batch save retained messages", e)
            throw e
        }
    }

    override fun removeRetainedMessage(topic: String): Boolean {
        return try {
            val removed = if (quotaLedger != null) quotaLedger.removeRetained(cache, topic) else cache.remove(topic)
            if (removed) {
                Application.metricsCollector?.decrementRetainedMessages()
            }
            removed
        } catch (e: IgniteException) {
            logger.error("Failed to remove retained message for topic: $topic", e)
            throw e
        }
    }

    override fun removeRetainedMessageBatch(topics: Set<String>) {
        try {
            val removedCount = if (quotaLedger != null) {
                quotaLedger.removeRetainedBatch(cache, topics)
            } else {
                var removed = 0
                for (topic in topics) {
                    if (cache.remove(topic)) removed++
                }
                removed
            }
            repeat(removedCount) { Application.metricsCollector?.decrementRetainedMessages() }
        } catch (e: IgniteException) {
            logger.error("Failed batch remove retained messages", e)
            throw e
        }
    }

    override fun getRetainedMessage(topic: String): RetainedMessage? {
        return try {
            val record = cache.get(topic) ?: return null
            val nowMillis = clock.millis()
            val remaining = remainingExpirySeconds(record, nowMillis)
            if (remaining == 0L) {
                // RetainedMessageRecord equality is topic-only. Recheck the current
                // record under the same quota lock so a fresh same-topic write survives.
                val removed = if (quotaLedger != null) {
                    quotaLedger.removeExpiredRetained(cache, topic, nowMillis)
                } else {
                    cache.invoke(topic, RemoveExpiredRetainedProcessor(nowMillis)) == true
                }
                if (removed) {
                    Application.metricsCollector?.decrementRetainedMessages()
                }
                null
            } else {
                val message = record.toMqttPublishMessage()
                val expiresAtMillis = message.expiresAtMillis(record.timestamp)
                if (remaining != null) {
                    message.properties().setSingleIntegerProp(
                        MqttPropertyWrapper.MqttPropType.PUBLICATION_EXPIRY_INTERVAL,
                        remaining.toInt()
                    )
                }
                RetainedMessage(message, expiresAtMillis)
            }
        } catch (e: IgniteException) {
            logger.error("Failed to get retained message for topic: $topic", e)
            throw e
        }
    }

    override fun readRetainedPage(topicPattern: String, afterTopic: String?, maxCandidates: Int): RetainedReplayPage {
        require(maxCandidates in 1..1000) { "Retained replay page budget must be between 1 and 1000" }
        val wildcardIndex = topicPattern.indexOfFirst { it == '+' || it == '#' }
        if (wildcardIndex < 0) {
            val message = if (afterTopic == null || topicPattern > afterTopic) getRetainedMessage(topicPattern) else null
            return RetainedReplayPage(listOfNotNull(message), null)
        }

        val prefix = topicPattern.substring(0, wildcardIndex).takeIf { it.endsWith('/') }
        val bounds = mutableListOf<String>()
        val args = mutableListOf<Any>()
        if (afterTopic != null) {
            bounds.add("topic > ?")
            args.add(afterTopic)
        }
        if (prefix != null) {
            // For "a/#", the range must also cover the parent topic "a".
            val lower = if (topicPattern[wildcardIndex] == '#' && prefix.length > 1) prefix.dropLast(1) else prefix
            bounds.add("topic >= ?")
            args.add(lower)
            // '/' is immediately before '0' in the topic index's string order.
            bounds.add("topic < ?")
            args.add(prefix.dropLast(1) + '0')
        }

        val where = if (bounds.isEmpty()) "" else bounds.joinToString(" AND ", prefix = " WHERE ")
        val query = SqlFieldsQuery("SELECT topic FROM ${tableName}${where} ORDER BY topic LIMIT ?")
            .setArgs(*(args + maxCandidates).toTypedArray())
            .setPageSize(maxCandidates)
            .setLazy(true)
        val candidates = cache.query(query).use { cursor ->
            cursor.iterator().asSequence().take(maxCandidates).map { it[0] as String }.toList()
        }
        val messages = candidates.mapNotNull { topic ->
            if (TopicMatcher.matches(topicPattern, topic)) getRetainedMessage(topic) else null
        }
        val nextTopic = if (candidates.size == maxCandidates) candidates.last() else null
        return RetainedReplayPage(messages, nextTopic)
    }

    companion object {
        internal fun createCacheConfiguration(cacheConfig: CacheConfig): CacheConfiguration<String, RetainedMessageRecord> {
            return CacheConfiguration<String, RetainedMessageRecord>(CacheName.RETAINED_MESSAGES).apply {
                queryEntities = listOf(retainedQueryEntity())
                partitionLossPolicy = PartitionLossPolicy.READ_WRITE_SAFE
                IgniteConfigurator.applyCacheExternalConfiguration(this, cacheConfig)
            }
        }

        /** Read-only startup preflight, before Owned storage can create or update its metadata. */
        internal fun requireReady(ignite: Ignite, config: CacheConfig, header: CacheConfig) {
            val name = CacheName.RETAINED_MESSAGES
            require(config.name == name) { "$name must use its canonical cache name" }
            require(config.atomicityMode == "TRANSACTIONAL" && config.writeSynchronizationMode == "FULL_SYNC") {
                "$name requires TRANSACTIONAL and FULL_SYNC"
            }
            require(config.expiryPolicy == null) { "$name must not expire individual records" }
            require(config.evictionPolicy == null) { "$name must not evict individual records" }
            require(config.cacheMode in setOf("PARTITIONED", "REPLICATED") && config.backups >= 0 &&
                config.cacheMode == header.cacheMode && config.backups == header.backups) {
                "$name must match the owned header cache mode and backups"
            }
            ignite.cache<String, RetainedMessageRecord>(name)?.let { requireCompatibleCache(ignite, it, config) }
        }

        internal fun requireCompatibleCache(ignite: Ignite, cache: IgniteCache<String, RetainedMessageRecord>,
            expected: CacheConfig) {
            val name = CacheName.RETAINED_MESSAGES
            val actual = cache.getConfiguration(CacheConfiguration<String, RetainedMessageRecord>().javaClass)
            require(actual.name == name && actual.atomicityMode == CacheAtomicityMode.TRANSACTIONAL &&
                actual.writeSynchronizationMode == CacheWriteSynchronizationMode.FULL_SYNC) {
                "$name requires TRANSACTIONAL and FULL_SYNC"
            }
            require(actual.cacheMode == CacheMode.valueOf(expected.cacheMode) && actual.backups == expected.backups) {
                "$name has incompatible cache mode or backups"
            }
            val expiry = actual.expiryPolicyFactory?.create()
            require(expiry == null || (expiry.expiryForCreation == Duration.ETERNAL &&
                (expiry.expiryForUpdate == null || expiry.expiryForUpdate == Duration.ETERNAL) &&
                (expiry.expiryForAccess == null || expiry.expiryForAccess == Duration.ETERNAL))) {
                "$name must not expire individual records"
            }
            require(actual.evictionPolicyFactory == null && actual.evictionPolicy == null) {
                "$name must not evict individual records"
            }
            val defaultRegion = ignite.configuration().dataStorageConfiguration?.defaultDataRegionConfiguration?.name
                ?: DataStorageConfiguration().defaultDataRegionConfiguration.name
            require((actual.dataRegionName ?: defaultRegion) == defaultRegion) {
                "$name must use the owned default data region"
            }
            require(actual.cacheStoreFactory == null && !actual.isReadThrough && !actual.isWriteThrough &&
                !actual.isWriteBehindEnabled) { "$name must not use an external cache store or write-behind" }
            require(actual.interceptor == null) { "$name must not use an interceptor" }
            require(actual.partitionLossPolicy == PartitionLossPolicy.READ_WRITE_SAFE) {
                "$name must use a safe partition loss policy"
            }
            val required = retainedQueryEntity()
            val entity = actual.queryEntities?.singleOrNull { it.tableName == required.tableName }
            require(actual.sqlSchema == GlobalConstant.SCHEMA_NAME && entity != null &&
                entity.keyType == required.keyType && entity.valueType == required.valueType &&
                entity.keyFieldName == required.keyFieldName &&
                required.fields.all { (field, type) -> entity.fields[field] == type }) {
                "$name has an incompatible retained query schema"
            }
        }

        private fun retainedQueryEntity() = QueryEntity(String::class.java, RetainedMessageRecord::class.java).apply {
            tableName = CacheName.RETAINED_MESSAGES.uppercase()
            keyFieldName = "topic"
            fields = linkedMapOf(
                "topic" to String::class.java.name,
                "payload" to ByteArray::class.java.name,
                "qosLevel" to Int::class.java.name,
                "isRetain" to Boolean::class.java.name,
                "timestamp" to Long::class.java.name,
                "propertiesJson" to String::class.java.name,
                "levelCount" to Int::class.java.name,
                "level0" to String::class.java.name,
                "level1" to String::class.java.name,
                "level2" to String::class.java.name,
                "level3" to String::class.java.name,
                "level4" to String::class.java.name,
                "level5" to String::class.java.name,
                "level6" to String::class.java.name,
                "level7" to String::class.java.name
            )
            indexes = listOf(QueryIndex("topic"), QueryIndex("levelCount"), QueryIndex("level0"),
                QueryIndex("level1"), QueryIndex("level2"), QueryIndex("level3"))
        }
    }

    private class RemoveExpiredRetainedProcessor(private val nowMillis: Long) :
        EntryProcessor<String, RetainedMessageRecord, Boolean>, Serializable {
        override fun process(entry: MutableEntry<String, RetainedMessageRecord>, arguments: Array<out Any?>?): Boolean {
            val current = entry.value ?: return false
            if (remainingExpirySeconds(current, nowMillis) != 0L) return false
            entry.remove()
            return true
        }
    }

    private data class RetainedExpiryCandidate(
        val topic: String,
        val timestamp: Long,
        val propertiesJson: String
    ) : Serializable

    private class RetainedExpiryProjection :
        IgniteClosure<Cache.Entry<String, RetainedMessageRecord>, RetainedExpiryCandidate> {
        override fun apply(entry: Cache.Entry<String, RetainedMessageRecord>): RetainedExpiryCandidate =
            RetainedExpiryCandidate(entry.key, entry.value.timestamp, entry.value.propertiesJson)
    }
}

internal fun remainingExpirySeconds(record: RetainedMessageRecord, nowMillis: Long): Long? =
    remainingExpirySeconds(record.propertiesJson, record.timestamp, nowMillis)

private fun remainingExpirySeconds(propertiesJson: String, timestamp: Long, nowMillis: Long): Long? {
    if (propertiesJson.isEmpty()) return null
    val properties = MqttPropertiesJson.fromJson(JsonArray(propertiesJson))
    val interval = (properties.getProperty(0x02) as? MqttProperties.IntegerProperty)?.value()
        ?.let(Integer::toUnsignedLong) ?: return null
    val elapsedMillis = (nowMillis - timestamp).coerceAtLeast(0)
    if (elapsedMillis >= interval * 1_000L) return 0
    return interval - elapsedMillis / 1_000L
}
