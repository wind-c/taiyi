package com.wind.taiyi.storage.ignite

import com.wind.taiyi.Application
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.StorageLimits
import com.wind.taiyi.exception.StorageQuotaDimension
import com.wind.taiyi.exception.StorageQuotaExceededException
import com.wind.taiyi.exception.StorageQuotaResource
import com.wind.taiyi.storage.CacheName
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.cache.CacheAtomicityMode
import org.apache.ignite.cache.CacheMode
import org.apache.ignite.cache.CachePeekMode
import org.apache.ignite.cache.CacheWriteSynchronizationMode
import org.apache.ignite.cache.query.ScanQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.transactions.TransactionConcurrency
import org.apache.ignite.transactions.TransactionIsolation
import org.slf4j.LoggerFactory
import java.io.Serializable
import java.util.concurrent.TimeUnit
import javax.cache.expiry.Duration

internal data class QuotaControl(
    val writerVersion: Int = 1,
    val retainedChargeVersion: Int = RetainedQuotaCharge.VERSION,
    val limits: StorageLimits
) : Serializable

internal data class QuotaCounter(
    val usedEntries: Long = 0L,
    val usedBytes: Long = 0L
) : Serializable

internal object RetainedQuotaCharge {
    const val VERSION = 1
    const val RECORD_OVERHEAD_BYTES = 32L

    /**
     * Stable retained quota charge (version 1): topic + payload + canonical properties JSON
     * plus a fixed record overhead. Derived topic-level index strings are not charged twice.
     */
    fun bytes(record: RetainedMessageRecord): Long =
        record.topic.toByteArray(Charsets.UTF_8).size.toLong() +
            record.payload.size.toLong() +
            record.propertiesJson.toByteArray(Charsets.UTF_8).size.toLong() +
            RECORD_OVERHEAD_BYTES
}

class IgniteQuotaLedger internal constructor(
    private val ignite: Ignite,
    val limits: StorageLimits,
    private val retainedQuotaCache: IgniteCache<String, Any>,
    private val configQuotaCache: IgniteCache<String, Any>,
    private val retainedBootstrapCache: IgniteCache<String, RetainedMessageRecord>,
    private val configBootstrapCaches: Map<StorageQuotaResource, IgniteCache<String, Any>>
) {
    private val logger = LoggerFactory.getLogger(IgniteQuotaLedger::class.java)

    fun putRetained(targetCache: IgniteCache<String, RetainedMessageRecord>, topic: String, record: RetainedMessageRecord): Boolean =
        transaction { putRetainedInTransaction(targetCache, topic, record) == true }

    /** Joins an existing Ignite transaction so controlled records and their quota commit together. */
    internal fun putRetainedInTransaction(
        targetCache: IgniteCache<String, RetainedMessageRecord>,
        topic: String,
        record: RetainedMessageRecord,
        beforeWrite: () -> Boolean = { true }
    ): Boolean? {
        val counter = readCounter(retainedQuotaCache, StorageQuotaResource.RETAINED_MESSAGES)
        val previous = targetCache.get(topic)
        if (!beforeWrite()) return null
        val previousBytes = previous?.let(RetainedQuotaCharge::bytes) ?: 0L
        val recordBytes = RetainedQuotaCharge.bytes(record)
        val entries = if (previous == null) plus(counter.usedEntries, 1L, StorageQuotaResource.RETAINED_MESSAGES, StorageQuotaDimension.ENTRIES) else counter.usedEntries
        val bytes = if (previous == null) {
            plus(counter.usedBytes, recordBytes, StorageQuotaResource.RETAINED_MESSAGES, StorageQuotaDimension.BYTES)
        } else {
            adjustBytes(counter.usedBytes, previousBytes, recordBytes)
        }
        validateRetained(counter, entries, bytes)
        targetCache.put(topic, record)
        retainedQuotaCache.put(counterKey(StorageQuotaResource.RETAINED_MESSAGES), QuotaCounter(entries, bytes))
        return previous == null
    }

    fun putRetainedBatch(
        targetCache: IgniteCache<String, RetainedMessageRecord>,
        records: Map<String, RetainedMessageRecord>
    ): Int {
        if (records.isEmpty()) return 0
        return transaction {
            val counter = readCounter(retainedQuotaCache, StorageQuotaResource.RETAINED_MESSAGES)
            var entries = counter.usedEntries
            var bytes = counter.usedBytes
            var newCount = 0
            for ((topic, record) in records) {
                val previous = targetCache.get(topic)
                val recordBytes = RetainedQuotaCharge.bytes(record)
                if (previous == null) {
                    newCount++
                    entries = plus(entries, 1L, StorageQuotaResource.RETAINED_MESSAGES, StorageQuotaDimension.ENTRIES)
                    bytes = plus(bytes, recordBytes, StorageQuotaResource.RETAINED_MESSAGES, StorageQuotaDimension.BYTES)
                } else {
                    bytes = adjustBytes(bytes, RetainedQuotaCharge.bytes(previous), recordBytes)
                }
            }
            validateRetained(counter, entries, bytes)
            targetCache.putAll(records)
            retainedQuotaCache.put(counterKey(StorageQuotaResource.RETAINED_MESSAGES), QuotaCounter(entries, bytes))
            newCount
        }
    }

    fun removeRetained(targetCache: IgniteCache<String, RetainedMessageRecord>, topic: String): Boolean =
        transaction { removeRetainedInTransaction(targetCache, topic) == true }

    /** Joins an existing Ignite transaction so controlled records and their quota commit together. */
    internal fun removeRetainedInTransaction(
        targetCache: IgniteCache<String, RetainedMessageRecord>,
        topic: String,
        beforeRemove: () -> Boolean = { true }
    ): Boolean? {
        val counter = readCounter(retainedQuotaCache, StorageQuotaResource.RETAINED_MESSAGES)
        val previous = targetCache.get(topic)
        if (!beforeRemove()) return null
        if (previous == null) return false
        val removed = targetCache.remove(topic)
        if (removed) {
            retainedQuotaCache.put(counterKey(StorageQuotaResource.RETAINED_MESSAGES),
                QuotaCounter(maxOf(0L, counter.usedEntries - 1L),
                    maxOf(0L, counter.usedBytes - RetainedQuotaCharge.bytes(previous))))
        }
        return removed
    }

    fun removeRetainedBatch(
        targetCache: IgniteCache<String, RetainedMessageRecord>,
        topics: Set<String>
    ): Int {
        if (topics.isEmpty()) return 0
        return transaction {
            val counter = readCounter(retainedQuotaCache, StorageQuotaResource.RETAINED_MESSAGES)
            var entries = counter.usedEntries
            var bytes = counter.usedBytes
            var removed = 0
            for (topic in topics) {
                val previous = targetCache.get(topic) ?: continue
                if (targetCache.remove(topic)) {
                    removed++
                    entries = maxOf(0L, entries - 1L)
                    bytes = maxOf(0L, bytes - RetainedQuotaCharge.bytes(previous))
                }
            }
            if (removed > 0) {
                retainedQuotaCache.put(counterKey(StorageQuotaResource.RETAINED_MESSAGES), QuotaCounter(entries, bytes))
            }
            removed
        }
    }

    fun removeExpiredRetained(
        targetCache: IgniteCache<String, RetainedMessageRecord>,
        topic: String,
        nowMillis: Long
    ): Boolean = transaction {
        val counter = readCounter(retainedQuotaCache, StorageQuotaResource.RETAINED_MESSAGES)
        val previous = targetCache.get(topic) ?: return@transaction false
        if (remainingExpirySeconds(previous, nowMillis) != 0L) return@transaction false
        val removed = targetCache.remove(topic)
        if (removed) {
            retainedQuotaCache.put(counterKey(StorageQuotaResource.RETAINED_MESSAGES),
                QuotaCounter(maxOf(0L, counter.usedEntries - 1L),
                    maxOf(0L, counter.usedBytes - RetainedQuotaCharge.bytes(previous))))
        }
        removed
    }

    fun <V> putConfig(resource: StorageQuotaResource, cache: IgniteCache<String, V>, key: String, value: V) {
        require(resource != StorageQuotaResource.RETAINED_MESSAGES) { "$resource is not a configuration quota" }
        transaction {
            val counter = readCounter(configQuotaCache, resource)
            val exists = cache.get(key) != null
            if (exists) {
                cache.put(key, value)
            } else {
                val entries = plus(counter.usedEntries, 1L, resource, StorageQuotaDimension.ENTRIES)
                validateEntries(resource, counter.usedEntries, entries)
                cache.put(key, value)
                configQuotaCache.put(counterKey(resource), counter.copy(usedEntries = entries))
            }
        }
    }

    fun removeConfig(resource: StorageQuotaResource, cache: IgniteCache<String, *>, key: String): Boolean {
        require(resource != StorageQuotaResource.RETAINED_MESSAGES) { "$resource is not a configuration quota" }
        return transaction {
            val counter = readCounter(configQuotaCache, resource)
            val removed = cache.remove(key)
            if (removed) {
                configQuotaCache.put(counterKey(resource),
                    counter.copy(usedEntries = maxOf(0L, counter.usedEntries - 1L)))
            }
            removed
        }
    }

    fun removeConfigEntries(
        resource: StorageQuotaResource,
        cache: IgniteCache<String, *>,
        resolveKeys: () -> Collection<String>
    ): Int {
        require(resource != StorageQuotaResource.RETAINED_MESSAGES) { "$resource is not a configuration quota" }
        return transaction {
            val counter = readCounter(configQuotaCache, resource)
            var removed = 0
            for (key in resolveKeys()) {
                if (cache.remove(key)) removed++
            }
            if (removed > 0) {
                configQuotaCache.put(counterKey(resource),
                    counter.copy(usedEntries = maxOf(0L, counter.usedEntries - removed)))
            }
            removed
        }
    }

    private fun readCounter(ledgerCache: IgniteCache<String, Any>, resource: StorageQuotaResource): QuotaCounter {
        val key = counterKey(resource)
        return when (val value = ledgerCache.get(key)) {
            null -> QuotaCounter()
            is QuotaCounter -> value
            else -> throw IllegalStateException("Quota counter $key contains an incompatible record")
        }
    }

    private fun validateRetained(counter: QuotaCounter, entries: Long, bytes: Long) {
        validateEntries(StorageQuotaResource.RETAINED_MESSAGES, counter.usedEntries, entries)
        val byteLimit = limits.retainedMessagesMaxBytes
        if (bytes > byteLimit) {
            rejectQuota(StorageQuotaResource.RETAINED_MESSAGES, StorageQuotaDimension.BYTES,
                byteLimit, counter.usedBytes, bytes)
        }
    }

    private fun validateEntries(resource: StorageQuotaResource, current: Long, requested: Long) {
        val limit = entryLimit(resource)
        if (requested > limit) {
            rejectQuota(resource, StorageQuotaDimension.ENTRIES, limit, current, requested)
        }
    }

    private fun rejectQuota(
        resource: StorageQuotaResource,
        dimension: StorageQuotaDimension,
        limit: Long,
        current: Long,
        requested: Long
    ): Nothing {
        val failure = StorageQuotaExceededException(resource, limit, current, requested, dimension)
        Application.metricsCollector?.recordStorageQuotaRejection(resource.key)
        logger.warn("Storage quota rejected mutation: {}", failure.message)
        throw failure
    }

    private fun plus(current: Long, delta: Long, resource: StorageQuotaResource, dimension: StorageQuotaDimension): Long =
        try {
            Math.addExact(current, delta)
        } catch (_: ArithmeticException) {
            rejectQuota(resource, dimension, Long.MAX_VALUE, current, Long.MAX_VALUE)
        }

    private fun adjustBytes(current: Long, previous: Long, replacement: Long): Long {
        val delta = replacement - previous
        return when {
            delta >= 0L -> plus(current, delta, StorageQuotaResource.RETAINED_MESSAGES, StorageQuotaDimension.BYTES)
            else -> {
                val next = current - (-delta)
                check(next >= 0L) { "Retained quota ledger is inconsistent with stored record bytes" }
                next
            }
        }
    }

    private fun entryLimit(resource: StorageQuotaResource): Long = when (resource) {
        StorageQuotaResource.RETAINED_MESSAGES -> limits.retainedMessagesMaxEntries
        StorageQuotaResource.PUBLISH_ACL -> limits.publishAclMaxEntries
        StorageQuotaResource.SUBSCRIBE_ACL -> limits.subscribeAclMaxEntries
        StorageQuotaResource.RULES -> limits.rulesMaxEntries
        StorageQuotaResource.ACTION_CONFIGS -> limits.actionConfigsMaxEntries
        StorageQuotaResource.CONNECTOR_CONFIGS -> limits.connectorConfigsMaxEntries
    }

    private fun <T> transaction(block: () -> T): T =
        ignite.transactions().txStart(
            TransactionConcurrency.PESSIMISTIC,
            TransactionIsolation.REPEATABLE_READ,
            TRANSACTION_TIMEOUT_MILLIS,
            0
        ).use { transaction ->
            val result = block()
            transaction.commit()
            result
        }

    private fun counterKey(resource: StorageQuotaResource): String = COUNTER_PREFIX + resource.key

    private fun initialize() {
        val lock = ignite.reentrantLock(INIT_LOCK_NAME, true, true, true)
        if (!lock.tryLock(INIT_LOCK_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)) {
            throw IllegalStateException("Timed out waiting for storage quota initialization lock")
        }
        try {
            ensureDomain(
                retainedQuotaCache,
                listOf(StorageQuotaResource.RETAINED_MESSAGES),
                { scanRetainedUsage() }
            )
            ensureDomain(
                configQuotaCache,
                CONFIG_RESOURCES,
                { scanConfigUsage() }
            )
        } finally {
            lock.unlock()
        }
    }

    private fun ensureDomain(
        ledgerCache: IgniteCache<String, Any>,
        resources: List<StorageQuotaResource>,
        scanUsage: () -> Map<StorageQuotaResource, QuotaCounter>
    ) {
        val current = when (val value = ledgerCache.get(CONTROL_KEY)) {
            null -> null
            is QuotaControl -> value
            else -> throw IllegalStateException("Quota control record is incompatible in ${ledgerCache.name}")
        }
        val expected = QuotaControl(limits = limits)
        if (current != null) {
            check(current.writerVersion == WRITER_VERSION && current.retainedChargeVersion == RetainedQuotaCharge.VERSION) {
                "Existing storage quota ledger has an incompatible writer version; stop all nodes and replan the migration"
            }
            if (current.limits == limits) return
            val nodes = ignite.cluster().nodes().size
            check(nodes == 1) {
                "Changing storage limits requires all cluster nodes to be stopped; current cluster has $nodes nodes"
            }
        }
        val usage = scanUsage()
        validateBootstrapUsage(resources, usage)
        transaction {
            ledgerCache.put(CONTROL_KEY, expected)
            for (resource in resources) {
                ledgerCache.put(counterKey(resource), usage[resource] ?: QuotaCounter())
            }
        }
    }

    private fun validateBootstrapUsage(
        resources: List<StorageQuotaResource>,
        usage: Map<StorageQuotaResource, QuotaCounter>
    ) {
        for (resource in resources) {
            val counter = usage[resource] ?: QuotaCounter()
            val entryLimit = entryLimit(resource)
            check(counter.usedEntries <= entryLimit) {
                "Configured ${resource.key} maxEntries=$entryLimit is below existing usage entries=${counter.usedEntries}"
            }
            if (resource == StorageQuotaResource.RETAINED_MESSAGES) {
                check(counter.usedBytes <= limits.retainedMessagesMaxBytes) {
                    "Configured retainedMessages maxBytes=${limits.retainedMessagesMaxBytes} is below existing usage bytes=${counter.usedBytes}"
                }
            }
        }
    }

    private fun scanRetainedUsage(): Map<StorageQuotaResource, QuotaCounter> {
        val size = retainedBootstrapCache.sizeLong(CachePeekMode.PRIMARY)
        if (size == 0L) return mapOf(StorageQuotaResource.RETAINED_MESSAGES to QuotaCounter())
        var entries = 0L
        var bytes = 0L
        retainedBootstrapCache.query(ScanQuery<String, RetainedMessageRecord>()).use { cursor ->
            for (entry in cursor) {
                entries = try {
                    Math.addExact(entries, 1L)
                } catch (_: ArithmeticException) {
                    throw IllegalStateException("Existing retained entry count exceeds the Long range")
                }
                bytes = try {
                    Math.addExact(bytes, RetainedQuotaCharge.bytes(entry.value))
                } catch (_: ArithmeticException) {
                    throw IllegalStateException("Existing retained byte charge exceeds the Long range")
                }
            }
        }
        return mapOf(StorageQuotaResource.RETAINED_MESSAGES to QuotaCounter(entries, bytes))
    }

    private fun scanConfigUsage(): Map<StorageQuotaResource, QuotaCounter> =
        CONFIG_RESOURCES.associateWith { resource ->
            val cache = configBootstrapCaches.getValue(resource)
            QuotaCounter(cache.sizeLong(CachePeekMode.PRIMARY), 0L)
        }

    companion object {
        private const val CONTROL_KEY = "control"
        private const val COUNTER_PREFIX = "counter:"
        private const val WRITER_VERSION = 1
        private const val TRANSACTION_TIMEOUT_MILLIS = 10_000L
        private const val INIT_LOCK_NAME = "taiyi.storage-quota-init"
        private const val INIT_LOCK_TIMEOUT_MILLIS = 30_000L
        private val CONFIG_RESOURCES = listOf(
            StorageQuotaResource.PUBLISH_ACL,
            StorageQuotaResource.SUBSCRIBE_ACL,
            StorageQuotaResource.RULES,
            StorageQuotaResource.ACTION_CONFIGS,
            StorageQuotaResource.CONNECTOR_CONFIGS
        )

        internal fun retainedQuotaConfig(caches: CacheConfigurations): CacheConfig =
            quotaConfig(caches.retainedMessages, CacheName.RETAINED_QUOTA_V1)

        internal fun configQuotaConfig(caches: CacheConfigurations): CacheConfig =
            quotaConfig(caches.publishAcl, CacheName.CONFIG_QUOTA_V1)

        private fun quotaConfig(controlled: CacheConfig, name: String): CacheConfig =
            controlled.copy(
                name = name,
                atomicityMode = "TRANSACTIONAL",
                writeSynchronizationMode = "FULL_SYNC",
                expiryPolicy = null,
                evictionPolicy = null
            )

        internal fun createQuotaCacheConfiguration(config: CacheConfig): CacheConfiguration<String, Any> =
            CacheConfiguration<String, Any>(config.name).apply {
                IgniteConfigurator.applyCacheExternalConfiguration(this, config)
            }

        internal fun requireReady(ignite: Ignite, caches: CacheConfigurations, limits: StorageLimits) {
            val limitErrors = limits.validationErrors()
            require(limitErrors.isEmpty()) { limitErrors.joinToString("; ") }
            val controlled = listOf(
                CacheName.PUBLISH_ACL to caches.publishAcl,
                CacheName.SUBSCRIBE_ACL to caches.subscribeAcl,
                CacheName.RULES to caches.rules,
                CacheName.ACTION_CONFIGS to caches.actionConfigs,
                CacheName.CONNECTOR_CONFIGS to caches.connectorConfigs
            )
            for ((expectedName, cache) in controlled) {
                validateDeclaredConfig(expectedName, cache)
            }
            val leader = caches.publishAcl
            for ((expectedName, cache) in controlled.drop(1)) {
                require(cache.cacheMode == leader.cacheMode && cache.backups == leader.backups) {
                    "$expectedName must match PUBLISH_ACL cacheMode and backups for the shared config quota ledger"
                }
            }
            val existingNames = ignite.cacheNames().toSet()
            for ((expectedName, config) in controlled) {
                if (expectedName !in existingNames) continue
                val actual = ignite.cache<Any, Any>(expectedName) ?: continue
                validateActualConfig(actual, config, expectedName)
            }
            for ((config, actualName) in listOf(
                retainedQuotaConfig(caches) to CacheName.RETAINED_QUOTA_V1,
                configQuotaConfig(caches) to CacheName.CONFIG_QUOTA_V1
            )) {
                if (actualName !in existingNames) continue
                val actual = ignite.cache<Any, Any>(actualName) ?: continue
                validateActualConfig(actual, config, actualName)
            }
        }

        internal fun initialize(
            ignite: Ignite,
            caches: CacheConfigurations,
            limits: StorageLimits
        ): IgniteQuotaLedger {
            val retainedQuotaConfig = retainedQuotaConfig(caches)
            val configQuotaConfig = configQuotaConfig(caches)
            val retainedQuotaCache = quotaCache(ignite, retainedQuotaConfig)
            val configQuotaCache = quotaCache(ignite, configQuotaConfig)
            validateActualConfig(retainedQuotaCache, retainedQuotaConfig, CacheName.RETAINED_QUOTA_V1)
            validateActualConfig(configQuotaCache, configQuotaConfig, CacheName.CONFIG_QUOTA_V1)

            val retainedCache = ignite.getOrCreateCache(
                IgniteRetainedMessageStorage.createCacheConfiguration(caches.retainedMessages)
            )
            val configCaches = linkedMapOf(
                StorageQuotaResource.PUBLISH_ACL to ignite.getOrCreateCache(
                    IgnitePublishAclStorage.createCacheConfiguration(caches.publishAcl)),
                StorageQuotaResource.SUBSCRIBE_ACL to ignite.getOrCreateCache(
                    IgniteSubscribeAclStorage.createCacheConfiguration(caches.subscribeAcl)),
                StorageQuotaResource.RULES to ignite.getOrCreateCache(
                    IgniteRuleStorage.createCacheConfiguration(caches.rules)),
                StorageQuotaResource.ACTION_CONFIGS to ignite.getOrCreateCache(
                    IgniteActionConfigStorage.createCacheConfiguration(caches.actionConfigs)),
                StorageQuotaResource.CONNECTOR_CONFIGS to ignite.getOrCreateCache(
                    IgniteConnectorConfigStorage.createCacheConfiguration(caches.connectorConfigs))
            )
            @Suppress("UNCHECKED_CAST")
            val configBootstrap = configCaches.mapValues { (_, cache) -> cache as IgniteCache<String, Any> }
            val ledger = IgniteQuotaLedger(
                ignite, limits, retainedQuotaCache, configQuotaCache,
                retainedCache, configBootstrap
            )
            ledger.initialize()
            return ledger
        }

        private fun quotaCache(ignite: Ignite, config: CacheConfig): IgniteCache<String, Any> =
            ignite.getOrCreateCache(createQuotaCacheConfiguration(config))

        private fun validateDeclaredConfig(expectedName: String, config: CacheConfig) {
            require(config.name == expectedName) { "$expectedName must use its canonical cache name" }
            require(config.atomicityMode == "TRANSACTIONAL" && config.writeSynchronizationMode == "FULL_SYNC") {
                "$expectedName requires TRANSACTIONAL and FULL_SYNC for storage quotas"
            }
            require(config.expiryPolicy == null && config.evictionPolicy == null) {
                "$expectedName must not expire or evict individually quota-controlled records"
            }
            require(config.cacheMode in setOf("PARTITIONED", "REPLICATED") && config.backups >= 0) {
                "$expectedName requires a supported cache mode and non-negative backups"
            }
        }

        private fun validateActualConfig(
            cache: IgniteCache<*, *>,
            expected: CacheConfig,
            cacheName: String
        ) {
            @Suppress("UNCHECKED_CAST")
            val typed = cache as IgniteCache<Any, Any>
            val actual = typed.getConfiguration(CacheConfiguration<Any, Any>().javaClass)
            require(actual.name == expected.name && actual.atomicityMode == CacheAtomicityMode.TRANSACTIONAL &&
                actual.writeSynchronizationMode == CacheWriteSynchronizationMode.FULL_SYNC) {
                "Existing $cacheName cache requires TRANSACTIONAL and FULL_SYNC for storage quotas; " +
                    "stop all nodes and rebuild or explicitly migrate it"
            }
            require(actual.cacheMode == CacheMode.valueOf(expected.cacheMode) &&
                (actual.cacheMode == CacheMode.REPLICATED || actual.backups == expected.backups)) {
                "Existing $cacheName cache has incompatible cache mode or backups: " +
                    "actual=${actual.cacheMode}/${actual.backups}, expected=${expected.cacheMode}/${expected.backups}"
            }
            val expiry = actual.expiryPolicyFactory?.create()
            require(expiry == null || (expiry.expiryForCreation == Duration.ETERNAL &&
                (expiry.expiryForUpdate == null || expiry.expiryForUpdate == Duration.ETERNAL) &&
                (expiry.expiryForAccess == null || expiry.expiryForAccess == Duration.ETERNAL))) {
                "Existing $cacheName cache must not expire quota-controlled records"
            }
            require(actual.evictionPolicyFactory == null && actual.evictionPolicy == null) {
                "Existing $cacheName cache must not evict quota-controlled records"
            }
        }
    }
}
