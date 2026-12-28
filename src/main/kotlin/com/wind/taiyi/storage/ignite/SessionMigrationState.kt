package com.wind.taiyi.storage.ignite

import com.wind.taiyi.common.GlobalConstant
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.CacheName
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.binary.BinaryObject
import org.apache.ignite.cache.CacheAtomicityMode
import org.apache.ignite.cache.CacheMode
import org.apache.ignite.cache.CacheRebalanceMode
import org.apache.ignite.cache.CacheWriteSynchronizationMode
import org.apache.ignite.cache.PartitionLossPolicy
import org.apache.ignite.cache.query.ScanQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.WALMode
import org.apache.ignite.internal.IgniteNodeAttributes
import org.apache.ignite.marshaller.jdk.JdkMarshallerImpl
import org.apache.ignite.transactions.TransactionConcurrency
import org.apache.ignite.transactions.TransactionIsolation
import java.io.Serializable
import javax.cache.expiry.Duration

private val SESSION_MIGRATION_SHA256 = Regex("[0-9a-f]{64}")

enum class SessionMigrationPhase { PREPARING, COMPLETE }

/** Immutable binding for one maintenance migration attempt. */
data class SessionMigrationPlan(
    val migrationId: String,
    val archiveSha256: String,
    val sourceDigest: String,
    val schemaId: String,
    val policyDigest: String,
    val expectedClientCount: Long,
    val expectedClientDigest: String,
    val receiptDigest: String,
    val inventoryDigest: String
) : Serializable {
    init {
        require(migrationId.isNotBlank() && schemaId.isNotBlank()) { "Migration identity must not be blank" }
        require(expectedClientCount >= 0) { "Expected client count must not be negative" }
        listOf(archiveSha256, sourceDigest, policyDigest, expectedClientDigest, receiptDigest, inventoryDigest)
            .forEach { require(SESSION_MIGRATION_SHA256.matches(it)) { "Migration digests must be lowercase SHA-256 hex" } }
    }
}

/** Evidence supplied by the independent verify/inventory phase before COMPLETE is committed. */
data class SessionMigrationVerification(
    val verified: Boolean,
    val clientCount: Long,
    val clientDigest: String,
    val receiptDigest: String,
    val inventoryDigest: String
) : Serializable {
    init {
        require(clientCount >= 0) { "Verified client count must not be negative" }
        listOf(clientDigest, receiptDigest, inventoryDigest).forEach {
            require(SESSION_MIGRATION_SHA256.matches(it)) { "Verification digests must be lowercase SHA-256 hex" }
        }
    }
}

data class SessionMigrationRecord(
    val migrationId: String,
    val phase: SessionMigrationPhase,
    val archiveSha256: String,
    val sourceDigest: String,
    val schemaId: String,
    val policyDigest: String,
    val expectedClientCount: Long,
    val expectedClientDigest: String,
    val receiptDigest: String,
    val inventoryDigest: String,
    val writerVersion: Int = LegacySessionMigrationGuard.SCHEMA_VERSION
) : Serializable {
    val plan: SessionMigrationPlan
        get() = SessionMigrationPlan(migrationId, archiveSha256, sourceDigest, schemaId, policyDigest,
            expectedClientCount, expectedClientDigest, receiptDigest, inventoryDigest)
}

/**
 * Transactional, durable control state for the offline migration tool.
 * The cache is deliberately separate from all five owned-session business caches.
 */
object SessionMigrationStateStore {
    const val CACHE_NAME: String = CacheName.SESSION_MIGRATION_V2
    private const val TRANSACTION_TIMEOUT_MILLIS = 10_000L
    private val defaultConfig = CacheConfig(
        name = CACHE_NAME,
        cacheMode = "PARTITIONED",
        backups = 1,
        atomicityMode = "TRANSACTIONAL",
        writeSynchronizationMode = "FULL_SYNC",
        statisticsEnabled = false,
        indexedTypes = emptyList(),
        expiryPolicy = null,
        evictionPolicy = null
    )

    fun begin(ignite: Ignite, plan: SessionMigrationPlan, config: CacheConfig = defaultConfig): SessionMigrationRecord {
        // Dynamic cache creation is a cluster metadata operation and cannot run
        // while an Ignite transaction is active.
        LegacySessionMigrationGuard.requireCompatibleMembers(ignite)
        val cache = cache(ignite, config)
        return transaction(ignite) {
            val previous = cache.get(plan.migrationId)?.let { validateRecord(plan.migrationId, it) }
            if (previous == null) {
                val created = record(plan, SessionMigrationPhase.PREPARING)
                cache.put(plan.migrationId, created)
                created
            } else {
                check(previous.plan == plan) { "Migration binding conflict for ${plan.migrationId}" }
                previous
            }
        }
    }

    /** Reads without creating the metadata cache, so broker startup remains side-effect free. */
    fun read(ignite: Ignite, migrationId: String): SessionMigrationRecord? {
        require(migrationId.isNotBlank()) { "Migration id must not be blank" }
        val existing = ignite.cache<String, SessionMigrationRecord>(CACHE_NAME) ?: return null
        return existing.get(migrationId)?.let { validateRecord(migrationId, it) }
    }

    fun complete(
        ignite: Ignite,
        plan: SessionMigrationPlan,
        verification: SessionMigrationVerification,
        config: CacheConfig = defaultConfig
    ): SessionMigrationRecord {
        require(verification.verified) { "Migration cannot become COMPLETE without verified evidence" }
        check(verification.clientCount == plan.expectedClientCount &&
            verification.clientDigest == plan.expectedClientDigest &&
            verification.receiptDigest == plan.receiptDigest &&
            verification.inventoryDigest == plan.inventoryDigest) {
            "Migration verification does not match its binding"
        }
        LegacySessionMigrationGuard.requireCompatibleMembers(ignite)
        val cache = cache(ignite, config)
        return transaction(ignite) {
            val previous = cache.get(plan.migrationId)?.let { validateRecord(plan.migrationId, it) }
                ?: error("Migration ${plan.migrationId} is not PREPARING")
            check(previous.plan == plan) { "Migration binding conflict for ${plan.migrationId}" }
            if (previous.phase == SessionMigrationPhase.COMPLETE) return@transaction previous
            val completed = previous.copy(phase = SessionMigrationPhase.COMPLETE)
            cache.replace(plan.migrationId, previous, completed)
            check(cache.get(plan.migrationId) == completed) { "Migration COMPLETE compare-and-set failed" }
            completed
        }
    }

    /** Fails closed when a persisted migration is still PREPARING; does not create a cache. */
    fun requireNoPreparing(ignite: Ignite) {
        validateExistingCacheForRead(ignite)
        val existing = ignite.cache<String, Any>(CACHE_NAME) ?: return
        existing.query(ScanQuery<String, Any>()).use { cursor ->
            cursor.forEach { entry ->
                val record = validateRecord(entry.key, entry.value)
                check(record.phase != SessionMigrationPhase.PREPARING) {
                    "Migration ${entry.key} remains PREPARING; COMPLETE is required before broker startup"
                }
            }
        }
    }

    /** Validate an already-created control cache without creating it. */
    private fun validateExistingCacheForRead(ignite: Ignite) {
        val existing = ignite.cache<Any, Any>(CACHE_NAME) ?: return
        requirePersistentDefaultRegion(ignite)
        validateExistingCache(
            ignite,
            existing.getConfiguration(CacheConfiguration<Any, Any>().javaClass),
            expectedConfiguration(defaultConfig)
        )
    }

    private fun record(plan: SessionMigrationPlan, phase: SessionMigrationPhase) = SessionMigrationRecord(
        plan.migrationId, phase, plan.archiveSha256, plan.sourceDigest, plan.schemaId, plan.policyDigest,
        plan.expectedClientCount, plan.expectedClientDigest, plan.receiptDigest, plan.inventoryDigest
    )

    private fun <T> transaction(ignite: Ignite, block: () -> T): T {
        LegacySessionMigrationGuard.requireCompatibleMembers(ignite)
        return ignite.transactions().txStart(
            TransactionConcurrency.PESSIMISTIC, TransactionIsolation.SERIALIZABLE, TRANSACTION_TIMEOUT_MILLIS, 0
        ).use { tx ->
            val result = block()
            tx.commit()
            result
        }
    }

    private fun cache(ignite: Ignite, config: CacheConfig): IgniteCache<String, SessionMigrationRecord> {
        require(config.name == CACHE_NAME && config.atomicityMode == "TRANSACTIONAL" &&
            config.writeSynchronizationMode == "FULL_SYNC" && config.expiryPolicy == null &&
            config.evictionPolicy == null && config.cacheMode in setOf("PARTITIONED", "REPLICATED") &&
            config.backups >= 0) { "$CACHE_NAME requires TRANSACTIONAL/FULL_SYNC without expiry or eviction" }
        requirePersistentDefaultRegion(ignite)
        val expected = expectedConfiguration(config)
        val existing = ignite.cache<Any, Any>(CACHE_NAME)
        if (existing != null) {
            validateExistingCache(ignite, existing.getConfiguration(CacheConfiguration<Any, Any>().javaClass), expected)
            @Suppress("UNCHECKED_CAST")
            return existing as IgniteCache<String, SessionMigrationRecord>
        }
        return ignite.getOrCreateCache(expected).also { actualCache ->
            validateExistingCache(ignite,
                actualCache.getConfiguration(CacheConfiguration<String, SessionMigrationRecord>().javaClass), expected)
        }
    }

    private fun expectedConfiguration(config: CacheConfig) =
        CacheConfiguration<String, SessionMigrationRecord>(CACHE_NAME).apply {
            setTypes(String::class.java, SessionMigrationRecord::class.java)
            setSqlSchema(GlobalConstant.SCHEMA_NAME)
            setAtomicityMode(CacheAtomicityMode.TRANSACTIONAL)
            setWriteSynchronizationMode(CacheWriteSynchronizationMode.FULL_SYNC)
            setCacheMode(CacheMode.valueOf(config.cacheMode))
            setBackups(config.backups)
            setStatisticsEnabled(config.statisticsEnabled)
            setDataRegionName(null)
            setReadThrough(false)
            setWriteThrough(false)
            setCacheStoreFactory(null)
            setWriteBehindEnabled(false)
            setInterceptor(null)
            setRebalanceMode(CacheRebalanceMode.ASYNC)
            setRebalanceDelay(0)
            setPartitionLossPolicy(PartitionLossPolicy.READ_WRITE_SAFE)
        }

    private fun requirePersistentDefaultRegion(ignite: Ignite) {
        val servers = ignite.cluster().forServers().nodes()
        check(servers.isNotEmpty()) {
            "$CACHE_NAME requires at least one Ignite server with a persistent default data region"
        }
        val serverStorage = servers.map { node ->
            val raw = node.attribute<Any>(IgniteNodeAttributes.ATTR_DATA_STORAGE_CONFIG)
            val storage = when (raw) {
                is DataStorageConfiguration -> raw
                is ByteArray -> runCatching {
                    JdkMarshallerImpl().unmarshal<DataStorageConfiguration>(
                        raw, DataStorageConfiguration::class.java.classLoader
                    )
                }.getOrNull()
                else -> null
            }
            node to storage
        }
        val nonPersistent = serverStorage.filter { (_, storage) ->
            storage?.defaultDataRegionConfiguration?.isPersistenceEnabled != true
        }
        check(nonPersistent.isEmpty()) {
            "$CACHE_NAME requires every Ignite server to use a persistent default data region; " +
                "incompatible servers=${nonPersistent.joinToString { (node, _) -> node.consistentId().toString() }}"
        }
        val unsafeWal = serverStorage.filter { (_, storage) ->
            storage?.walMode !in setOf(WALMode.LOG_ONLY, WALMode.FSYNC)
        }
        check(unsafeWal.isEmpty()) {
            "$CACHE_NAME requires every Ignite server to use LOG_ONLY or FSYNC WAL mode; " +
                "incompatible servers=${unsafeWal.joinToString { (node, storage) ->
                    "${node.consistentId()} (${storage?.walMode})"
                }}"
        }
    }

    private fun validateExistingCache(
        ignite: Ignite,
        actual: CacheConfiguration<*, *>,
        expected: CacheConfiguration<*, *>
    ) {
        require(actual.name == CACHE_NAME && actual.sqlSchema == GlobalConstant.SCHEMA_NAME &&
            actual.keyType == String::class.java && actual.valueType == SessionMigrationRecord::class.java) {
            "Existing $CACHE_NAME cache has an incompatible key/value schema"
        }
        require(actual.atomicityMode == CacheAtomicityMode.TRANSACTIONAL &&
            actual.writeSynchronizationMode == CacheWriteSynchronizationMode.FULL_SYNC &&
            actual.cacheMode == expected.cacheMode && actual.backups == expected.backups) {
            "Existing $CACHE_NAME cache has incompatible transaction or replication settings"
        }
        val expiry = actual.expiryPolicyFactory?.create()
        require(expiry == null || (expiry.expiryForCreation == Duration.ETERNAL &&
            (expiry.expiryForUpdate == null || expiry.expiryForUpdate == Duration.ETERNAL) &&
            (expiry.expiryForAccess == null || expiry.expiryForAccess == Duration.ETERNAL))) {
            "Existing $CACHE_NAME cache must not expire individual records"
        }
        require(actual.evictionPolicyFactory == null && actual.evictionPolicy == null) {
            "Existing $CACHE_NAME cache must not evict individual records"
        }
        require(actual.dataRegionName == expected.dataRegionName) {
            "Existing $CACHE_NAME cache must use the configured default data region"
        }
        require(!actual.isReadThrough && !actual.isWriteThrough && actual.cacheStoreFactory == null &&
            !actual.isWriteBehindEnabled && actual.interceptor == null) {
            "Existing $CACHE_NAME cache must not delegate mutations to external stores or interceptors"
        }
        require(actual.rebalanceMode == expected.rebalanceMode && actual.rebalanceDelay == expected.rebalanceDelay) {
            "Existing $CACHE_NAME cache must use the configured automatic rebalancing settings"
        }
        require(actual.partitionLossPolicy == PartitionLossPolicy.READ_WRITE_SAFE) {
            "Existing $CACHE_NAME cache requires READ_WRITE_SAFE partition loss handling"
        }
        check(ignite.cluster().isWalEnabled(CACHE_NAME)) {
            "Existing $CACHE_NAME cache requires WAL to remain enabled"
        }
    }

    private fun validateRecord(key: String, raw: Any): SessionMigrationRecord {
        val record = when (raw) {
            is SessionMigrationRecord -> raw
            is BinaryObject -> runCatching { raw.deserialize<Any>() as? SessionMigrationRecord }.getOrNull()
            else -> null
        } ?: error("Invalid migration record for $key")
        check(record.migrationId == key) { "Migration record key does not match migrationId for $key" }
        check(record.writerVersion == LegacySessionMigrationGuard.SCHEMA_VERSION) {
            "Migration metadata belongs to an incompatible Session writer contract for $key"
        }
        check(record.phase == SessionMigrationPhase.PREPARING || record.phase == SessionMigrationPhase.COMPLETE) {
            "Unknown migration phase for $key"
        }
        runCatching { record.plan }.getOrElse {
            error("Migration record binding is malformed for $key")
        }
        return record
    }
}
