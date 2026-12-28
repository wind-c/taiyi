package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.StorageLimits
import com.wind.taiyi.storage.ActionConfigStorage
import com.wind.taiyi.storage.ClientStorage
import com.wind.taiyi.storage.ConnectorConfigStorage
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.SessionStorage
import com.wind.taiyi.storage.InflightMessageStorage
import com.wind.taiyi.storage.RetainedMessageStorage
import com.wind.taiyi.storage.LoginAuthStorage
import com.wind.taiyi.storage.PublishAclStorage
import com.wind.taiyi.storage.RuleStorage
import com.wind.taiyi.storage.SubscriptionStorage
import com.wind.taiyi.storage.SubscribeAclStorage
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCheckedException
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.internal.IgniteKernal
import org.apache.ignite.lang.IgniteFuture
import org.slf4j.LoggerFactory

// Callback for async task completion, unified handling of success and failure
fun IgniteFuture<*>.onComplete(
    onSuccess: () -> Unit = {},
    onError: (Exception) -> Unit = {}
) {
    listen { fut ->
        try {
            fut.get()
            onSuccess()
        } catch (e: Exception) {
            onError(e)
        }
    }
}

/**
 * Ignite storage manager
 * Entry point for external use
 */
class IgniteStorageManager(
    private val ignite: Ignite,
    private val cacheConfigs: CacheConfigurations,
    storageLimits: StorageLimits = StorageLimits()
): StorageManager {
    private val quotaLedger: IgniteQuotaLedger
    init {
        LegacySessionMigrationGuard.requireReady(ignite)
        IgniteRetainedMessageStorage.requireReady(ignite, cacheConfigs.retainedMessages, cacheConfigs.ownedSessions.headers)
        IgniteLoginAuthStorage.requireReady(ignite, cacheConfigs.loginAuth)
        val owned = cacheConfigs.ownedSessions
        IgniteOwnedSessionStorage.requireReady(
            ignite, owned.headers, owned.subscriptions, owned.inflight, owned.cleanup,
            owned.publications, owned.receipts, owned.publicationCapacity, owned.maxOutboundBytesPerSession
        )
        IgniteQuotaLedger.requireReady(ignite, cacheConfigs, storageLimits)
        val existingNames = ignite.cacheNames().toSet()
        val missingCaches = buildList {
            addAll(IgniteOwnedSessionStorage.cacheConfigurations(
                owned.headers, owned.subscriptions, owned.inflight, owned.cleanup, owned.publications, owned.receipts
            ))
            add(IgniteRetainedMessageStorage.createCacheConfiguration(cacheConfigs.retainedMessages))
            add(IgniteLoginAuthStorage.createCacheConfiguration(cacheConfigs.loginAuth))
            add(IgnitePublishAclStorage.createCacheConfiguration(cacheConfigs.publishAcl))
            add(IgniteSubscribeAclStorage.createCacheConfiguration(cacheConfigs.subscribeAcl))
            add(IgniteRuleStorage.createCacheConfiguration(cacheConfigs.rules))
            add(IgniteActionConfigStorage.createCacheConfiguration(cacheConfigs.actionConfigs))
            add(IgniteConnectorConfigStorage.createCacheConfiguration(cacheConfigs.connectorConfigs))
            add(IgniteQuotaLedger.createQuotaCacheConfiguration(IgniteQuotaLedger.retainedQuotaConfig(cacheConfigs)))
            add(IgniteQuotaLedger.createQuotaCacheConfiguration(IgniteQuotaLedger.configQuotaConfig(cacheConfigs)))
        }.filter { it.name !in existingNames }
        if (missingCaches.isNotEmpty()) {
            ignite.getOrCreateCaches(missingCaches)
        }
        quotaLedger = IgniteQuotaLedger.initialize(ignite, cacheConfigs, storageLimits)
    }
    override val nodeBootId: java.util.UUID get() = ignite.cluster().localNode().id()
    override val ownedSessionStorage: com.wind.taiyi.storage.OwnedSessionStorage = cacheConfigs.ownedSessions.let { owned ->
        IgniteOwnedSessionStorage(ignite, owned.headers, owned.subscriptions, owned.inflight, owned.cleanup,
            owned.publications, receiptConfig = owned.receipts, publicationCapacity = owned.publicationCapacity,
            maxOutboundBytesPerSession = owned.maxOutboundBytesPerSession, quotaLedger = quotaLedger)
    }
    companion object {
        private const val READINESS_CLIENT_ID = "__taiyi_readiness_probe__"
    }

    private val logger = LoggerFactory.getLogger(IgniteStorageManager::class.java)
    private val cacheListenerManager = CacheListenerManager(ignite)

    override fun registerAsyncListener(cacheName: String, eventHandler: CacheEventHandler): AutoCloseable =
        cacheListenerManager.registerAsyncListener(cacheName, eventHandler)

    override fun stopAsyncListeners() = cacheListenerManager.stopAllListeners()

    override fun activeAsyncListenerCount(): Int = cacheListenerManager.activeListenerCount()

    override fun activeAsyncCursorCount(): Int = cacheListenerManager.activeCursorCount()

    override fun checkReadiness() {
        requireActiveStorage()
        LegacySessionMigrationGuard.requireReady(ignite)
        clientStorage.getClient(READINESS_CLIENT_ID)
        requireActiveStorage()
    }

    private fun requireActiveStorage() {
        check(ignite.cluster().state() == ClusterState.ACTIVE) {
            "Ignite storage must be ACTIVE to accept broker traffic"
        }
    }

    override val clientStorage: ClientStorage = object : ClientStorage {
        private fun legacyWrite(): Nothing = throw UnsupportedOperationException("Client mutations require the current SessionOwner")
        override fun getClient(clientId: String) = ownedSessionStorage.getClient(clientId)
        override fun getAllClients() = ownedSessionStorage.getAllClients()
        override fun saveClient(client: com.wind.taiyi.storage.ClientRecord): Boolean = legacyWrite()
        override fun join(clientId: String): Boolean = legacyWrite()
        override fun leave(clientId: String): Boolean = legacyWrite()
    }

    override val sessionStorage: SessionStorage
        get() = throw UnsupportedOperationException("Legacy sessions are offline migration input; use OwnedSessionStorage")

    override val subscriptionStorage: SubscriptionStorage = run {
        com.wind.taiyi.storage.OwnedSubscriptionStorage(ownedSessionStorage)
    }

    override val retainedMessageStorage: RetainedMessageStorage = run {
        IgniteRetainedMessageStorage(ignite, cacheConfigs.retainedMessages, quotaLedger = quotaLedger).also {
            IgniteRetainedMessageStorage.requireCompatibleCache(ignite, it.cache, cacheConfigs.retainedMessages)
        }
    }

    override val inflightMessageStorage: InflightMessageStorage
        get() = throw UnsupportedOperationException("Inflight mutations require the current SessionOwner")

    override val loginAuthStorage: LoginAuthStorage = run {
        IgniteLoginAuthStorage(ignite, cacheConfigs.loginAuth)
    }

    override val publishAclStorage: PublishAclStorage = run {
        IgnitePublishAclStorage(ignite, cacheConfigs.publishAcl, quotaLedger = quotaLedger)
    }

    override val subscribeAclStorage: SubscribeAclStorage = run {
        IgniteSubscribeAclStorage(ignite, cacheConfigs.subscribeAcl, quotaLedger = quotaLedger)
    }

    override val ruleStorage: RuleStorage = run {
        IgniteRuleStorage(ignite, cacheConfigs.rules, quotaLedger = quotaLedger)
    }

    override val actionConfigStorage: ActionConfigStorage = run {
        IgniteActionConfigStorage(ignite, cacheConfigs.actionConfigs, quotaLedger = quotaLedger)
    }

    override val connectorConfigStorage: ConnectorConfigStorage = run {
        IgniteConnectorConfigStorage(ignite, cacheConfigs.connectorConfigs, quotaLedger = quotaLedger)
    }

    override fun addDBUser(username: String, password: String){
        try {
            val kernal = ignite as IgniteKernal
            kernal.context().security().createUser(username, password.toCharArray())
        } catch (e: IgniteCheckedException) {
            logger.error("IgniteStorageManager addDBUser $username failed: ${e.message}")
        }
    }

    override fun alterDBUser(username: String, password: String){
        try {
            val kernal = ignite as IgniteKernal
            kernal.context().security().alterUser(username, password.toCharArray())
        } catch (e: IgniteCheckedException) {
            logger.error("IgniteStorageManager alterDBUser $username failed: ${e.message}")
        }
    }

    override fun dropDBUser(username: String){
        try {
            val kernal = ignite as IgniteKernal
            kernal.context().security().dropUser(username)
        } catch (e: IgniteCheckedException) {
            logger.error("IgniteStorageManager dropDBUser $username failed: ${e.message}")
        }
    }

    override fun shutdown() {
        cacheListenerManager.checkCanStop()
        val failures = mutableListOf<Throwable>()
        runCatching { stopAsyncListeners() }.onFailure { failures.add(it) }
        runCatching { ignite.close() }.onFailure { failures.add(it) }
        if (failures.isNotEmpty()) {
            throw IllegalStateException("Failed to shut down Ignite storage", failures.first()).apply {
                failures.drop(1).forEach { addSuppressed(it) }
            }
        }
    }
}
