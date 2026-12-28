package com.wind.taiyi.common

import com.wind.taiyi.storage.SessionIdentity
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.Application
import com.wind.taiyi.utils.awaitBlockingUnordered
import io.vertx.core.internal.logging.LoggerFactory
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlin.collections.iterator
import java.util.concurrent.locks.ReentrantReadWriteLock
import kotlin.concurrent.read
import kotlin.concurrent.write

class SubscriptionTreeManager(val storageManager: StorageManager) {
    private val logger = LoggerFactory.getLogger(SubscriptionTreeManager::class.java)
    private val topicTree = TopicFilterTree<String>() // Use client ID as subscriber
    private val initializationMutex = Mutex()
    private var initialized = false
    private val treeLock = ReentrantReadWriteLock()
    private val owners = mutableMapOf<Pair<String, String>, SessionOwner>()
    private val persistentTree = TopicFilterTree<SessionIdentity>()
    private data class PersistentFilters(val session: SessionIdentity, val filters: MutableSet<String>)
    private val persistentFilters = mutableMapOf<String, PersistentFilters>()
    private var revision = 0L

    fun subscribe(owner: SessionOwner, topicFilter: String, persistent: Boolean = false): Boolean = treeLock.write {
        val subscribed = subscribeOwned(owner, topicFilter)
        if (subscribed && persistent) addPersistentFilter(SessionIdentity(owner.clientId, owner.sessionId), topicFilter)
        subscribed
    }

    /** Publish one fully restored connection under a single tree lock. */
    fun restore(owner: SessionOwner, topicFilters: Collection<String>, persistent: Boolean = false) = treeLock.write {
        val session = SessionIdentity(owner.clientId, owner.sessionId)
        persistentFilters[owner.clientId]?.let { removePersistentFilters(it.session) }
        topicFilters.forEach { filter ->
            if (subscribeOwned(owner, filter) && persistent) addPersistentFilter(session, filter)
        }
    }

    private fun subscribeOwned(owner: SessionOwner, topicFilter: String): Boolean {
        val key = owner.clientId to topicFilter
        val existing = owners[key]
        if (existing != null && existing != owner && existing.epoch >= owner.epoch) return false
        owners[key] = owner
        topicTree.addSubscription(topicFilter, owner.clientId)
        revision++
        return true
    }

    fun unsubscribe(owner: SessionOwner, topicFilter: String, removePersistent: Boolean = false): Boolean = treeLock.write {
        val key = owner.clientId to topicFilter
        if (owners[key] != owner) return@write false
        owners.remove(key)
        topicTree.removeSubscription(topicFilter, owner.clientId)
        if (removePersistent) {
            val session = SessionIdentity(owner.clientId, owner.sessionId)
            persistentTree.removeSubscription(topicFilter, session)
            persistentFilters[owner.clientId]?.takeIf { it.session == session }?.let { entry ->
                entry.filters.remove(topicFilter)
                if (entry.filters.isEmpty()) persistentFilters.remove(owner.clientId)
            }
        }
        revision++
        true
    }

    private fun addPersistentFilter(session: SessionIdentity, topicFilter: String) {
        val previous = persistentFilters[session.clientId]
        if (previous != null && previous.session != session) removePersistentFilters(previous.session)
        val entry = persistentFilters.getOrPut(session.clientId) { PersistentFilters(session, mutableSetOf()) }
        if (entry.filters.add(topicFilter)) persistentTree.addSubscription(topicFilter, session)
    }

    private fun removePersistentFilters(session: SessionIdentity) {
        val entry = persistentFilters[session.clientId] ?: return
        if (entry.session != session) return
        persistentFilters.remove(session.clientId)
        entry.filters.forEach { persistentTree.removeSubscription(it, session) }
        revision++
    }

    fun retirePersistentSessions(sessions: List<SessionIdentity>) = treeLock.write {
        // An in-progress startup scan may still be holding the retired session.
        revision++
        sessions.forEach(::removePersistentFilters)
    }

    fun findPersistentMatches(topic: String): Map<SessionIdentity, List<String>> = treeLock.read {
        if (persistentFilters.isEmpty()) emptyMap() else persistentTree.findMatchingSubscribers1(topic)
    }

    fun matchesOwner(owner: SessionOwner, topicFilters: Collection<String>): Boolean = treeLock.read {
        topicFilters.any { owners[owner.clientId to it] == owner }
    }

    fun subscribe(clientId: String, topicFilter: String): Boolean = treeLock.write {
        topicTree.addSubscription(topicFilter, clientId)
            .also{ success ->
                if (!success) {
                    logger.debug("Client $clientId repeatedly subscribes to topic filter: $topicFilter")
                }
            }
        // Adding topicFilter to the local tree is always successful
        revision++
        true
    }

    fun unsubscribe(clientId: String, topicFilter: String): Boolean = treeLock.write {
        // Legacy cleanup cannot remove an owned connection's route.
        if (owners.containsKey(clientId to topicFilter)) return@write false
        topicTree.removeSubscription(topicFilter, clientId)
            .also { success ->
                if (!success) {
                    logger.warn("Client $clientId unsubscribes non-existent topic filter: $topicFilter")
                }
            }
        // Removing topicFilter from the local tree is always successful
        revision++
        true
    }

    fun findMatches(topic: String): MutableMap<String, MutableList<String>> {
        return treeLock.read { topicTree.findMatchingSubscribers1(topic) }
    }

    /**
     * 把匹配结果聚合到可复用的累加器中（分发热路径使用，避免每条消息的结果容器分配）。
     */
    fun findMatchesInto(topic: String, acc: SubscriberMatchAccumulator<String>) {
        treeLock.read { topicTree.findMatchingSubscribersInto(topic, acc) }
    }

    /** Restore the shared tree once, retaining ownership until physical startup work finishes. */
    suspend fun initialize() {
        initializationMutex.withLock {
            currentCoroutineContext().ensureActive()
            if (initialized) return@withLock

            val result = withContext(NonCancellable) {
                runCatching {
                    awaitBlockingUnordered { rebuildTopicTree() }
                    initialized = true
                }
            }
            currentCoroutineContext().ensureActive()
            result.getOrThrow()
        }
    }

    /**
     * Rebuild the subscription tree, used to restore subscription relationships after node restart
     */
    fun rebuildTopicTree() {
        repeat(3) {
            val before = treeLock.read { revision }
            val storage = storageManager.ownedSessionStorage
            val subscriptions = storage.currentSubscriptions(nodeId = Application.nodeId)
            val persistent = if (Application.isCluster) emptyMap() else storage.persistentSubscriptionFilters()
            val replaced = treeLock.write {
                if (revision != before) return@write false
                topicTree.clear()
                owners.clear()
                persistentTree.clear()
                persistentFilters.clear()
                persistent.forEach { (session, filters) -> filters.forEach { addPersistentFilter(session, it) } }
                for (record in subscriptions) {
                    val owner = record.sessionOwner ?: continue
                    owners[record.clientId to record.topicFilter] = owner
                    topicTree.addSubscription(record.topicFilter, record.clientId)
                }
                revision++
                true
            }
            if (replaced) return
        }
        error("Local subscriptions changed repeatedly during restoration")
    }

    fun getTreeStatistics(): TopicTreeStats {
        return treeLock.read { topicTree.getStats() }
    }

}

