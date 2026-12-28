package com.wind.taiyi.verticles.remote

import com.wind.taiyi.Application
import com.wind.taiyi.common.TopicFilterTree
import com.wind.taiyi.common.TopicTreeStats
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.SubscriptionAggInfo
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.utils.awaitStorageOperation
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import org.slf4j.LoggerFactory
import java.util.UUID
import java.util.concurrent.locks.ReentrantLock
import java.util.concurrent.locks.ReentrantReadWriteLock
import kotlin.concurrent.read
import kotlin.concurrent.withLock
import kotlin.concurrent.write

class ClusterTreeManager {
    private val logger = LoggerFactory.getLogger(ClusterTreeManager::class.java)
    private val topicTree = TopicFilterTree<SubscriptionAggInfo>()
    private val subscriptionStorage = Application.storageManager.subscriptionStorage
    private val treeLock = ReentrantReadWriteLock()
    private val reconciliationLocks = Array(64) { ReentrantLock() }
    private val knownTopicFilters = mutableSetOf<String>()
    private var revision = 0L

    fun addSubscription(subscriptionInfo: SubscriptionAggInfo): Boolean = treeLock.write {
        revision++
        addGroup(subscriptionInfo)
    }

    private fun addGroup(info: SubscriptionAggInfo): Boolean {
        knownTopicFilters.add(info.topicFilter)
        return topicTree.addSubscription(info.topicFilter,
            info.copy(clientIds = info.clientIds.toMutableSet(), clientOwners = info.clientOwners.toMutableMap())) { incoming, existing ->
            existing.firstOrNull { it.nodeId == incoming.nodeId }?.let {
                it.clientIds.addAll(incoming.clientIds)
                it.clientOwners.putAll(incoming.clientOwners)
                true
            } ?: false
        }
    }

    fun addSubscriptions(subscriptions: List<SubscriptionAggInfo>): Int = treeLock.write {
        revision++
        subscriptions.count(::addGroup)
    }

    fun removeSubscription(topicFilter: String, clientId: String, nodeId: String): Boolean = treeLock.write {
        val group = topicTree.getExactSubscribers(topicFilter).firstOrNull { it.nodeId == nodeId } ?: return@write false
        if (!group.clientIds.remove(clientId)) return@write false
        group.clientOwners.remove(clientId)
        removeEmptyGroup(group)
        revision++
        true
    }

    fun removeSubscription(topicFilter: String, nodeId: String): Boolean = treeLock.write {
        val removed = topicTree.removeSubscriptionIf(topicFilter) { it.nodeId == nodeId }
        if (topicTree.getExactSubscribers(topicFilter).isEmpty()) knownTopicFilters.remove(topicFilter)
        if (removed) revision++
        removed
    }

    fun removeSubscriptionsByNode(nodeId: String, bootId: UUID? = null): Int = treeLock.write {
        var count = 0
        for (filter in knownTopicFilters.toList()) {
            for (group in topicTree.getExactSubscribers(filter).filter { it.nodeId == nodeId }) {
                if (bootId == null) {
                    topicTree.removeSubscription(filter, group)
                    count++
                } else {
                    val clients = group.clientOwners.filterValues { it.nodeBootId == bootId }.keys.toList()
                    clients.forEach { group.clientIds.remove(it); group.clientOwners.remove(it) }
                    if (clients.isNotEmpty()) count++
                    removeEmptyGroup(group)
                }
            }
            if (topicTree.getExactSubscribers(filter).isEmpty()) knownTopicFilters.remove(filter)
        }
        if (count > 0) revision++
        count
    }

    private fun removeEmptyGroup(group: SubscriptionAggInfo) {
        if (group.clientIds.isEmpty()) topicTree.removeSubscription(group.topicFilter, group)
        if (topicTree.getExactSubscribers(group.topicFilter).isEmpty()) knownTopicFilters.remove(group.topicFilter)
    }

    /** CQ is an invalidation. Late events reread the current owner instead of replaying retired values. */
    fun reconcileClient(clientId: String) {
        reconciliationLocks[(clientId.hashCode() and Int.MAX_VALUE) % reconciliationLocks.size].withLock {
            val records = Application.storageManager.ownedSessionStorage.currentSubscriptions(clientId = clientId)
                .filter { it.nodeId != Application.nodeId }
            treeLock.write {
                for (filter in knownTopicFilters.toList()) {
                    topicTree.getExactSubscribers(filter).toList().forEach { group ->
                        group.clientIds.remove(clientId)
                        group.clientOwners.remove(clientId)
                        removeEmptyGroup(group)
                    }
                }
                records.forEach { addGroup(it.toGroup()) }
                revision++
            }
        }
    }

    suspend fun findSubscribers(topic: String): Map<String, Set<String>> {
        var result = collectSubscribers(topic)
        if (result.isEmpty()) {
            refreshTree()
            result = collectSubscribers(topic)
        }
        return result
    }

    suspend fun findSubscriberOwners(topic: String): Map<String, Map<String, SessionOwner>> {
        if (collectSubscribers(topic).isEmpty()) refreshTree()
        return treeLock.read {
            val result = mutableMapOf<String, MutableMap<String, SessionOwner>>()
            topicTree.findMatchingSubscribers3(topic) { node ->
                node.subscribers.forEach { group ->
                    result.getOrPut(group.nodeId) { mutableMapOf() }.putAll(group.clientOwners)
                }
            }
            result
        }
    }

    private fun collectSubscribers(topic: String): Map<String, Set<String>> = treeLock.read {
        val result = mutableMapOf<String, MutableSet<String>>()
        topicTree.findMatchingSubscribers3(topic) { node ->
            node.subscribers.forEach { result.getOrPut(it.nodeId) { mutableSetOf() }.addAll(it.clientIds) }
        }
        result
    }

    suspend fun rebuildTopicTree() = refreshTree()

    /** Replace a complete snapshot only if no CQ invalidation committed while it was being read. */
    suspend fun refreshTree() {
        repeat(3) {
            val before = treeLock.read { revision }
            val groups = retryOnTopologyChange {
                awaitStorageOperation { subscriptionStorage.getSubscriptionsByTopicNode(Application.nodeId) }
            }
            val replaced = treeLock.write {
                if (revision != before) return@write false
                topicTree.clear()
                knownTopicFilters.clear()
                groups.forEach(::addGroup)
                revision++
                true
            }
            if (replaced) return
        }
        error("Remote subscriptions changed repeatedly during restoration")
    }

    private suspend fun <T> retryOnTopologyChange(block: suspend () -> T): T {
        repeat(3) { attempt ->
            try { return block() } catch (failure: Exception) {
                if (failure is CancellationException) throw failure
                var cause: Throwable? = failure
                var topologyChange = false
                while (cause != null) {
                    topologyChange = topologyChange || cause.javaClass.name.contains("ClusterTopologyException") ||
                        cause.message?.contains("Topology was changed") == true
                    cause = cause.cause
                }
                if (!topologyChange || attempt == 2) throw failure
                logger.warn("Topology changed during subscription query; retrying", failure)
                delay(2000)
            }
        }
        error("Unreachable")
    }

    fun clear() = treeLock.write { topicTree.clear(); knownTopicFilters.clear(); revision++ }
    fun getStats(): TopicTreeStats = treeLock.read { topicTree.getStats() }
    fun containsSubscription(topicFilter: String, nodeId: String, clientId: String): Boolean = treeLock.read {
        topicTree.getExactSubscribers(topicFilter).any { it.nodeId == nodeId && clientId in it.clientIds }
    }
}

internal fun SubscriptionRecord.toGroup() = SubscriptionAggInfo(topicFilter, nodeId, mutableSetOf(clientId),
    sessionOwner?.let { mutableMapOf(clientId to it) } ?: mutableMapOf())
