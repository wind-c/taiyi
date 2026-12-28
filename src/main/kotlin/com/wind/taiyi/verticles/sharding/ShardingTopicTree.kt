package com.wind.taiyi.verticles.sharding

import com.wind.taiyi.common.TopicFilterTree
import com.wind.taiyi.common.TopicTreeStats
import com.wind.taiyi.storage.SessionIdentity
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.SubscriptionAggInfo
import java.util.UUID
import java.util.concurrent.locks.ReentrantReadWriteLock
import kotlin.concurrent.read
import kotlin.concurrent.write

internal data class ShardSubscriptionMatches(
    val online: Map<String, Map<String, SessionOwner>>,
    val persistent: Map<SessionIdentity, List<String>>
)

/** Locks cover only in-memory tree operations; source reads run outside this boundary. */
class ShardingTopicTree {
    private var topicTree = TopicFilterTree<SubscriptionAggInfo>()
    private var persistentTree = TopicFilterTree<SessionIdentity>()
    private var persistentByClient = mutableMapOf<String, Pair<SessionIdentity, Set<String>>>()
    private val lock = ReentrantReadWriteLock()
    private var revision = 0L

    private fun addGroup(info: SubscriptionAggInfo): Boolean = topicTree.addSubscription(info.topicFilter,
        info.copy(clientIds = info.clientIds.toMutableSet(), clientOwners = info.clientOwners.toMutableMap())) { incoming, existing ->
        existing.firstOrNull { it.nodeId == incoming.nodeId }?.let {
            it.clientIds.addAll(incoming.clientIds)
            it.clientOwners.putAll(incoming.clientOwners)
            true
        } ?: false
    }

    fun addSubscription(subscriptionInfo: SubscriptionAggInfo): Boolean = lock.write { revision++; addGroup(subscriptionInfo) }
    fun addSubscriptions(subscriptions: List<SubscriptionAggInfo>): Int = lock.write { revision++; subscriptions.count(::addGroup) }

    fun removeSubscription(topicFilter: String, clientId: String, nodeId: String, owner: SessionOwner? = null): Boolean = lock.write {
        val group = topicTree.getExactSubscribers(topicFilter).firstOrNull { it.nodeId == nodeId } ?: return@write false
        if (group.clientOwners[clientId] != owner) return@write false
        if (!group.clientIds.remove(clientId)) return@write false
        group.clientOwners.remove(clientId)
        if (group.clientIds.isEmpty()) topicTree.removeSubscription(topicFilter, group)
        revision++
        true
    }

    fun removeSubscription(topicFilter: String, nodeId: String): Boolean = lock.write {
        revision++
        topicTree.removeSubscriptionIf(topicFilter) { it.nodeId == nodeId }
    }

    private fun addPersistentSubscriptions(subscriptions: Map<SessionIdentity, Set<String>>) {
        subscriptions.forEach { (session, filters) ->
            persistentByClient[session.clientId] = session to filters
            filters.forEach { persistentTree.addSubscription(it, session) }
        }
    }

    internal fun addPersistent(subscriptions: Map<SessionIdentity, Set<String>>) = lock.write {
        addPersistentSubscriptions(subscriptions)
        revision++
    }

    internal fun replaceClient(
        clientId: String,
        subscriptions: () -> Pair<List<SubscriptionAggInfo>, Map<SessionIdentity, Set<String>>>
    ) = lock.write {
        val (online, persistent) = subscriptions()
        for (group in topicTree.getAllSubscribers()) {
            group.clientIds.remove(clientId)
            group.clientOwners.remove(clientId)
            if (group.clientIds.isEmpty()) topicTree.removeSubscription(group.topicFilter, group)
        }
        online.forEach(::addGroup)
        persistentByClient.remove(clientId)?.let { (session, filters) ->
            filters.forEach { persistentTree.removeSubscription(it, session) }
        }
        addPersistentSubscriptions(persistent)
        revision++
    }

    fun removeNodeBoot(nodeId: String, bootId: UUID) = lock.write {
        for (group in topicTree.getAllSubscribers().filter { it.nodeId == nodeId }) {
            val clients = group.clientOwners.filterValues { it.nodeBootId == bootId }.keys.toList()
            clients.forEach { group.clientIds.remove(it); group.clientOwners.remove(it) }
            if (group.clientIds.isEmpty()) topicTree.removeSubscription(group.topicFilter, group)
        }
        revision++
    }

    fun revision(): Long = lock.read { revision }
    /** The replacement is privately built by the rebalance worker before the swap. */
    internal fun replaceIfRevision(expected: Long, replacement: ShardingTopicTree): Boolean = lock.write {
        if (revision != expected) return@write false
        topicTree = replacement.topicTree
        persistentTree = replacement.persistentTree
        persistentByClient = replacement.persistentByClient
        revision++
        true
    }

    fun findSubscribers(topic: String): Map<String, Set<String>> = lock.read {
        val result = mutableMapOf<String, MutableSet<String>>()
        topicTree.findMatchingSubscribers3(topic) { node ->
            node.subscribers.forEach { result.getOrPut(it.nodeId) { mutableSetOf() }.addAll(it.clientIds) }
        }
        result
    }

    fun findSubscriberOwners(topic: String): Map<String, Map<String, SessionOwner>> =
        lock.read { findSubscriberOwnersLocked(topic) }

    internal fun findQos1Matches(topic: String): ShardSubscriptionMatches = lock.read {
        ShardSubscriptionMatches(findSubscriberOwnersLocked(topic), persistentTree.findMatchingSubscribers1(topic))
    }

    private fun findSubscriberOwnersLocked(topic: String): Map<String, Map<String, SessionOwner>> {
        val result = mutableMapOf<String, MutableMap<String, SessionOwner>>()
        topicTree.findMatchingSubscribers3(topic) { node ->
            node.subscribers.forEach { result.getOrPut(it.nodeId) { mutableMapOf() }.putAll(it.clientOwners) }
        }
        return result
    }

    fun getNodeSubscriptions(nodeId: String): List<SubscriptionAggInfo> = lock.read {
        topicTree.getAllSubscribers().filter { it.nodeId == nodeId }.map {
            it.copy(clientIds = it.clientIds.toMutableSet(), clientOwners = it.clientOwners.toMutableMap())
        }
    }
    fun getAllSubscriptions(): List<String> = lock.read { topicTree.getAllSubscribers().map { it.topicFilter }.distinct() }
    fun clear() = lock.write {
        topicTree.clear()
        persistentTree.clear()
        persistentByClient.clear()
        revision++
    }
    fun getStats(): TopicTreeStats = lock.read { topicTree.getStats() }
    fun containsSubscription(topicFilter: String, nodeId: String, clientId: String): Boolean = lock.read {
        topicTree.getExactSubscribers(topicFilter).any { it.nodeId == nodeId && clientId in it.clientIds }
    }
}
