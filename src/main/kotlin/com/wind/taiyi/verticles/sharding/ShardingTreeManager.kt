package com.wind.taiyi.verticles.sharding

import com.wind.taiyi.verticles.sharding.utils.ConsistentHasher
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import com.wind.taiyi.storage.SubscriptionAggInfo
import com.wind.taiyi.storage.SubscriptionStorage
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.SessionIdentity
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.StaleSessionOwnerException
import com.wind.taiyi.verticles.remote.toGroup
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.awaitStorageOperation
import io.vertx.core.json.JsonArray
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.slf4j.LoggerFactory
import java.security.MessageDigest
import java.util.HexFormat
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.LongAdder
import java.util.concurrent.locks.ReentrantLock
import java.util.UUID
import kotlin.concurrent.withLock

/**
 * 订阅分片业务逻辑服务
 * 负责核心的分片逻辑和订阅管理
 */
class ShardingTreeManager (
    private val subscriptionStorage: SubscriptionStorage,
    private val consistentHasher: ConsistentHasher,
    private val shardKeyGenerator: ShardingKeyGenerator,
    private val currentNodeId: String,
    private val ownedSessions: OwnedSessionStorage
) {
    private val logger = LoggerFactory.getLogger(ShardingTreeManager::class.java)
    // 主题树 - 核心数据结构
    private val topicTree = ShardingTopicTree()
    @Volatile
    private var desiredRouting = createRouting(consistentHasher.snapshot(), null)
    private var appliedRouting: Routing? = null
    // 并发控制
    private val rebalanceMutex = Mutex()
    // 统计信息
    private val operationStats = ConcurrentHashMap<String, LongAdder>()
    private val reconciliationLocks = Array(64) { ReentrantLock() }

    internal class Routing(
        val ring: ConsistentHasher.Snapshot,
        val nodeBoots: Map<String, UUID>?,
        virtualNodeCount: Int,
        shardLevels: Int
    ) {
        val fingerprint: String = run {
            val members = JsonArray(ring.nodes.sorted().map { listOf(it, nodeBoots?.get(it)?.toString()) })
            val canonical = JsonArray().add(ROUTING_FORMAT_VERSION).add(virtualNodeCount).add(shardLevels).add(members)
            HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(canonical.encode().toByteArray(Charsets.UTF_8)))
        }

        fun getNode(shardKey: String): String? = ring.getNode(shardKey)

        fun includes(owner: SessionOwner): Boolean =
            nodeBoots == null || nodeBoots[owner.nodeId] == owner.nodeBootId

        fun filterOwners(group: SubscriptionAggInfo): SubscriptionAggInfo? {
            if (nodeBoots == null) return group
            val live = group.clientOwners.filterValues(::includes)
            if (live.isEmpty()) return null
            return group.copy(clientIds = live.keys.toMutableSet(), clientOwners = live.toMutableMap())
        }
    }

    private fun createRouting(ring: ConsistentHasher.Snapshot, nodeBoots: Map<String, UUID>?): Routing =
        Routing(ring, nodeBoots, consistentHasher.getVirtualNodeCount(), shardKeyGenerator.shardLevels)

    internal fun updateTopology(nodeIds: Set<String>, nodeBoots: Map<String, UUID>?, departed: ClusterNodeIdentity? = null) {
        consistentHasher.replaceNodes(nodeIds)
        val ring = consistentHasher.snapshot()
        val current = desiredRouting
        if (current.ring !== ring || current.nodeBoots != nodeBoots || departed != null && nodeBoots == null) {
            desiredRouting = createRouting(ring, nodeBoots?.toMap())
        }
        if (departed != null && nodeBoots == null) topicTree.removeNodeBoot(departed.nodeId, departed.bootId)
    }

    /** Invoked on the existing CQ worker; source reads and updates are serialized per client. */
    fun reconcileClient(clientId: String) {
        reconciliationLocks[(clientId.hashCode() and Int.MAX_VALUE) % reconciliationLocks.size].withLock {
            replaceClientProjection(clientId)
        }
    }

    private suspend fun applyOwnedControl(owner: SessionOwner, clientId: String, topicFilter: String, adding: Boolean) {
        val sessions = ownedSessions
        awaitStorageOperation {
            reconciliationLocks[(clientId.hashCode() and Int.MAX_VALUE) % reconciliationLocks.size].withLock {
                val current = sessions.getClient(clientId)
                if (owner.clientId != clientId || current == null || current.sessionOwner != owner || !current.isConnected ||
                    adding && sessions.currentSubscription(owner, topicFilter) == null) throw StaleSessionOwnerException(clientId)
                replaceClientProjection(clientId)
            }
        }
    }

    private fun replaceClientProjection(clientId: String) {
        val records = ownedSessions.currentSubscriptions(clientId = clientId)
        // A persistent session remains eligible after closing. Read it after the active view.
        val persistent = ownedSessions.persistentSubscriptionFilters(clientId)
        topicTree.replaceClient(clientId) {
            val routing = desiredRouting
            val online = records.filter { record ->
                val owner = record.sessionOwner
                routing.getNode(record.shardKey) == currentNodeId && owner != null && routing.includes(owner)
            }.map { it.toGroup() }
            online to assignedPersistentFilters(persistent, routing)
        }
    }

    private fun assignedPersistentFilters(
        subscriptions: Map<SessionIdentity, Set<String>>, routing: Routing
    ): Map<SessionIdentity, Set<String>> = buildMap {
        subscriptions.forEach { (session, filters) ->
            val assigned = filters.filterTo(linkedSetOf()) {
                routing.getNode(shardKeyGenerator.generateShardKey(it)) == currentNodeId
            }
            if (assigned.isNotEmpty()) put(session, assigned)
        }
    }

    suspend fun addSubscription(clientId: String, topicFilter: String, nodeId: String, owner: SessionOwner): Pair<Boolean, String?> =
        applyControl(clientId, topicFilter, nodeId, owner, true)

    suspend fun removeSubscription(clientId: String, topicFilter: String, nodeId: String, owner: SessionOwner): Pair<Boolean, String?> =
        applyControl(clientId, topicFilter, nodeId, owner, false)

    private suspend fun applyControl(clientId: String, topicFilter: String, nodeId: String, owner: SessionOwner,
        adding: Boolean): Pair<Boolean, String?> {
        require(owner.clientId == clientId && owner.nodeId == nodeId) { "Subscription owner does not match its route" }
        val targetNode = consistentHasher.getNode(shardKeyGenerator.generateShardKey(topicFilter))
        if (targetNode != currentNodeId) return false to targetNode
        val routing = if (adding) readyRouting() else null
        if (adding && routing?.includes(owner) != true) return false to null
        applyOwnedControl(owner, clientId, topicFilter, adding)
        if (adding && readyRouting() !== routing) return false to null
        return true to currentNodeId
    }
    /**
     * 查找订阅者
     * @param topic 发布消息Topic
     * @return 订阅者信息map<nodeId, clientIds>
     */
    suspend fun findSubscribers(topic: String): Map<String, Set<String>> {
        return try {
            val result = topicTree.findSubscribers(topic)
            incrementStat("findSubscribersSuccess")
            logger.debug("Found ${result.values.sumOf { it.size }} subscribers for topic: $topic")
            result
        } catch (e: Exception) {
            if (e is CancellationException) throw e
            incrementStat("findSubscribersFailure")
            logger.error("Error finding subscribers for topic: $topic", e)
            emptyMap()
        }
    }

    fun findSubscriberOwners(topic: String): Map<String, Map<String, SessionOwner>> = topicTree.findSubscriberOwners(topic)
    internal fun findQos1Matches(topic: String): ShardSubscriptionMatches = topicTree.findQos1Matches(topic)

    /** Dispatch runs on the owning Vert.x context, alongside the topology callbacks. */
    internal fun readyRouting(): Routing? = appliedRouting?.takeIf { it === desiredRouting }

    /** Startup must perform its own recovery; a busy or failed runtime round cannot mark it ready. */
    suspend fun restoreInitialSubscriptions() {
        rebalanceMutex.withLock { loadAssignedSubscriptions() }
    }

    /** A running rebuild checks the latest generation before publishing its result. */
    suspend fun rebalance(): Boolean {
        if (!rebalanceMutex.tryLock()) {
            logger.warn("Rebalance already in progress, skipping")
            return false
        }
        return try {
            loadAssignedSubscriptions()
            true
        } catch (e: Exception) {
            if (e is CancellationException) throw e
            if (isTopologyChangeError(e)) {
                logger.warn("Topology is still unstable after rebalance retries, skipping this rebalance round")
            } else {
                logger.error("Error during rebalance", e)
            }
            incrementStat("rebalanceFailure")
            false
        } finally {
            rebalanceMutex.unlock()
        }
    }

    private suspend fun loadAssignedSubscriptions() {
        repeat(MAX_REBALANCE_CONVERGENCE_ATTEMPTS) {
            val routing = desiredRouting
            val before = topicTree.revision()
            // Each read retains physical ownership; cancellation prevents the next query.
            val assignedShardKeys = retryOnTopologyChange(block = {
                awaitStorageOperation {
                    subscriptionStorage.getAllShardKeys().filter { routing.getNode(it) == currentNodeId }
                }
            })
            val loaded = mutableListOf<SubscriptionAggInfo>()
            for (shardKey in assignedShardKeys) {
                if (desiredRouting !== routing) return@repeat
                loaded += retryOnTopologyChange(block = {
                    awaitStorageOperation { subscriptionStorage.getSubscriptionsAggByShardKey(shardKey) }
                })
            }
            if (desiredRouting !== routing) return@repeat
            val persistent = retryOnTopologyChange(block = {
                awaitStorageOperation { ownedSessions.persistentSubscriptionFilters() }
            })
            if (desiredRouting !== routing) return@repeat
            val replacement = awaitBlockingUnordered {
                ShardingTopicTree().apply {
                    addSubscriptions(loaded.mapNotNull(routing::filterOwners))
                    addPersistent(assignedPersistentFilters(persistent, routing))
                }
            }
            if (desiredRouting !== routing || !topicTree.replaceIfRevision(before, replacement)) {
                return@repeat
            }
            appliedRouting = routing
            if (desiredRouting !== routing) {
                return@repeat
            }
            logger.info("Rebalance completed: loaded {} shards with {} subscription groups",
                assignedShardKeys.size, loaded.size)
            incrementStat("rebalanceSuccess")
            return
        }
        error("Shard subscriptions or cluster membership changed repeatedly during restoration")
    }
    private fun incrementStat(operation: String) {
        operationStats.computeIfAbsent(operation) { LongAdder() }.increment()
    }

    private suspend fun <T> retryOnTopologyChange(
        block: suspend () -> T,
        maxRetries: Int = 3,
        delayMs: Long = 500
    ): T {
        var lastException: Exception? = null

        repeat(maxRetries) { attempt ->
            try {
                return block()
            } catch (e: Exception) {
                if (e is CancellationException) throw e
                if (!isTopologyChangeError(e) || attempt == maxRetries - 1) {
                    throw e
                }

                lastException = e
                logger.warn(
                    "Topology changed during sharding rebalance query, retrying ({}/{})",
                    attempt + 1,
                    maxRetries
                )
                delay(delayMs)
            }
        }

        throw lastException ?: IllegalStateException("Unreachable")
    }

    /** Clear state after the owning verticle has drained all callbacks. */
    fun clear() {
        topicTree.clear()
        operationStats.clear()
    }

    /** 获取统计信息 */
    fun getStatistics(): Map<String, Any> {
        return mapOf(
            "operationStats" to operationStats.toMap(),
            "currentNodeId" to currentNodeId,
            "rebalanceInProgress" to rebalanceMutex.isLocked
        )
    }
}

private const val ROUTING_FORMAT_VERSION = 3
private const val MAX_REBALANCE_CONVERGENCE_ATTEMPTS = 8

internal fun isTopologyChangeError(throwable: Throwable): Boolean {
    var current: Throwable? = throwable
    while (current != null) {
        if (current.javaClass.name.contains("ClusterTopologyException") ||
            current.message?.contains("Topology was changed") == true
        ) {
            return true
        }
        current = current.cause
    }
    return false
}
