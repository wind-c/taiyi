package com.wind.taiyi.verticles.sharding.ignite

import com.wind.taiyi.verticles.sharding.ClusterEventListener
import com.wind.taiyi.verticles.sharding.ClusterNodeIdentity
import com.wind.taiyi.utils.awaitBlockingUnordered
import io.vertx.core.Vertx
import io.vertx.core.internal.VertxInternal
import io.vertx.spi.cluster.ignite.IgniteClusterManager
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import org.apache.ignite.Ignite
import org.apache.ignite.events.DiscoveryEvent
import org.apache.ignite.events.Event
import org.apache.ignite.events.EventType
import org.apache.ignite.lang.IgnitePredicate
import org.slf4j.LoggerFactory
import java.util.UUID

/**
 * Ignite 集群事件监听器实现
 */
class IgniteClusterEventListener(
    private val vertx: Vertx
) : ClusterEventListener {

    private val logger = LoggerFactory.getLogger(IgniteClusterEventListener::class.java)
    private val lifecycleLock = Any()
    private val stopMutex = Mutex()
    private var registration: Registration? = null
    private var stopped = false

    private class Registration(val job: Job, val predicate: IgnitePredicate<Event>) {
        var ready = false
    }

    private val ignite: Ignite by lazy {
        getClusterManager().igniteInstance
    }

    override fun start(
        coroutineScope: CoroutineScope,
        onNodeJoined: suspend (ClusterNodeIdentity) -> Unit,
        onNodeLeft: suspend (ClusterNodeIdentity) -> Unit
    ) {
        synchronized(lifecycleLock) {
            check(!stopped) { "Ignite cluster event listener has stopped" }
            if (registration != null) return

            val callbackJob = SupervisorJob(coroutineScope.coroutineContext[Job])
            val callbackScope = CoroutineScope(coroutineScope.coroutineContext + callbackJob)
            val predicate = IgnitePredicate<Event> { event ->
                synchronized(lifecycleLock) {
                    if (stopped) return@IgnitePredicate false
                    val current = registration ?: return@IgnitePredicate false
                    if (current.job !== callbackJob) return@IgnitePredicate false
                    if (current.ready && event is DiscoveryEvent) {
                        callbackScope.launch {
                            val eventNode = event.eventNode()
                            val nodeId = eventNode?.consistentId()?.toString()
                            if (nodeId != null) {
                                val identity = ClusterNodeIdentity(nodeId, eventNode.id())
                                when (event.type()) {
                                    EventType.EVT_NODE_JOINED -> {
                                        logger.info("Ignite node joined: $nodeId")
                                        onNodeJoined(identity)
                                    }
                                    EventType.EVT_NODE_LEFT, EventType.EVT_NODE_FAILED -> {
                                        logger.info("Ignite node left: $nodeId")
                                        onNodeLeft(identity)
                                    }
                                }
                            }
                        }
                    }
                    true
                }
            }
            val current = Registration(callbackJob, predicate)
            registration = current
            try {
                ignite.events().localListen(
                    predicate, EventType.EVT_NODE_JOINED, EventType.EVT_NODE_LEFT, EventType.EVT_NODE_FAILED
                )
                current.ready = true
            } catch (failure: Throwable) {
                // Keep the exact handle: Ignite may have registered only some event types.
                stopped = true
                callbackJob.cancel()
                throw failure
            }
        }
        logger.info("Ignite cluster event listener started")
    }

    override suspend fun stop() = withContext(NonCancellable) {
        stopMutex.withLock {
            val current = synchronized(lifecycleLock) {
                stopped = true
                registration?.also { it.ready = false }
            } ?: return@withLock
            try {
                awaitBlockingUnordered(waitForCapacity = true) {
                    ignite.events().stopLocalListen(
                        current.predicate, EventType.EVT_NODE_JOINED, EventType.EVT_NODE_LEFT, EventType.EVT_NODE_FAILED
                    )
                }
                synchronized(lifecycleLock) {
                    if (registration === current) registration = null
                }
            } finally {
                current.job.cancelAndJoin()
            }
            logger.info("Ignite cluster event listener stopped")
        }
    }

    override fun getCurrentNodeId(): String {
        return ignite.cluster().localNode().consistentId().toString()
    }

    override fun getClusterNodes(): Set<String> {
        return ignite.cluster().nodes().map { it.consistentId().toString() }.toSet()
    }

    override fun getClusterNodeBoots(): Map<String, UUID> =
        ignite.cluster().nodes().associate { it.consistentId().toString() to it.id() }

    fun getClusterManager(): IgniteClusterManager {
        val clusterManager = requireNotNull((vertx as VertxInternal).clusterManager()) {
            "The clusterManager does not exist, which violates the business rules."
        }
        return clusterManager as IgniteClusterManager
    }
}
