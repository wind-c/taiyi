package com.wind.taiyi.verticles.sharding

import com.wind.taiyi.verticles.sharding.ignite.IgniteClusterEventListener
import io.mockk.Runs
import io.mockk.every
import io.mockk.just
import io.mockk.mockk
import io.mockk.slot
import io.mockk.verify
import io.vertx.core.internal.VertxInternal
import io.vertx.spi.cluster.ignite.IgniteClusterManager
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteEvents
import org.apache.ignite.cluster.ClusterNode
import org.apache.ignite.events.DiscoveryEvent
import org.apache.ignite.events.Event
import org.apache.ignite.events.EventType
import org.apache.ignite.lang.IgnitePredicate
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class IgniteClusterEventListenerLifecycleTest {
    @Test
    fun `stop waits for an accepted callback inside a non cancellable storage boundary`() = runBlocking {
        val vertx = mockk<VertxInternal>()
        val clusterManager = mockk<IgniteClusterManager>()
        val ignite = mockk<Ignite>()
        val events = mockk<IgniteEvents>(relaxed = true)
        val predicate = slot<IgnitePredicate<Event>>()
        every { vertx.clusterManager() } returns clusterManager
        every { clusterManager.igniteInstance } returns ignite
        every { ignite.events() } returns events
        every {
            events.localListen(
                capture(predicate), EventType.EVT_NODE_JOINED, EventType.EVT_NODE_LEFT, EventType.EVT_NODE_FAILED
            )
        } just Runs
        val node = mockk<ClusterNode>()
        val joined = mockk<DiscoveryEvent>()
        every { joined.eventNode() } returns node
        every { node.id() } returns java.util.UUID.randomUUID()
        every { node.consistentId() } returns "joined-node"
        every { joined.type() } returns EventType.EVT_NODE_JOINED
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Unconfined)
        var finished = false
        val listener = IgniteClusterEventListener(vertx)
        try {
            listener.start(scope, {
                withContext(NonCancellable) {
                    entered.complete(Unit)
                    release.await()
                    finished = true
                }
            }, { error("Unexpected leave") })
            predicate.captured.apply(joined)
            withTimeout(5_000) { entered.await() }

            val stopping = async { listener.stop() }

            assertNull(withTimeoutOrNull(150) { stopping.await(); true }, "Stop must drain an accepted callback before returning")
            assertFalse(finished)
            release.complete(Unit)
            withTimeout(5_000) { stopping.await() }
            assertTrue(finished)
        } finally {
            release.complete(Unit)
            listener.stop()
            scope.cancel()
        }
    }

    @Test
    fun `stop can retry a failed predicate detachment without admitting late callbacks`() = runBlocking {
        val vertx = mockk<VertxInternal>()
        val clusterManager = mockk<IgniteClusterManager>()
        val ignite = mockk<Ignite>()
        val events = mockk<IgniteEvents>(relaxed = true)
        val predicate = slot<IgnitePredicate<Event>>()
        val detachFailure = IllegalStateException("Predicate detachment failed")
        every { vertx.clusterManager() } returns clusterManager
        every { clusterManager.igniteInstance } returns ignite
        every { ignite.events() } returns events
        every {
            events.localListen(
                capture(predicate), EventType.EVT_NODE_JOINED, EventType.EVT_NODE_LEFT, EventType.EVT_NODE_FAILED
            )
        } just Runs
        every {
            events.stopLocalListen(any(), EventType.EVT_NODE_JOINED, EventType.EVT_NODE_LEFT, EventType.EVT_NODE_FAILED)
        } throws detachFailure andThen true
        val node = mockk<ClusterNode>()
        val joined = mockk<DiscoveryEvent>()
        every { joined.eventNode() } returns node
        every { node.id() } returns java.util.UUID.randomUUID()
        every { node.consistentId() } returns "late-node"
        every { joined.type() } returns EventType.EVT_NODE_JOINED
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Unconfined)
        var joinedCalls = 0
        val listener = IgniteClusterEventListener(vertx)
        try {
            listener.start(scope, { joinedCalls++ }, { error("Unexpected leave") })

            val failure = runCatching { listener.stop() }.exceptionOrNull()
            assertTrue(generateSequence(failure) { it.cause }.any { it === detachFailure })
            predicate.captured.apply(joined)
            assertEquals(0, joinedCalls)
            listener.stop()

            verify(exactly = 2) {
                events.stopLocalListen(
                    predicate.captured, EventType.EVT_NODE_JOINED, EventType.EVT_NODE_LEFT, EventType.EVT_NODE_FAILED
                )
            }
        } finally {
            scope.cancel()
        }
    }

    @Test
    fun `stop releases its predicate after partial registration fails`() = runBlocking {
        val vertx = mockk<VertxInternal>()
        val clusterManager = mockk<IgniteClusterManager>()
        val ignite = mockk<Ignite>()
        val events = mockk<IgniteEvents>(relaxed = true)
        val predicate = slot<IgnitePredicate<Event>>()
        val providerFailure = IllegalStateException("Registration failed after attaching one event type")
        every { vertx.clusterManager() } returns clusterManager
        every { clusterManager.igniteInstance } returns ignite
        every { ignite.events() } returns events
        every {
            events.localListen(
                capture(predicate), EventType.EVT_NODE_JOINED, EventType.EVT_NODE_LEFT, EventType.EVT_NODE_FAILED
            )
        } throws providerFailure
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Unconfined)
        val listener = IgniteClusterEventListener(vertx)
        try {
            val failure = assertThrows(IllegalStateException::class.java) {
                listener.start(scope, { error("Unexpected join") }, { error("Unexpected leave") })
            }

            assertSame(providerFailure, failure)
            listener.stop()
            verify(exactly = 1) {
                events.stopLocalListen(
                    predicate.captured, EventType.EVT_NODE_JOINED, EventType.EVT_NODE_LEFT, EventType.EVT_NODE_FAILED
                )
            }
        } finally {
            scope.cancel()
        }
    }

    @Test
    fun `stopped listener ignores late Ignite notifications and unregisters its own predicate`() = runBlocking {
        val vertx = mockk<VertxInternal>()
        val clusterManager = mockk<IgniteClusterManager>()
        val ignite = mockk<Ignite>()
        val events = mockk<IgniteEvents>(relaxed = true)
        val predicate = slot<IgnitePredicate<Event>>()
        every { vertx.clusterManager() } returns clusterManager
        every { clusterManager.igniteInstance } returns ignite
        every { ignite.events() } returns events
        every {
            events.localListen(
                capture(predicate), EventType.EVT_NODE_JOINED, EventType.EVT_NODE_LEFT, EventType.EVT_NODE_FAILED
            )
        } just Runs
        val node = mockk<ClusterNode>()
        val joined = mockk<DiscoveryEvent>()
        every { joined.eventNode() } returns node
        every { node.id() } returns java.util.UUID.randomUUID()
        every { node.consistentId() } returns "late-node"
        every { joined.type() } returns EventType.EVT_NODE_JOINED
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Unconfined)
        var joinedCalls = 0
        val listener = IgniteClusterEventListener(vertx)
        try {
            listener.start(scope, { joinedCalls++ }, { error("Unexpected leave") })

            listener.stop()
            predicate.captured.apply(joined)

            assertEquals(0, joinedCalls, "A provider notification arriving after stop must not enter application code")
            verify(exactly = 1) {
                events.stopLocalListen(
                    predicate.captured, EventType.EVT_NODE_JOINED, EventType.EVT_NODE_LEFT, EventType.EVT_NODE_FAILED
                )
            }
        } finally {
            scope.cancel()
        }
    }
}
