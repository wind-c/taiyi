package com.wind.taiyi.verticles.sharding

import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.SessionIdentity
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.SubscriptionAggInfo
import com.wind.taiyi.storage.SubscriptionStorage
import com.wind.taiyi.verticles.sharding.utils.ConsistentHasher
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import io.mockk.every
import io.mockk.mockk
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class ShardingRebalanceResilienceTest {

    @Test
    fun `rebalance converges to latest topology after concurrent partition rejoin and preserves offline persistent subscriptions`() =
        runBlocking {
            val storage = mockk<SubscriptionStorage>()
            val owned = mockk<OwnedSessionStorage>()
            val hasher = ConsistentHasher(100)
            val keyGen = ShardingKeyGenerator(2)
            val nodeA = "node-a"
            val nodeB = "node-b"
            val bootA = UUID.randomUUID()
            val bootB1 = UUID.randomUUID()
            val bootB2 = UUID.randomUUID()

            val offlineSession = SessionIdentity("offline-client", "sess-1")
            val filter = "factory/line1/temp"
            val shardKey = keyGen.generateShardKey(filter)

            val firstLoadEntered = CompletableDeferred<Unit>()
            val releaseFirstLoad = CountDownLatch(1)
            val calls = AtomicInteger()

            every { storage.getAllShardKeys() } answers {
                if (calls.incrementAndGet() == 1) {
                    firstLoadEntered.complete(Unit)
                    check(releaseFirstLoad.await(5, TimeUnit.SECONDS))
                }
                setOf(shardKey)
            }
            every { storage.getSubscriptionsAggByShardKey(shardKey) } returns listOf(
                SubscriptionAggInfo(
                    topicFilter = filter,
                    nodeId = nodeA,
                    clientIds = mutableSetOf("online-client"),
                    clientOwners = mutableMapOf(
                        "online-client" to SessionOwner("online-client", "sess-on", 1, nodeA, bootA, "conn-1")
                    )
                )
            )
            every { owned.persistentSubscriptionFilters(null) } returns mapOf(offlineSession to setOf(filter))

            val manager = ShardingTreeManager(storage, hasher, keyGen, nodeA, owned)
            // Initial single-node topology after partition split (nodeB left).
            manager.updateTopology(setOf(nodeA), mapOf(nodeA to bootA))

            val firstRebalance = async(Dispatchers.Default) { manager.rebalance() }
            try {
                withTimeout(5_000) { firstLoadEntered.await() }
                // Partition heals: nodeB rejoins with a new boot incarnation while rebalance #1 is in flight.
                manager.updateTopology(setOf(nodeA, nodeB), mapOf(nodeA to bootA, nodeB to bootB2), departed = ClusterNodeIdentity(nodeB, bootB1))
                // Concurrent rebalance call returns false while mutex is held, but rebalance #1 must converge to the new routing.
                releaseFirstLoad.countDown()
                assertTrue(withTimeout(5_000) { firstRebalance.await() })
            } finally {
                releaseFirstLoad.countDown()
            }

            val ready = manager.readyRouting()
            assertNotNull(ready, "Rebalance must converge to the latest topology after partition rejoin")
            assertEquals(setOf(nodeA, nodeB), ready!!.ring.nodes)

            // If nodeA owns this shardKey after rejoin, offline persistent subscription must be indexed for QoS 1 replay.
            val matches = manager.findQos1Matches(filter)
            if (ready.getNode(shardKey) == nodeA) {
                assertEquals(listOf(filter), matches.persistent[offlineSession])
            } else {
                assertTrue(matches.persistent.isEmpty())
            }
        }
}
