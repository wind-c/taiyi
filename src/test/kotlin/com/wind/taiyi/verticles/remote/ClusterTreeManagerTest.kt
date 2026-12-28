package com.wind.taiyi.verticles.remote

import com.wind.taiyi.Application
import com.wind.taiyi.storage.SubscriptionAggInfo
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.SubscriptionStorage
import io.mockk.every
import io.mockk.mockkObject
import io.mockk.mockk
import io.mockk.unmockkObject
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

@TestInstance(TestInstance.Lifecycle.PER_METHOD)
class ClusterTreeManagerTest {

    private lateinit var clusterTreeManager: ClusterTreeManager
    private lateinit var mockSubscriptionStorage: SubscriptionStorage

    @BeforeEach
    fun setUp() {
        mockkObject(Application)
        mockSubscriptionStorage = mockk(relaxed = true)
        val mockStorageManager = mockk<StorageManager>(relaxed = true)
        every { Application.storageManager } returns mockStorageManager
        every { mockStorageManager.subscriptionStorage } returns mockSubscriptionStorage
        every { Application.nodeId } returns "test-node-id"
        every { mockSubscriptionStorage.getSubscriptionsByTopicNode(any()) } returns emptyList()

        clusterTreeManager = ClusterTreeManager()
    }

    @AfterEach
    fun tearDown() {
        if (::clusterTreeManager.isInitialized) {
            clusterTreeManager.clear()
        }
        // mockkObject(Application) 必须显式解除，否则 Application 的所有属性
        // 在后续测试中仍返回 relaxed mock（如 storageManager.getUser 返回非空），
        // 共享 E2E 环境会因此出现 bootstrap 409 + auth 401。
        unmockkObject(Application)
    }

    @Test
    fun removeSubscriptionsByNode_removesAllSubscriptionsForSpecificNodeAcrossMultipleTopics() = runBlocking {
        clusterTreeManager.addSubscription(SubscriptionAggInfo("topic/a", "node-1", mutableSetOf("client1")))
        clusterTreeManager.addSubscription(SubscriptionAggInfo("topic/b", "node-2", mutableSetOf("client2")))
        clusterTreeManager.addSubscription(SubscriptionAggInfo("topic/a", "node-3", mutableSetOf("client3")))
        clusterTreeManager.addSubscription(SubscriptionAggInfo("topic/b", "node-3", mutableSetOf("client4")))

        val removedCount = clusterTreeManager.removeSubscriptionsByNode("node-3")

        assertEquals(2, removedCount)
        assertEquals(1, clusterTreeManager.findSubscribers("topic/a").size)
        assertTrue(clusterTreeManager.findSubscribers("topic/a").containsKey("node-1"))
        assertFalse(clusterTreeManager.findSubscribers("topic/a").containsKey("node-3"))
        assertEquals(1, clusterTreeManager.findSubscribers("topic/b").size)
        assertTrue(clusterTreeManager.findSubscribers("topic/b").containsKey("node-2"))
        assertFalse(clusterTreeManager.findSubscribers("topic/b").containsKey("node-3"))
    }

    @Test
    fun removeSubscriptionsByNode_preservesTopicFilterWhenOtherNodesStillSubscribe() = runBlocking {
        clusterTreeManager.addSubscription(SubscriptionAggInfo("topic/a", "node-1", mutableSetOf("client1")))
        clusterTreeManager.addSubscription(SubscriptionAggInfo("topic/a", "node-3", mutableSetOf("client3")))

        clusterTreeManager.removeSubscriptionsByNode("node-3")

        val remainingSubs = clusterTreeManager.findSubscribers("topic/a")
        assertEquals(1, remainingSubs.size)
        assertTrue(remainingSubs.containsKey("node-1"))

        clusterTreeManager.addSubscription(SubscriptionAggInfo("topic/a", "node-1", mutableSetOf("client1-new")))
        val finalSubs = clusterTreeManager.findSubscribers("topic/a")
        assertEquals(1, finalSubs.size)
        assertTrue(finalSubs["node-1"]!!.isNotEmpty())
    }

    @Test
    fun removeSubscriptionsByNode_withNonExistentNode_returnsZeroAndNoSideEffects() = runBlocking {
        clusterTreeManager.addSubscription(SubscriptionAggInfo("topic/a", "node-1", mutableSetOf("client1")))
        clusterTreeManager.addSubscription(SubscriptionAggInfo("topic/b", "node-2", mutableSetOf("client2")))

        val removedCount = clusterTreeManager.removeSubscriptionsByNode("non-existent-node")

        assertEquals(0, removedCount)
        assertEquals(1, clusterTreeManager.findSubscribers("topic/a").size)
        assertEquals(1, clusterTreeManager.findSubscribers("topic/b").size)
    }

    @Test
    fun addSubscription_mergesClientIdsForSameNodeIdAndTopicFilter() = runBlocking {
        clusterTreeManager.addSubscription(SubscriptionAggInfo("topic/a", "node-1", mutableSetOf("client1")))
        clusterTreeManager.addSubscription(SubscriptionAggInfo("topic/a", "node-1", mutableSetOf("client2")))

        val subscribers = clusterTreeManager.findSubscribers("topic/a")
        assertEquals(1, subscribers.size)
        assertNotNull(subscribers["node-1"])
        assertEquals(2, subscribers["node-1"]!!.size)
        assertTrue(subscribers["node-1"]!!.contains("client1"))
        assertTrue(subscribers["node-1"]!!.contains("client2"))
    }

    @Test
    fun addSubscription_addsMultipleDifferentSubscriptionsCorrectly() = runBlocking {
        clusterTreeManager.addSubscriptions(listOf(
            SubscriptionAggInfo("sensor/temperature", "node-1", mutableSetOf("client-a")),
            SubscriptionAggInfo("sensor/humidity", "node-1", mutableSetOf("client-b")),
            SubscriptionAggInfo("sensor/+/data", "node-2", mutableSetOf("client-c")),
            SubscriptionAggInfo("factory/+/+/status", "node-3", mutableSetOf("client-d"))
        ))

        val tempSubs = clusterTreeManager.findSubscribers("sensor/temperature")
        assertEquals(1, tempSubs.size)
        assertTrue(tempSubs.containsKey("node-1"))
        assertTrue(tempSubs["node-1"]!!.contains("client-a"))

        val plusSubs = clusterTreeManager.findSubscribers("sensor/temp/data")
        assertEquals(1, plusSubs.size)
        assertTrue(plusSubs.containsKey("node-2"))
    }

    @Test
    fun threadSafety_sequentialAddAndRemoveOperations() = runBlocking {
        val latch = CountDownLatch(10)
        val errorCount = AtomicInteger(0)

        clusterTreeManager.addSubscription(
            SubscriptionAggInfo("topic/lock-test", "node-main", mutableSetOf("client-main"))
        )

        repeat(10) { i ->
            try {
                clusterTreeManager.addSubscription(
                    SubscriptionAggInfo("topic/lock-test", "node-$i", mutableSetOf("client-$i"))
                )
                clusterTreeManager.removeSubscriptionsByNode("node-$i")
                latch.countDown()
            } catch (e: Exception) {
                errorCount.incrementAndGet()
            }
        }

        latch.await(5, TimeUnit.SECONDS)

        assertEquals(0, errorCount.get())
        val finalSubs = clusterTreeManager.findSubscribers("topic/lock-test")
        assertEquals(1, finalSubs.size)
        assertTrue(finalSubs.containsKey("node-main"))
        assertTrue(finalSubs["node-main"]!!.contains("client-main"))
    }

    @Test
    fun findSubscribers_allowsConcurrentReadWriteWithoutErrors() = runBlocking {
        val threadCount = 12
        val operationsPerThread = 300
        val executor = Executors.newFixedThreadPool(threadCount)
        val start = CountDownLatch(1)
        val done = CountDownLatch(threadCount)
        val errorCount = AtomicInteger(0)

        repeat(threadCount) { threadIndex ->
            executor.execute {
                try {
                    start.await()
                    repeat(operationsPerThread) { operation ->
                        val topic = "topic/concurrent/${operation % 8}"
                        val nodeId = "node-${threadIndex % 4}"
                        val clientId = "client-$threadIndex-$operation"
                        clusterTreeManager.addSubscription(
                            SubscriptionAggInfo(topic, nodeId, mutableSetOf(clientId))
                        )
                        runBlocking { clusterTreeManager.findSubscribers(topic) }
                        if (operation % 3 == 0) {
                            clusterTreeManager.removeSubscription(topic, clientId, nodeId)
                        }
                        clusterTreeManager.containsSubscription(topic, nodeId, clientId)
                        clusterTreeManager.getStats()
                    }
                } catch (e: Exception) {
                    errorCount.incrementAndGet()
                } finally {
                    done.countDown()
                }
            }
        }

        start.countDown()
        assertTrue(done.await(10, TimeUnit.SECONDS), "Concurrent operations did not finish")
        executor.shutdownNow()

        assertEquals(0, errorCount.get())
    }

    @Test
    fun getStats_returnsCorrectStatisticsAfterAddAndRemoveOperations() {
        val initialStats = clusterTreeManager.getStats()
        assertEquals(0, initialStats.subscriberCount)

        clusterTreeManager.addSubscription(
            SubscriptionAggInfo("topic/a", "node-1", mutableSetOf("client1"))
        )
        clusterTreeManager.addSubscription(
            SubscriptionAggInfo("topic/b", "node-2", mutableSetOf("client2", "client3"))
        )

        val afterAddStats = clusterTreeManager.getStats()
        assertEquals(2, afterAddStats.subscriberCount)

        clusterTreeManager.removeSubscriptionsByNode("node-2")

        val afterRemoveStats = clusterTreeManager.getStats()
        assertEquals(1, afterRemoveStats.subscriberCount)
    }

    @Test
    fun removeSubscription_removesSpecificClientFromTopicFilter() = runBlocking {
        clusterTreeManager.addSubscription(
            SubscriptionAggInfo("topic/remove", "node-x", mutableSetOf("client1", "client2", "client3"))
        )

        clusterTreeManager.removeSubscription("topic/remove", "client2", "node-x")

        val subs = clusterTreeManager.findSubscribers("topic/remove")
        assertEquals(2, subs["node-x"]!!.size)
        assertFalse(subs["node-x"]!!.contains("client2"))
        assertTrue(subs["node-x"]!!.contains("client1"))
        assertTrue(subs["node-x"]!!.contains("client3"))
    }

    @Test
    fun removeSubscription_withEmptyClientIds_removesEntireSubscription() = runBlocking {
        clusterTreeManager.addSubscription(
            SubscriptionAggInfo("topic/single", "node-y", mutableSetOf("client-only"))
        )

        clusterTreeManager.removeSubscription("topic/single", "client-only", "node-y")

        val subs = clusterTreeManager.findSubscribers("topic/single")
        assertEquals(0, subs.size)
    }

    @Test
    fun containsSubscription_returnsTrueForExistingSubscription() {
        clusterTreeManager.addSubscription(
            SubscriptionAggInfo("topic/contain", "node-z", mutableSetOf("client-find"))
        )

        assertTrue(clusterTreeManager.containsSubscription("topic/contain", "node-z", "client-find"))
        assertFalse(clusterTreeManager.containsSubscription("topic/contain", "node-z", "client-not-found"))
        assertFalse(clusterTreeManager.containsSubscription("topic/contain", "node-other", "client-find"))
        assertFalse(clusterTreeManager.containsSubscription("topic/not-exist", "node-z", "client-find"))
    }
}

