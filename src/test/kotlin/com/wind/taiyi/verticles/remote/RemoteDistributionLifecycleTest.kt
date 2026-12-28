package com.wind.taiyi.verticles.remote

import com.wind.taiyi.Application
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.SubscriptionStorage
import com.wind.taiyi.verticles.sharding.ClusterEventListener
import io.mockk.Runs
import io.mockk.coEvery
import io.mockk.every
import io.mockk.just
import io.mockk.mockk
import io.mockk.mockkObject
import io.mockk.slot
import io.mockk.unmockkObject
import io.vertx.core.Vertx
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class RemoteDistributionLifecycleTest {
    @Test
    fun `undeploy waits for an entered subscription refresh and closes its subscription listener`() = runBlocking {
        val vertx = Vertx.vertx()
        val storage = mockk<StorageManager>(relaxed = true)
        val subscriptions = mockk<SubscriptionStorage>()
        val cluster = mockk<ClusterEventListener>()
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val finished = AtomicBoolean(false)
        val listenerClosed = AtomicBoolean(false)
        val queries = AtomicInteger()
        val ownerScope = slot<CoroutineScope>()
        val onJoined = slot<suspend (com.wind.taiyi.verticles.sharding.ClusterNodeIdentity) -> Unit>()
        var applicationMocked = false
        var testFailure: Throwable? = null
        try {
            mockkObject(Application)
            applicationMocked = true
            every { Application.nodeId } returns "remote-lifecycle-node"
            every { Application.storageManager } returns storage
            every { storage.subscriptionStorage } returns subscriptions
            every { storage.registerAsyncListener(any(), any()) } returns AutoCloseable {
                listenerClosed.set(true)
            }
            every { cluster.start(capture(ownerScope), capture(onJoined), any()) } just Runs
            every { cluster.getClusterNodes() } returns setOf("remote-lifecycle-node")
            coEvery { cluster.stop() } just Runs
            every { subscriptions.getSubscriptionsByTopicNode(any()) } answers {
                // Initial recovery must finish before deployment. Gate a subsequent owned refresh
                // so this test continues to cover undeploy waiting for physical storage work.
                if (queries.getAndIncrement() > 0) {
                    entered.complete(Unit)
                    check(release.await(5, TimeUnit.SECONDS))
                    finished.set(true)
                }
                emptyList()
            }
            val deployment = vertx.deployVerticle(RemoteDistributionVerticle(cluster)).coAwait()
            val refreshing = ownerScope.captured.launch { onJoined.captured(com.wind.taiyi.verticles.sharding.ClusterNodeIdentity("remote-lifecycle-node", java.util.UUID.randomUUID())) }
            withTimeout(5_000) { entered.await() }

            val undeploying = vertx.undeploy(deployment)

            assertNull(withTimeoutOrNull(150) { undeploying.coAwait(); true }, "Undeploy must wait for its physical refresh query")
            assertFalse(finished.get())
            release.countDown()
            withTimeout(5_000) { undeploying.coAwait() }
            assertTrue(finished.get())
            assertTrue(refreshing.isCompleted, "The owner must drain its subscription refresh callback")
            assertTrue(listenerClosed.get(), "The subscription callback owner must release its handle")
            for (address in listOf(
                EventBusAddress.distributeMessageAddr("local"),
                EventBusAddress.distributeMessageAddr("remote-lifecycle-node")
            )) {
                val rejected = runCatching {
                    vertx.eventBus().request<String>(address, "after-stop", DeliveryOptions().setSendTimeout(1_000)).coAwait()
                }.exceptionOrNull()
                assertTrue(rejected is ReplyException)
                assertEquals(ReplyFailure.NO_HANDLERS, (rejected as ReplyException).failureType())
            }
        } catch (failure: Throwable) {
            testFailure = failure
            throw failure
        } finally {
            release.countDown()
            val cleanupFailure = try {
                withContext(NonCancellable) { runCatching { vertx.close().coAwait() }.exceptionOrNull() }
            } finally {
                if (applicationMocked) unmockkObject(Application)
            }
            if (cleanupFailure != null) {
                if (testFailure != null) testFailure.addSuppressed(cleanupFailure) else throw cleanupFailure
            }
        }
    }
}
