package com.wind.taiyi.verticles.sharding

import com.wind.taiyi.Application
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.chain.MessageType
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.SubscriptionStorage
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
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
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.messages.MqttSubscribeMessage
import io.vertx.mqtt.messages.MqttUnsubscribeMessage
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

class SubscriptionShardingLifecycleTest {
    @Test
    fun `undeploy waits for rebalance and removes only its own registry handlers`() = runBlocking {
        val vertx = Vertx.vertx()
        val storage = mockk<StorageManager>(relaxed = true)
        val subscriptions = mockk<SubscriptionStorage>()
        val sessions = mockk<OwnedSessionStorage>()
        val cluster = mockk<ClusterEventListener>()
        val registry = HandlerRegistry()
        val existingSubscribe = mockk<StepHandler<MqttSubscribeMessage>>(relaxed = true)
        val existingUnsubscribe = mockk<StepHandler<MqttUnsubscribeMessage>>(relaxed = true)
        registry.register(MessageType.SUBSCRIBE, existingSubscribe)
        registry.register(MessageType.UNSUBSCRIBE, existingUnsubscribe)
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val finished = AtomicBoolean(false)
        val queries = AtomicInteger()
        val ownerScope = slot<CoroutineScope>()
        val onJoined = slot<suspend (com.wind.taiyi.verticles.sharding.ClusterNodeIdentity) -> Unit>()
        val originalSharding = Application.isSharding
        var applicationMocked = false
        var testFailure: Throwable? = null
        try {
            mockkObject(Application)
            applicationMocked = true
            every { Application.nodeId } returns "sharding-lifecycle-node"
            every { Application.storageManager } returns storage
            every { Application.config } returns TaiyiConfig.fromJson(JsonObject())
            every { Application.shardKeyGenerator } returns ShardingKeyGenerator()
            every { Application.handlerRegistry } returns registry
            every { storage.subscriptionStorage } returns subscriptions
            every { storage.ownedSessionStorage } returns sessions
            every { sessions.persistentSubscriptionFilters() } returns emptyMap()
            every { cluster.getCurrentNodeId() } returns "sharding-lifecycle-node"
            every { cluster.getClusterNodes() } returns setOf("sharding-lifecycle-node")
            every { cluster.getClusterNodeBoots() } returns null
            every { cluster.start(capture(ownerScope), capture(onJoined), any()) } just Runs
            coEvery { cluster.stop() } just Runs
            every { subscriptions.getAllShardKeys() } answers {
                // Deployment now owns initial recovery. Gate the next runtime rebalance
                // to retain undeploy's physical-query and registry ownership regression.
                if (queries.getAndIncrement() > 0) {
                    entered.complete(Unit)
                    check(release.await(5, TimeUnit.SECONDS))
                    finished.set(true)
                }
                emptySet()
            }
            val deployment = vertx.deployVerticle(SubscriptionShardingVerticle(cluster)).coAwait()
            val rebalancing = ownerScope.captured.launch { onJoined.captured(ClusterNodeIdentity("sharding-lifecycle-node", java.util.UUID.randomUUID())) }
            withTimeout(5_000) { entered.await() }

            val undeploying = vertx.undeploy(deployment)

            assertNull(withTimeoutOrNull(150) { undeploying.coAwait(); true }, "Undeploy must wait for its physical rebalance query")
            assertFalse(finished.get())
            release.countDown()
            withTimeout(5_000) { undeploying.coAwait() }
            assertTrue(finished.get())
            assertTrue(rebalancing.isCompleted, "The owner must drain the runtime rebalance callback")
            assertEquals(listOf(existingSubscribe), registry.getRegisteredHandlers<MqttSubscribeMessage>(MessageType.SUBSCRIBE).map { it.handler })
            assertEquals(listOf(existingUnsubscribe), registry.getRegisteredHandlers<MqttUnsubscribeMessage>(MessageType.UNSUBSCRIBE).map { it.handler })
            for (address in listOf(
                EventBusAddress.distributeMessageAddr("local"),
                EventBusAddress.routeMessageAddr("sharding-lifecycle-node"),
                EventBusAddress.distributeMessageAddr("sharding-lifecycle-node"),
                EventBusAddress.addSubscriptionAddr("sharding-lifecycle-node"),
                EventBusAddress.removeSubscriptionAddr("sharding-lifecycle-node"),
                EventBusAddress.findSubscribersAddr("sharding-lifecycle-node")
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
                Application.isSharding = originalSharding
            }
            if (cleanupFailure != null) {
                if (testFailure != null) testFailure.addSuppressed(cleanupFailure) else throw cleanupFailure
            }
        }
    }
}
