package com.wind.taiyi.verticles.remote

import com.wind.taiyi.Application
import com.wind.taiyi.codec.EventBusResponse
import com.wind.taiyi.codec.TransmissiblePublishMessage
import com.wind.taiyi.codec.TransmissiblePublishMessageCodec
import com.wind.taiyi.common.BrokerLifecycle
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.SubscriptionAggInfo
import com.wind.taiyi.storage.SubscriptionStorage
import com.wind.taiyi.verticles.MainVerticle
import com.wind.taiyi.verticles.sharding.ClusterEventListener
import io.mockk.coEvery
import io.mockk.every
import io.mockk.mockk
import io.mockk.mockkObject
import io.mockk.unmockkObject
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Future
import io.vertx.core.Verticle
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.MessageConsumer
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.CoroutineVerticle
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.messages.impl.MqttPublishMessageImpl
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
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
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.util.concurrent.CountDownLatch
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class RemoteStartupBarrierTest {
    @Test
    fun `deployment waits for the initial subscription recovery query`() = runBlocking {
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val queryFinished = AtomicBoolean(false)
        withRemote(query = {
            entered.complete(Unit)
            check(release.await(5, TimeUnit.SECONDS)) { "Initial subscription query was not released" }
            queryFinished.set(true)
            emptyList()
        }, release = { release.countDown() }) {
            val deployment = beginDeployment()
            withTimeout(5_000) { entered.await() }

            // The worker has entered the query and its latch remains closed. Observe the
            // public deployment Future for a bounded interval, without delaying query entry.
            assertNull(withTimeoutOrNull(150) { deployment.coAwait() },
                "Remote deployment must remain pending until initial subscription recovery finishes")
            assertFalse(deployment.isComplete, "A blocked recovery query cannot produce a ready deployment")
            assertFalse(queryFinished.get())

            release.countDown()
            val id = withTimeout(5_000) { deployment.coAwait() }

            assertTrue(queryFinished.get())
            assertTrue(id in vertx.deploymentIDs(), "Successful empty recovery must allow deployment to finish")
        }
    }

    @Test
    fun `completed deployment immediately forwards using restored remote subscriptions`() = runBlocking {
        val queries = AtomicInteger()
        withRemote(query = {
            check(queries.incrementAndGet() == 1) { "Forwarding must not use a storage fallback to hide missing initial recovery" }
            restoredSubscriptions()
        }) {
            deploy()

            assertRestoredForwarding()

            assertEquals(1, queries.get(), "Recovered routing must work without another storage query")
        }
    }

    @Test
    fun `initial query failure rolls back resources and permits a new deployment to restore forwarding`() = runBlocking {
        val queryFailure = IllegalStateException("initial subscription query failed")
        val queries = AtomicInteger()
        withRemote(query = {
            if (queries.incrementAndGet() == 1) throw queryFailure
            restoredSubscriptions()
        }) {
            val rejected = runCatching { deploy() }

            assertStartupFailure(rejected, queryFailure)
            assertEquals(2, listenerCloses.get())
            assertTrue(clusterStopped.get())
            assertNoRemoteHandlers()

            deploy()
            assertRestoredForwarding()
            assertEquals(2, queries.get(), "The new deployment must restore routing before it accepts distribution")
        }
    }

    @ParameterizedTest(name = "topology recovery eventually succeeds={0}")
    @ValueSource(booleans = [true, false])
    fun `initial topology recovery awaits retry success or fails after the terminal attempt`(succeeds: Boolean) = runBlocking {
        val topologyFailure = IllegalStateException("Topology was changed during initial subscription query")
        val queries = AtomicInteger()
        withRemote(query = {
            val attempt = queries.incrementAndGet()
            if (!succeeds || attempt == 1) throw topologyFailure
            restoredSubscriptions()
        }) {
            val deployment = runCatching { deploy() }

            if (succeeds) {
                assertTrue(deployment.isSuccess, "A transient topology failure must still allow recovered startup")
                assertEquals(2, queries.get())
                assertRestoredForwarding()
            } else {
                assertStartupFailure(deployment, topologyFailure)
                assertEquals(3, queries.get(), "Exhausting initial topology recovery must fail deployment")
                assertEquals(2, listenerCloses.get())
                assertTrue(clusterStopped.get())
                assertNoRemoteHandlers()
            }
        }
    }

    @Test
    fun `subscription listener registration failure releases the prior consumers and cluster listener`() = runBlocking {
        val registrationFailure = IllegalStateException("subscription listener registration failed")
        withRemote(query = { error("Recovery cannot run before its subscription listener is registered") },
            registrationFailure = registrationFailure) {
            val rejected = runCatching { deploy() }

            assertStartupFailure(rejected, registrationFailure)
            assertEquals(0, listenerCloses.get(), "A listener that was never acquired has no close ownership")
            assertTrue(clusterStopped.get())
            assertNoRemoteHandlers()
        }
    }

    @Test
    fun `startup rollback failure preserves the query cause and exposes the cleanup failure`() = runBlocking {
        val queryFailure = IllegalStateException("initial recovery failed before rollback")
        val closeFailure = IllegalArgumentException("subscription listener close failed")
        withRemote(query = { throw queryFailure }, closeFailure = closeFailure) {
            val rejected = runCatching { deploy() }

            val failure = assertStartupFailure(rejected, queryFailure, allowSuppressed = true)
            val cleanupFailures = generateSequence(failure) { it.cause }.flatMap { it.suppressed.asSequence() }.toList()
            assertTrue(cleanupFailures.any { cleanup -> generateSequence(cleanup) { it.cause }.any { it === closeFailure } },
                "The original query failure must retain the listener cleanup failure as suppressed evidence")
            assertEquals(2, listenerCloses.get())
            assertTrue(clusterStopped.get())
            assertNoRemoteHandlers()
        }
    }

    @Test
    fun `broker lifecycle shutdown waits for initial Remote recovery before closing storage`() = runBlocking {
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val queryFinished = AtomicBoolean(false)
        withRemote(query = {
            entered.complete(Unit)
            check(release.await(5, TimeUnit.SECONDS)) { "Closing startup query was not released" }
            queryFinished.set(true)
            emptyList()
        }, release = { release.countDown() }) {
            every { storage.stopAsyncListeners() } answers {
                assertTrue(queryFinished.get(), "Storage listeners must outlive initial recovery")
                assertEquals(2, listenerCloses.get())
                assertTrue(clusterStopped.get())
                listenersStopped.set(true)
            }
            every { storage.shutdown() } answers {
                assertTrue(queryFinished.get(), "Storage must outlive the physical recovery query")
                assertEquals(2, listenerCloses.get())
                assertTrue(clusterStopped.get())
                assertTrue(listenersStopped.get())
                assertTrue(vertx.deploymentIDs().isEmpty(), "All deployments must stop before storage closes")
                storageClosed.set(true)
            }
            val fixture = this
            val owner = object : CoroutineVerticle() {
                private lateinit var childId: String
                private var control: MessageConsumer<JsonObject>? = null

                override suspend fun start() {
                    childId = fixture.beginDeployment().coAwait()
                    control = vertx.eventBus().localConsumer<JsonObject>(MainVerticle.SHUTDOWN_ADDRESS).handler { message ->
                        launch {
                            try {
                                if (childId in vertx.deploymentIDs()) vertx.undeploy(childId).coAwait()
                                message.reply(null)
                            } catch (failure: Exception) {
                                message.fail(500, failure.message ?: "Remote child shutdown failed")
                            }
                        }
                    }
                    control?.completion()?.coAwait()
                }

                override suspend fun stop() {
                    withContext(NonCancellable) { control?.unregister()?.coAwait() }
                }
            }
            val ownerDeployment = beginDeployment(owner)
            val lifecycle = BrokerLifecycle(vertx, storage, ownerDeployment)
            val closingScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
            var closing: Deferred<Unit>? = null
            var testFailure: Throwable? = null
            try {
                withTimeout(5_000) { entered.await() }
                val shutdown = closingScope.async { lifecycle.shutdown() }
                closing = shutdown

                assertNull(withTimeoutOrNull(150) { shutdown.await(); true },
                    "Broker shutdown must await the deployment that owns initial Remote recovery")
                assertFalse(shutdown.isCompleted)
                assertFalse(queryFinished.get())
                assertFalse(listenersStopped.get())
                assertFalse(storageClosed.get())

                release.countDown()
                withTimeout(5_000) { shutdown.await() }

                assertTrue(queryFinished.get())
                assertEquals(2, listenerCloses.get())
                assertTrue(clusterStopped.get())
                assertTrue(listenersStopped.get())
                assertTrue(storageClosed.get())
                assertTrue(vertx.deploymentIDs().isEmpty())
            } catch (failure: Throwable) {
                testFailure = failure
                throw failure
            } finally {
                // This scope is external to the body: release the worker before joining
                // shutdown, even when the pending-shutdown assertion itself has failed.
                release.countDown()
                val cleanupFailure = withContext(NonCancellable) {
                    runCatching { closing?.await() }.exceptionOrNull()
                }
                closingScope.cancel()
                if (cleanupFailure != null && cleanupFailure !== testFailure) {
                    if (testFailure != null) testFailure.addSuppressed(cleanupFailure) else throw cleanupFailure
                }
            }
        }
    }

    private suspend fun withRemote(
        query: () -> List<SubscriptionAggInfo>,
        registrationFailure: Throwable? = null,
        closeFailure: Throwable? = null,
        release: () -> Unit = {},
        test: suspend Remote.() -> Unit
    ) {
        val vertx = Vertx.vertx()
        val storage = mockk<StorageManager>()
        val subscriptions = mockk<SubscriptionStorage>()
        val cluster = mockk<ClusterEventListener>()
        val remote = Remote(vertx, storage, cluster)
        var applicationMocked = false
        var testFailure: Throwable? = null
        try {
            mockkObject(Application)
            applicationMocked = true
            every { Application.nodeId } returns LOCAL_NODE
            every { Application.storageManager } returns storage
            every { storage.subscriptionStorage } returns subscriptions
            every { storage.registerAsyncListener(any(), any()) } answers {
                registrationFailure?.let { throw it }
                AutoCloseable {
                    remote.listenerCloses.incrementAndGet()
                    closeFailure?.let { throw it }
                }
            }
            every { cluster.start(any(), any(), any()) } answers { remote.clusterStopped.set(false) }
            every { cluster.getClusterNodes() } returns setOf(LOCAL_NODE, PEER_NODE)
            coEvery { cluster.stop() } answers { remote.clusterStopped.set(true) }
            every { storage.stopAsyncListeners() } answers { remote.listenersStopped.set(true) }
            every { storage.shutdown() } answers { remote.storageClosed.set(true) }
            every { subscriptions.getSubscriptionsByTopicNode(any()) } answers { query() }
            vertx.eventBus().registerDefaultCodec(TransmissiblePublishMessage::class.java, TransmissiblePublishMessageCodec())
            val peer = vertx.eventBus().consumer<TransmissiblePublishMessage>(EventBusAddress.distributeMessageAddr(PEER_NODE))
                .handler { message ->
                    val body = message.body()
                    if (body.actualTopic != "__ping__") remote.received.complete(body)
                    message.reply(EventBusResponse.success().toJsonObject())
                }
            peer.completion().coAwait()

            withTimeout(15_000) { remote.test() }
        } catch (failure: Throwable) {
            testFailure = failure
            throw failure
        } finally {
            release()
            val cleanupFailure = try {
                withContext(NonCancellable) {
                    runCatching {
                        remote.settleDeployments()
                        remote.closeRuntime().coAwait()
                    }.exceptionOrNull()
                }
            } finally {
                if (applicationMocked) unmockkObject(Application)
            }
            if (cleanupFailure != null) {
                if (testFailure != null) testFailure.addSuppressed(cleanupFailure) else throw cleanupFailure
            }
        }
    }

    private class Remote(val vertx: Vertx, val storage: StorageManager, val cluster: ClusterEventListener) {
        val listenerCloses = AtomicInteger()
        val clusterStopped = AtomicBoolean(false)
        val listenersStopped = AtomicBoolean(false)
        val storageClosed = AtomicBoolean(false)
        val received = CompletableDeferred<TransmissiblePublishMessage>()
        private val deployments = CopyOnWriteArrayList<CompletableDeferred<Unit>>()
        private var closing: Future<Void>? = null

        suspend fun deploy(): String = withTimeout(10_000) {
            beginDeployment().coAwait()
        }

        fun beginDeployment(verticle: Verticle = RemoteDistributionVerticle(cluster)): Future<String> =
            vertx.deployVerticle(verticle).also { deployment ->
                val settled = CompletableDeferred<Unit>()
                // Register while the runtime is live; shutdown may close its context
                // before fixture cleanup gets a chance to await this deployment.
                deployment.onComplete { settled.complete(Unit) }
                deployments.add(settled)
            }

        suspend fun settleDeployments() {
            var index = 0
            while (index < deployments.size) {
                val settled = deployments[index++]
                // Failed startup is a legitimate test result. Drain its public Future,
                // without reporting that already-asserted failure again as cleanup.
                withTimeout(10_000) { settled.await() }
            }
        }

        fun closeRuntime(): Future<Void> = closing ?: vertx.close().also { closing = it }

        suspend fun assertNoRemoteHandlers() {
            assertTrue(vertx.deploymentIDs().isEmpty(), "Failed startup must leave no deployments")
            for (node in listOf("local", LOCAL_NODE)) {
                val failure = runCatching {
                    vertx.eventBus().request<String>(EventBusAddress.distributeMessageAddr(node), "after-rollback",
                        DeliveryOptions().setSendTimeout(1_000)).coAwait()
                }.exceptionOrNull()
                assertTrue(failure is ReplyException, "Rollback must unregister the distribution consumer")
                assertEquals(ReplyFailure.NO_HANDLERS, (failure as ReplyException).failureType())
            }
        }

        suspend fun assertRestoredForwarding() {
            val publish = MqttPublishMessageImpl(42, MqttQoS.AT_LEAST_ONCE, false, false,
                "sensors/room-7/temperature", Buffer.buffer("restored-temperature=21"), MqttProperties.NO_PROPERTIES)
            val message = TransmissiblePublishMessage(clientId = "publisher-before-restart", nodeId = LOCAL_NODE,
                actualTopic = "sensors/room-7/temperature", timestamp = 123456789L, message = publish, sequence = 17L)
            vertx.eventBus().send(EventBusAddress.distributeMessageAddr("local"), message)

            val forwarded = withTimeout(5_000) { received.await() }

            assertEquals(PEER_NODE, forwarded.targetNodeId)
            assertEquals(setOf("restored-client-a", "restored-client-b"), forwarded.subscriberIds)
            assertEquals("sensors/room-7/temperature", forwarded.actualTopic)
            assertEquals("restored-temperature=21", forwarded.message.payload().toString())
            assertEquals("publisher-before-restart", forwarded.clientId)
            assertEquals(LOCAL_NODE, forwarded.nodeId)
        }
    }

    private fun assertStartupFailure(result: Result<String>, expectedCause: Throwable, allowSuppressed: Boolean = false): Throwable {
        assertTrue(result.isFailure, "Initial recovery or registration failure must reject deployment")
        val failure = requireNotNull(result.exceptionOrNull())
        val causes = generateSequence(failure) { it.cause }.toList()
        assertTrue(causes.any { it === expectedCause }, "Startup must retain the original failure identity")
        assertFalse(causes.any { it is CancellationException }, "Timeout or cancellation cannot stand in for the expected startup failure")
        if (!allowSuppressed) assertTrue(causes.all { it.suppressed.isEmpty() }, "Expected startup failure must not hide cleanup errors")
        return failure
    }

    private fun restoredSubscriptions(): List<SubscriptionAggInfo> = listOf(
        SubscriptionAggInfo("sensors/+/temperature", PEER_NODE, mutableSetOf("restored-client-a", "restored-client-b")).also { group ->
            group.clientIds.forEach { clientId ->
                group.clientOwners[clientId] = com.wind.taiyi.storage.SessionOwner(clientId, "restored-session", 1,
                    PEER_NODE, java.util.UUID.randomUUID(), "restored-connection")
            }
        }
    )

    companion object {
        private const val LOCAL_NODE = "remote-startup-barrier-node"
        private const val PEER_NODE = "remote-startup-peer"
    }
}
