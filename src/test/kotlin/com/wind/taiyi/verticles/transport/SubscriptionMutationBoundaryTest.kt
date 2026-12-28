package com.wind.taiyi.verticles.transport

import com.wind.taiyi.Application
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.support.OwnedSessionTestStore
import com.wind.taiyi.utils.NoOpRateLimiter
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeAckHandler
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeAuthHandler
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeChainContext
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeQuotaHandler
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeSaveHandler
import com.wind.taiyi.verticles.transport.handler.unsubscribe.UnsubscribeAckHandler
import com.wind.taiyi.verticles.transport.handler.unsubscribe.UnsubscribeAuthHandler
import com.wind.taiyi.verticles.transport.handler.unsubscribe.UnsubscribeRemoveHandler
import io.mockk.coEvery
import io.mockk.clearMocks
import io.mockk.every
import io.mockk.mockk
import io.mockk.spyk
import io.mockk.verify
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.netty.handler.codec.mqtt.MqttSubscriptionOption
import io.vertx.core.Context
import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.MqttTopicSubscription
import io.vertx.mqtt.impl.MqttTopicSubscriptionImpl
import io.vertx.mqtt.messages.MqttSubscribeMessage
import io.vertx.mqtt.messages.MqttUnsubscribeMessage
import io.vertx.mqtt.messages.codes.MqttSubAckReasonCode
import io.vertx.mqtt.messages.codes.MqttUnsubAckReasonCode
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.kotlin.any as mockitoAny
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.doCallRealMethod
import org.mockito.kotlin.doThrow
import org.mockito.kotlin.eq
import org.mockito.kotlin.times
import org.mockito.kotlin.verify as mockitoVerify
import org.mockito.kotlin.whenever
import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class SubscriptionMutationBoundaryTest {
    @TempDir
    lateinit var workDirectory: Path

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `subscribe publishes local state and acknowledgement only after storage completes`(protocol: Int) = withFixture(protocol) {
        doAnswer {
            worker.set(Context.isOnWorkerThread())
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            it.callRealMethod()
        }.whenever(owned).subscribe(mockitoAny(), mockitoAny())
        val request = scope.async { subscribe("sensors/#") }
        try {
            withTimeout(5_000) { entered.await() }
            assertTrue(worker.get())
            assertTrue(client.getSubscriptions().isEmpty(), "Storage admission must precede local publication")
            assertTrue(tree.findMatches("sensors/value").isEmpty())
            assertEquals(0, tailCalls.get())
            verify(exactly = 0) { endpoint.subscribeAcknowledge(any(), any<List<MqttQoS>>()) }
            verify(exactly = 0) { endpoint.subscribeAcknowledge(any(), any(), any()) }
            release.countDown()
            withTimeout(5_000) { request.await() }
            assertEquals(listOf("sensors/#"), client.getSubscriptions().map { it.topicName() })
            assertTrue(tree.findMatches("sensors/value").containsKey(client.clientId))
            assertEquals(listOf("sensors/#"), storedFilters())
            assertEquals(1, tailCalls.get())
        } finally {
            release.countDown()
        }
    }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `unsubscribe retains local subscriptions until its physical deletion completes`(protocol: Int) = withFixture(protocol) {
        add("sensors/#")
        doAnswer {
            worker.set(Context.isOnWorkerThread())
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            it.callRealMethod()
        }.whenever(owned).unsubscribe(eq(owner), eq("sensors/#"))
        val request = scope.async { unsubscribe("sensors/#") }
        try {
            withTimeout(5_000) { entered.await() }
            assertTrue(worker.get())
            assertEquals(listOf("sensors/#"), client.getSubscriptions().map { it.topicName() })
            assertTrue(tree.findMatches("sensors/value").containsKey(client.clientId))
            verify(exactly = 0) { endpoint.unsubscribeAcknowledge(any()) }
            verify(exactly = 0) { endpoint.unsubscribeAcknowledge(any(), any(), any()) }
            release.countDown()
            withTimeout(5_000) { request.await() }
            assertTrue(client.getSubscriptions().isEmpty())
            assertTrue(tree.findMatches("sensors/value").isEmpty())
            assertTrue(storedFilters().isEmpty())
        } finally {
            release.countDown()
        }
    }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `saturated subscribe storage rejects without publishing state or touching storage`(protocol: Int) = withFixture(protocol) {
        vertx.configureBlockingTasks(1, 0)
        val holding = holdCapacity()
        val context = withTimeout(2_000) { subscribe("sensors/#", "other/#") }

        assertTrue(context.isTerminated())
        assertTrue(client.getSubscriptions().isEmpty())
        assertTrue(tree.findMatches("sensors/value").isEmpty())
        assertEquals(0, tailCalls.get())
        mockitoVerify(owned, times(0)).subscribe(mockitoAny(), mockitoAny())
        if (protocol == 5) {
            verify(exactly = 1) {
                endpoint.subscribeAcknowledge(8, listOf(MqttSubAckReasonCode.QUOTA_EXCEEDED,
                    MqttSubAckReasonCode.QUOTA_EXCEEDED), any())
            }
        } else {
            verify(exactly = 1) { endpoint.subscribeAcknowledge(8, listOf(MqttQoS.FAILURE, MqttQoS.FAILURE)) }
        }
        release.countDown()
        withTimeout(5_000) { holding.await() }
    }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `saturated unsubscribe storage preserves subscriptions and reports a retryable failure`(protocol: Int) = withFixture(protocol) {
        add("sensors/#")
        vertx.configureBlockingTasks(1, 0)
        val holding = holdCapacity()
        withTimeout(2_000) { unsubscribe("sensors/#") }

        assertEquals(listOf("sensors/#"), client.getSubscriptions().map { it.topicName() })
        assertTrue(tree.findMatches("sensors/value").containsKey(client.clientId))
        mockitoVerify(owned, times(0)).unsubscribe(mockitoAny(), mockitoAny())
        verify(exactly = 0) { endpoint.unsubscribeAcknowledge(9) }
        if (protocol == 5) {
            verify(exactly = 1) {
                endpoint.unsubscribeAcknowledge(9, listOf(MqttUnsubAckReasonCode.IMPLEMENTATION_SPECIFIC_ERROR), any())
            }
        } else {
            verify(exactly = 1) { endpoint.close() }
        }
        release.countDown()
        withTimeout(5_000) { holding.await() }
    }

    @Test
    fun `subscribe admission failure preserves previously rejected authorization reasons`() = withFixture(5) {
        vertx.configureBlockingTasks(1, 0)
        coEvery { auth.checkSubscribePermission("subscriber", "private/#") } returns false
        val holding = holdCapacity()
        val context = withTimeout(2_000) { subscribe("private/#", "public/#") }

        assertTrue(context.validSubscriptions.isEmpty())
        assertEquals(listOf(MqttSubAckReasonCode.NOT_AUTHORIZED, MqttSubAckReasonCode.QUOTA_EXCEEDED),
            context.subAckReasonCodes)
        mockitoVerify(owned, times(0)).subscribe(mockitoAny(), mockitoAny())
        release.countDown()
        withTimeout(5_000) { holding.await() }
    }

    @Test
    fun `subscription quota accepts the exact configured limit and rejects the next filter`() = withFixture(5, subscriptionQuota = 2) {
        val accepted = subscribe("first/#", "second/#")

        assertFalse(accepted.isTerminated())
        assertEquals(listOf("first/#", "second/#"), client.getSubscriptions().map { it.topicName() })
        assertEquals(1, tailCalls.get())

        val rejected = subscribe("third/#")

        assertTrue(rejected.isTerminated())
        assertEquals(listOf(MqttSubAckReasonCode.QUOTA_EXCEEDED), rejected.subAckReasonCodes)
        assertEquals(listOf("first/#", "second/#"), client.getSubscriptions().map { it.topicName() })
        assertEquals(1, tailCalls.get())
    }

    @Test
    fun `an indeterminate subscribe write failure closes without successful acknowledgement`() = withFixture(5) {
        doThrow(IllegalStateException("batch write outcome is unknown")).whenever(owned)
            .subscribe(mockitoAny(), mockitoAny())

        val context = SubscribeChainContext(client, subscribeMessage("sensors/#"))
        runCatching { executeSubscribe(context) }

        assertTrue(context.isTerminated())
        assertTrue(client.getSubscriptions().isEmpty())
        assertTrue(tree.findMatches("sensors/value").isEmpty())
        assertEquals(0, tailCalls.get())
        verify(exactly = 1) { endpoint.close() }
        verify(exactly = 0) { endpoint.subscribeAcknowledge(any(), any(), any()) }
    }

    @Test
    fun `a later physical unsubscribe failure retains committed removals and closes without blanket success`() = withFixture(5) {
        add("first/#")
        add("second/#")
        doCallRealMethod().whenever(owned).unsubscribe(eq(owner), eq("first/#"))
        doThrow(IllegalStateException("delete outcome is unknown")).whenever(owned)
            .unsubscribe(eq(owner), eq("second/#"))
        val context = ChainContext(client, unsubscribeMessage("first/#", "second/#"))

        runCatching { executeUnsubscribe(context) }

        assertTrue(context.isTerminated())
        assertEquals(listOf("second/#"), client.getSubscriptions().map { it.topicName() })
        assertTrue(tree.findMatches("first/value").isEmpty())
        assertTrue(tree.findMatches("second/value").containsKey(client.clientId))
        assertEquals(listOf("second/#"), storedFilters())
        verify(exactly = 1) { endpoint.close() }
        verify(exactly = 0) { endpoint.unsubscribeAcknowledge(any()) }
        verify(exactly = 0) { endpoint.unsubscribeAcknowledge(any(), any(), any()) }
    }

    @Test
    fun `unsubscribe reports committed and admission rejected filters in request order`() = withFixture(5) {
        add("first/#")
        add("second/#")
        vertx.configureBlockingTasks(1, 0)
        var holding: kotlinx.coroutines.Deferred<Unit>? = null
        every { tree.unsubscribe(owner, "first/#", removePersistent = true) } answers {
            val removed = callOriginal()
            // Occupy capacity at the local commit boundary, after the first
            // physical deletion released its slot and before the next begins.
            holding = scope.async(start = CoroutineStart.UNDISPATCHED) {
                awaitBlockingUnordered {
                    entered.complete(Unit)
                    check(release.await(10, TimeUnit.SECONDS))
                }
            }
            removed
        }

        withTimeout(5_000) { unsubscribe("first/#", "second/#") }
        withTimeout(5_000) { entered.await() }

        assertEquals(listOf("second/#"), client.getSubscriptions().map { it.topicName() })
        assertTrue(tree.findMatches("first/value").isEmpty())
        assertTrue(tree.findMatches("second/value").containsKey(client.clientId))
        assertEquals(listOf("second/#"), storedFilters())
        mockitoVerify(owned, times(1)).unsubscribe(eq(owner), eq("first/#"))
        mockitoVerify(owned, times(0)).unsubscribe(eq(owner), eq("second/#"))
        verify(exactly = 1) {
            endpoint.unsubscribeAcknowledge(9, listOf(MqttUnsubAckReasonCode.SUCCESS,
                MqttUnsubAckReasonCode.IMPLEMENTATION_SPECIFIC_ERROR), any())
        }
        release.countDown()
        withTimeout(5_000) { requireNotNull(holding).await() }
    }

    @Test
    fun `all unauthorized MQTT5 unsubscribe filters receive per filter failure reasons`() = withFixture(5) {
        coEvery { auth.checkSubscribePermission("subscriber", any()) } returns false

        val context = unsubscribe("first/#", "second/#")

        assertTrue(context.isTerminated())
        verify(exactly = 1) {
            endpoint.unsubscribeAcknowledge(9, listOf(MqttUnsubAckReasonCode.NOT_AUTHORIZED,
                MqttUnsubAckReasonCode.NOT_AUTHORIZED), any())
        }
        verify(exactly = 0) { endpoint.unsubscribeAcknowledge(9) }
        mockitoVerify(owned, times(0)).unsubscribe(mockitoAny(), mockitoAny())
    }

    @Test
    fun `MQTT5 unsubscribe validation failures preserve request order alongside authorization denials`() = withFixture(5) {
        coEvery { auth.checkSubscribePermission("subscriber", "private/#") } returns false

        val context = unsubscribe("bad/#/tail", "private/#", "bad+filter")

        assertTrue(context.isTerminated())
        verify(exactly = 1) {
            endpoint.unsubscribeAcknowledge(9, listOf(MqttUnsubAckReasonCode.TOPIC_FILTER_INVALID,
                MqttUnsubAckReasonCode.NOT_AUTHORIZED, MqttUnsubAckReasonCode.TOPIC_FILTER_INVALID), any())
        }
        verify(exactly = 0) { endpoint.unsubscribeAcknowledge(9) }
        mockitoVerify(owned, times(0)).unsubscribe(mockitoAny(), mockitoAny())
    }

    @ParameterizedTest
    @ValueSource(strings = ["subscribe", "unsubscribe"])
    fun `cancelled mutation retains its physical ownership and commits completed storage before termination`(operation: String) = withFixture(5) {
        if (operation == "unsubscribe") add("sensors/#")
        val mutated = AtomicBoolean(false)
        fun mutate() {
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            mutated.set(true)
        }
        doAnswer { mutate(); it.callRealMethod() }.whenever(owned).subscribe(mockitoAny(), mockitoAny())
        doAnswer { mutate(); it.callRealMethod() }.whenever(owned).unsubscribe(mockitoAny(), mockitoAny())
        val request = scope.launch {
            if (operation == "subscribe") subscribe("sensors/#") else unsubscribe("sensors/#")
        }
        try {
            withTimeout(5_000) { entered.await() }
            request.cancel()
            // Queue a barrier on the same event loop to let cancellation run.
            val cancellationBarrier = CompletableDeferred<Unit>()
            vertx.runOnContext { cancellationBarrier.complete(Unit) }
            cancellationBarrier.await()
            assertFalse(request.isCompleted, "The lifecycle owner must wait for the accepted physical write")
            assertFalse(mutated.get())
            release.countDown()
            withTimeout(5_000) { request.join() }
            assertTrue(mutated.get())
            if (operation == "subscribe") {
                assertEquals(listOf("sensors/#"), client.getSubscriptions().map { it.topicName() })
                assertTrue(tree.findMatches("sensors/value").containsKey(client.clientId))
                assertEquals(listOf("sensors/#"), storedFilters())
            } else {
                assertTrue(client.getSubscriptions().isEmpty())
                assertTrue(tree.findMatches("sensors/value").isEmpty())
                assertTrue(storedFilters().isEmpty())
            }
            assertEquals(0, tailCalls.get(), "Cancellation must prevent subsequent acknowledgement or replay")
            verify(exactly = 0) { endpoint.subscribeAcknowledge(any(), any(), any()) }
            verify(exactly = 0) { endpoint.unsubscribeAcknowledge(any()) }
            verify(exactly = 0) { endpoint.unsubscribeAcknowledge(any(), any(), any()) }
        } finally {
            release.countDown()
        }
    }

    private fun withFixture(protocol: Int, subscriptionQuota: Int? = null, block: suspend Fixture.() -> Unit) = runBlocking<Unit> {
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousManager = runCatching { Application.clientManager }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousGenerator = runCatching { Application.shardKeyGenerator }.getOrNull()
        val previousMetrics = Application.metricsCollector
        val previousSharding = Application.isSharding
        val store = runInterruptible(Dispatchers.IO) { OwnedSessionTestStore("subscription-mutation-test", workDirectory) }
        var vertx: Vertx? = null
        var fixture: Fixture? = null
        var testFailure: Throwable? = null
        try {
            val runtime = Vertx.vertx().also { vertx = it }
            val current = Fixture(protocol, store, runtime, subscriptionQuota).also { fixture = it }
            runInterruptible(Dispatchers.IO) { store.activate(current.client) }
            withTimeout(15_000) { withContext(current.context.dispatcher()) { current.block() } }
        } catch (failure: Throwable) {
            testFailure = failure
            throw failure
        } finally {
            withContext(NonCancellable) {
                val failures = mutableListOf<Throwable>()
                fixture?.let { current ->
                    current.release.countDown()
                    runCatching { current.client.cancelScope() }.onFailure { failures.add(it) }
                    runCatching { current.client.clientScope.coroutineContext[kotlinx.coroutines.Job]?.join() }
                        .onFailure { failures.add(it) }
                    runCatching { current.scope.coroutineContext[kotlinx.coroutines.Job]?.cancelAndJoin() }
                        .onFailure { failures.add(it) }
                }
                runCatching { vertx?.close()?.coAwait() }.onFailure { failures.add(it) }
                fixture?.let { current ->
                    listOf(current.tree, current.auth, current.endpoint).forEach { mock ->
                        runCatching { clearMocks(mock) }.onFailure { failures.add(it) }
                    }
                }
                runCatching { runInterruptible(Dispatchers.IO) { store.close() } }.onFailure { failures.add(it) }
                runCatching {
                    previousConfig?.let { Application.config = it }
                    previousManager?.let { Application.clientManager = it }
                    previousNode?.let { Application.nodeId = it }
                    previousGenerator?.let { Application.shardKeyGenerator = it }
                    Application.metricsCollector = previousMetrics
                    Application.isSharding = previousSharding
                }.onFailure { failures.add(it) }
                val primary = testFailure ?: failures.firstOrNull()
                if (primary != null) {
                    failures.filter { it !== primary }.forEach { primary.addSuppressed(it) }
                    if (testFailure == null) throw primary
                }
            }
        }
    }

    private class Fixture(
        protocol: Int,
        val store: OwnedSessionTestStore,
        val vertx: Vertx,
        subscriptionQuota: Int? = null
    ) {
        val context = vertx.orCreateContext
        val scope = CoroutineScope(SupervisorJob() + context.dispatcher())
        val storage = store.storage
        val owned = store.owned
        val owner get() = requireNotNull(client.sessionOwner)
        val tree = spyk(SubscriptionTreeManager(storage))
        val auth = mockk<AuthManager>()
        val endpoint = mockk<MqttEndpoint>(relaxed = true)
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val worker = AtomicBoolean(false)
        val tailCalls = AtomicInteger(0)
        val client: MqttClient
        val config = TaiyiConfig.fromJson(JsonObject().put("mqtt", JsonObject()
            .put("checkAuthorization", true)
            .apply { subscriptionQuota?.let { put("subscriptionQuota", it) } }))

        init {
            Application.config = config
            Application.isSharding = false
            Application.nodeId = "subscription-mutation-test"
            Application.shardKeyGenerator = ShardingKeyGenerator()
            Application.metricsCollector = null
            every { endpoint.clientIdentifier() } returns "subscriber"
            every { endpoint.protocolVersion() } returns protocol
            every { endpoint.isCleanSession } returns false
            every { endpoint.connectProperties() } returns null
            every { endpoint.will() } returns null
            client = MqttClient(endpoint, vertx, NoOpRateLimiter())
            Application.clientManager = ClientManager(config.mqtt).also { it.addClient(client) }
            coEvery { auth.checkSubscribePermission("subscriber", any()) } returns true
        }

        suspend fun add(filter: String) {
            val subscription = subscription(filter)
            runInterruptible(Dispatchers.IO) {
                owned.subscribe(owner, listOf(SubscriptionRecord.from(client.clientId, subscription)))
            }
            client.addSubscription(subscription)
            tree.subscribe(owner, filter)
        }

        suspend fun storedFilters(): List<String> = runInterruptible(Dispatchers.IO) {
            owned.snapshot(owner).subscriptions.map { it.topicFilter }.sorted()
        }

        suspend fun subscribe(vararg filters: String): SubscribeChainContext {
            val context = SubscribeChainContext(client, subscribeMessage(*filters))
            executeSubscribe(context)
            return context
        }

        suspend fun executeSubscribe(context: SubscribeChainContext) {
            SubscribeQuotaHandler(config.mqtt).handle(context) {
                SubscribeAuthHandler(auth, config.mqtt).handle(context) {
                    SubscribeSaveHandler(tree, storage).handle(context) {
                        SubscribeAckHandler(vertx).handle(context) { tailCalls.incrementAndGet() }
                    }
                }
            }
        }

        suspend fun unsubscribe(vararg filters: String): ChainContext<MqttUnsubscribeMessage> {
            val context = ChainContext(client, unsubscribeMessage(*filters))
            executeUnsubscribe(context)
            return context
        }

        suspend fun executeUnsubscribe(context: ChainContext<MqttUnsubscribeMessage>) {
            UnsubscribeAuthHandler(auth, config.mqtt).handle(context) {
                UnsubscribeRemoveHandler(tree, storage).handle(context) {
                    UnsubscribeAckHandler(vertx).handle(context) { tailCalls.incrementAndGet() }
                }
            }
        }

        suspend fun holdCapacity() = scope.async(start = CoroutineStart.UNDISPATCHED) {
            awaitBlockingUnordered {
                entered.complete(Unit)
                check(release.await(10, TimeUnit.SECONDS))
            }
        }.also { withTimeout(5_000) { entered.await() } }

        fun subscribeMessage(vararg filters: String): MqttSubscribeMessage = mockk<MqttSubscribeMessage>().also {
            every { it.messageId() } returns 8
            every { it.topicSubscriptions() } returns filters.map(::subscription)
            every { it.properties() } returns MqttProperties()
        }

        fun unsubscribeMessage(vararg filters: String): MqttUnsubscribeMessage = mockk<MqttUnsubscribeMessage>().also {
            every { it.messageId() } returns 9
            every { it.topics() } returns filters.toList()
        }

        private fun subscription(filter: String): MqttTopicSubscription =
            MqttTopicSubscriptionImpl(filter, MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_LEAST_ONCE))
    }
}
