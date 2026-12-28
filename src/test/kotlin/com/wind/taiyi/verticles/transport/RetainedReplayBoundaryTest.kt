package com.wind.taiyi.verticles.transport

import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.storage.RetainedMessage
import com.wind.taiyi.storage.RetainedMessageStorage
import com.wind.taiyi.storage.RetainedReplayPage
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.support.OwnedSessionTestStore
import com.wind.taiyi.utils.NoOpRateLimiter
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeChainContext
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeRetainedHandler
import io.mockk.clearMocks
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.netty.handler.codec.mqtt.MqttSubscriptionOption
import io.vertx.core.Context
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.MqttTopicSubscription
import io.vertx.mqtt.impl.MqttTopicSubscriptionImpl
import io.vertx.mqtt.messages.MqttPublishMessage
import io.vertx.mqtt.messages.MqttSubscribeMessage
import io.vertx.mqtt.messages.codes.MqttSubAckReasonCode
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.joinAll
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
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class RetainedReplayBoundaryTest {
    @TempDir
    lateinit var work: Path
    @Test
    fun `retained query completes on a bounded worker before subscription success and delivery`() = withFixture {
        val queryEntered = CompletableDeferred<Unit>()
        val release = latch()
        every { retained.readRetainedPage("sensors/#", null, any()) } answers {
            assertTrue(Context.isOnWorkerThread())
            calls += "query"
            queryEntered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            RetainedReplayPage(listOf(retainedMessage()), null)
        }
        val context = context(subscription())
        val request = client.clientScope.async { handle(context) }
        withTimeout(5_000) { queryEntered.await() }

        assertTrue(client.getSubscriptions().isEmpty(), "The retained preflight must precede the subscription mutation")
        assertTrue(acknowledgements.isEmpty(), "A held query must not be acknowledged as a complete subscription")
        assertTrue(deliveries.isEmpty())
        release.countDown()
        withTimeout(5_000) { request.await(); drainBackgroundWork() }

        assertEquals(listOf("query", "save", "ack", "publish"), calls)
        assertEquals(listOf(MqttQoS.AT_LEAST_ONCE), deliveries)
    }

    @Test
    // 同批过滤器按提交顺序各读取一次，后续回放沿用同一个分页流程。
    fun `multi-filter subscribe reads each retained page once`() = withFixture {
        every { retained.readRetainedPage("sensors/empty", null, any()) } answers {
            calls += "query empty"
            RetainedReplayPage(emptyList(), null)
        }
        every { retained.readRetainedPage("sensors/#", null, any()) } answers {
            calls += "query sensors"
            RetainedReplayPage(listOf(retainedMessage()), null)
        }
        every { retained.readRetainedPage("devices/#", null, any()) } answers {
            calls += "query devices"
            RetainedReplayPage(listOf(retainedMessage("devices/status")), null)
        }

        handle(context(subscription(filter = "sensors/empty"), subscription(), subscription(filter = "devices/#")))
        withTimeout(5_000) { while (client.hasRetainedReplay()) delay(5) }

        assertEquals(listOf("query empty", "query sensors", "save", "ack", "publish", "query devices", "publish"), calls)
        assertEquals(listOf(List(3) { MqttSubAckReasonCode.qosGranted(MqttQoS.AT_LEAST_ONCE) }), acknowledgements)
    }

    @Test
    fun `saturated retained preflight rejects the request without mutating subscriptions`() = withFixture {
        val occupied = CompletableDeferred<Unit>()
        val release = latch()
        val holding = background.async {
            awaitBlockingUnordered {
                occupied.complete(Unit)
                check(release.await(10, TimeUnit.SECONDS))
            }
        }
        withTimeout(5_000) { occupied.await() }
        val context = context(subscription())

        handle(context)

        assertTrue(context.isTerminated())
        assertTrue(context.validSubscriptions.isEmpty())
        assertTrue(client.getSubscriptions().isEmpty())
        assertEquals(listOf(listOf(MqttSubAckReasonCode.QUOTA_EXCEEDED)), acknowledgements)
        assertTrue(deliveries.isEmpty())
        verify(exactly = 0) { retained.readRetainedPage(any(), any(), any()) }
        release.countDown()
        withTimeout(5_000) { holding.await(); drainBackgroundWork() }
    }

    @Test
    // 预检查询期间连接关闭时，查询释放后不安装订阅。
    fun `transport closed during retained preflight leaves the subscription unsaved`() = withFixture {
        val entered = CompletableDeferred<Unit>()
        val release = latch()
        every { retained.readRetainedPage(any(), any(), any()) } answers {
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            RetainedReplayPage(listOf(retainedMessage()), null)
        }
        val context = context(subscription())
        val request = client.clientScope.async { handle(context) }
        withTimeout(5_000) { entered.await() }
        client.markTransportClosed()
        release.countDown()
        withTimeout(5_000) { request.await() }

        assertTrue(context.isTerminated())
        assertTrue(client.getSubscriptions().isEmpty())
        assertTrue(acknowledgements.isEmpty())
        assertTrue(deliveries.isEmpty())
    }

    @Test
    // 已确认订阅在分页执行器暂时繁忙时等待，释放后继续读取。
    fun `retained continuation resumes after bounded storage capacity opens`() = withFixture {
        val cursor = "sensors/before"
        every { retained.readRetainedPage("sensors/#", null, any()) } returns RetainedReplayPage(emptyList(), cursor)
        every { retained.readRetainedPage("sensors/#", cursor, any()) } returns RetainedReplayPage(listOf(retainedMessage()), null)
        val context = context(subscription())
        val entered = CompletableDeferred<Unit>()
        val release = latch()
        handler.handle(context) {
            context.validSubscriptions.forEach(client::addSubscription)
            context.subscribeAcknowledge()
            background.launch {
                awaitBlockingUnordered {
                    entered.complete(Unit)
                    check(release.await(10, TimeUnit.SECONDS))
                }
            }
            withTimeout(5_000) { entered.await() }
        }
        assertNull(withTimeoutOrNull(150) {
            while (client.hasRetainedReplay()) delay(5)
            true
        })
        assertTrue(deliveries.isEmpty())
        release.countDown()
        withTimeout(5_000) { while (client.hasRetainedReplay()) delay(5) }
        assertEquals(listOf(MqttQoS.AT_LEAST_ONCE), deliveries)
        assertEquals(1, acknowledgements.size)
        verify(exactly = 0) { endpoint.close() }
    }

    @Test
    fun `retained preflight failure never acknowledges or saves a successful subscription`() = withFixture {
        every { retained.readRetainedPage(any(), any(), any()) } throws IllegalStateException("retained cache unavailable")
        val context = context(subscription())

        handle(context)
        drainBackgroundWork()

        assertTrue(context.isTerminated())
        assertTrue(context.validSubscriptions.isEmpty())
        assertTrue(client.getSubscriptions().isEmpty())
        assertTrue(deliveries.isEmpty())
        assertEquals(listOf(listOf(MqttSubAckReasonCode.IMPLEMENTATION_SPECIFIC_ERROR)), acknowledgements)
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `cancelled retained queries stay owned until physical completion and never save or acknowledge`(physicalFailure: Boolean) = withFixture {
        val queryEntered = CompletableDeferred<Unit>()
        val release = latch()
        every { retained.readRetainedPage(any(), any(), any()) } answers {
            queryEntered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            if (physicalFailure) throw IllegalStateException("query failed after cancellation")
            RetainedReplayPage(listOf(retainedMessage()), null)
        }
        val context = context(subscription())
        val request = client.clientScope.launch { handle(context) }
        withTimeout(5_000) { queryEntered.await() }

        request.cancel()

        assertNull(withTimeoutOrNull(150) { request.join(); true }, "The physical query still belongs to this client")
        release.countDown()
        withTimeout(5_000) { request.join(); drainBackgroundWork() }
        assertTrue(client.getSubscriptions().isEmpty())
        assertTrue(acknowledgements.isEmpty())
        assertTrue(deliveries.isEmpty())
    }

    @ParameterizedTest
    @CsvSource("4,0,false,true", "4,1,true,true", "4,2,false,true", "5,0,false,true",
        "5,0,true,true", "5,1,false,true", "5,1,true,false", "5,2,false,false", "5,2,true,false")
    fun `retained handling uses protocol and the subscription state before saving`(
        protocol: Int, handling: Int, existed: Boolean, replay: Boolean
    ) = withFixture(protocol) {
        val subscription = subscription(handling)
        if (existed) client.addSubscription(subscription)
        every { retained.readRetainedPage(any(), any(), any()) } returns RetainedReplayPage(listOf(retainedMessage()), null)

        handle(context(subscription))
        drainBackgroundWork()

        verify(exactly = if (replay) 1 else 0) { retained.readRetainedPage("sensors/#", null, any()) }
        assertEquals(if (replay) listOf(MqttQoS.AT_LEAST_ONCE) else emptyList<MqttQoS>(), deliveries)
        assertEquals(1, acknowledgements.size)
    }

    @Test
    fun `terminated subscription storage does not start retained delivery`() = withFixture {
        every { retained.readRetainedPage(any(), any(), any()) } returns RetainedReplayPage(listOf(retainedMessage()), null)
        val context = context(subscription())

        handler.handle(context) { context.terminate() }
        drainBackgroundWork()

        assertTrue(deliveries.isEmpty())
        assertTrue(acknowledgements.isEmpty())
    }

    @Test
    fun `retained transport failure is observed and closes the connection after its single acknowledgement`() = withFixture {
        val transport = Promise.promise<Int>()
        val writing = CompletableDeferred<Unit>()
        every { retained.readRetainedPage(any(), any(), any()) } returns RetainedReplayPage(listOf(retainedMessage()), null)
        every { endpoint.publish(any(), any(), any(), any(), any(), any(), any()) } answers {
            calls += "publish"
            deliveries += thirdArg<MqttQoS>()
            writing.complete(Unit)
            transport.future()
        }
        val context = context(subscription())
        val request = client.clientScope.async { handle(context) }
        withTimeout(5_000) { writing.await() }

        assertFalse(request.isCompleted, "The subscription request owns the transport acceptance result")
        transport.fail("socket write unavailable")
        withTimeout(5_000) { request.await(); drainBackgroundWork() }

        assertTrue(context.isTerminated())
        assertEquals(1, acknowledgements.size)
        verify(exactly = 1) { endpoint.close() }
        assertEquals(1, client.getInflightMessages().size,
            "A failed transport must retain the persisted exchange for recovery")
        assertEquals(1, runInterruptible(Dispatchers.IO) {
            store.owned.snapshot(requireNotNull(client.sessionOwner)).outbound.size
        })
    }

    private fun subscription(handling: Int = 0, filter: String = "sensors/#"): MqttTopicSubscription = MqttTopicSubscriptionImpl(
        filter, MqttSubscriptionOption(MqttQoS.AT_LEAST_ONCE, false, false,
            MqttSubscriptionOption.RetainedHandlingPolicy.valueOf(handling))
    )

    private fun retainedMessage(topic: String = "sensors/temp"): RetainedMessage = RetainedMessage(MqttPublishMessage.create(
        9, MqttQoS.EXACTLY_ONCE, false, true, topic, Buffer.buffer("retained payload"), MqttProperties()
    ), null)

    private fun withFixture(protocol: Int = 5, block: suspend Fixture.() -> Unit) = runBlocking<Unit> {
        val store = runInterruptible(Dispatchers.IO) { OwnedSessionTestStore("retained-replay", work) }
        var vertx: Vertx? = null
        var fixture: Fixture? = null
        var testFailure: Throwable? = null
        try {
            val runtime = Vertx.vertx().also { vertx = it }
            val current = Fixture(protocol, store, runtime).also { fixture = it }
            runInterruptible(Dispatchers.IO) { store.activate(current.client) }
            withTimeout(15_000) { withContext(runtime.dispatcher()) { current.block() } }
        } catch (failure: Throwable) {
            testFailure = failure
            throw failure
        } finally {
            withContext(NonCancellable) {
                var cleanupFailure: Throwable? = null
                suspend fun cleanup(action: suspend () -> Unit) {
                    runCatching { action() }.onFailure { failure ->
                        val first = cleanupFailure
                        if (first == null) cleanupFailure = failure
                        else if (first !== failure) first.addSuppressed(failure)
                    }
                }

                fixture?.let { current ->
                    cleanup { current.releases.forEach { it.countDown() } }
                    cleanup { current.client.cancelScope() }
                    cleanup { current.client.clientScope.coroutineContext.job.join() }
                    cleanup { current.background.coroutineContext.job.cancelAndJoin() }
                }
                cleanup { vertx?.close()?.coAwait() }
                cleanup { runInterruptible(Dispatchers.IO) { store.close() } }
                fixture?.let { current ->
                    listOf(current.storage, current.retained, current.endpoint).forEach { mock ->
                        cleanup { clearMocks(mock) }
                    }
                }
                cleanupFailure?.let { failure ->
                    val original = testFailure
                    if (original == null) throw failure
                    if (original !== failure) original.addSuppressed(failure)
                }
            }
        }
    }

    private class Fixture(protocol: Int, val store: OwnedSessionTestStore, val vertx: Vertx) {
        val background = CoroutineScope(SupervisorJob() + vertx.dispatcher())
        val endpoint = mockk<MqttEndpoint>(relaxed = true)
        val retained = mockk<RetainedMessageStorage>()
        val storage = mockk<StorageManager>()
        val calls = CopyOnWriteArrayList<String>()
        val acknowledgements = CopyOnWriteArrayList<List<MqttSubAckReasonCode>>()
        val deliveries = CopyOnWriteArrayList<MqttQoS>()
        val releases = mutableListOf<CountDownLatch>()
        val client: MqttClient
        val handler: SubscribeRetainedHandler

        init {
            try {
                vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
                every { endpoint.clientIdentifier() } returns "retained-subscriber"
                every { endpoint.protocolVersion() } returns protocol
                every { endpoint.isConnected } returns true
                every { endpoint.connectProperties() } returns null
                every { endpoint.will() } returns null
                every { storage.retainedMessageStorage } returns retained
                every { storage.ownedSessionStorage } returns store.owned
                every { retained.readRetainedPage(any(), any(), any()) } returns RetainedReplayPage(emptyList(), null)
                every { endpoint.subscribeAcknowledge(any(), any(), any()) } answers {
                    acknowledgements += secondArg<List<MqttSubAckReasonCode>>().toList()
                    calls += "ack"
                    endpoint
                }
                every { endpoint.subscribeAcknowledge(any(), any<List<MqttQoS>>()) } answers {
                    acknowledgements += secondArg<List<MqttQoS>>().map { MqttSubAckReasonCode.qosGranted(it) }
                    calls += "ack"
                    endpoint
                }
                every { endpoint.publish(any(), any(), any(), any(), any(), any(), any()) } answers {
                    deliveries += thirdArg<MqttQoS>()
                    calls += "publish"
                    Future.succeededFuture(1)
                }
                client = MqttClient(endpoint, vertx, NoOpRateLimiter())
                handler = SubscribeRetainedHandler(storage)
            } catch (failure: Throwable) {
                listOf(storage, retained, endpoint).forEach { mock ->
                    runCatching { clearMocks(mock) }.onFailure {
                        if (it !== failure) failure.addSuppressed(it)
                    }
                }
                throw failure
            }
        }

        fun context(vararg subscriptions: MqttTopicSubscription): SubscribeChainContext {
            val wireSubscriptions = subscriptions.map {
                io.netty.handler.codec.mqtt.MqttTopicSubscription(it.topicName(), it.subscriptionOption())
            }
            val message = MqttSubscribeMessage.create(8, wireSubscriptions, MqttProperties.NO_PROPERTIES)
            return SubscribeChainContext(client, message).apply {
                validSubscriptions += subscriptions
                subAckQosList += subscriptions.map { it.qualityOfService() }
                subAckReasonCodes += subAckQosList.map(MqttSubAckReasonCode::qosGranted)
            }
        }

        suspend fun handle(context: SubscribeChainContext) {
            handler.handle(context) {
                calls += "save"
                context.validSubscriptions.forEach(client::addSubscription)
                context.subscribeAcknowledge()
            }
        }

        suspend fun drainBackgroundWork() {
            background.coroutineContext.job.children.toList().joinAll()
        }

        fun latch() = CountDownLatch(1).also(releases::add)
    }
}
