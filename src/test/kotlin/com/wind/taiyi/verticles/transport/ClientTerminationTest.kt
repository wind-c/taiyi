package com.wind.taiyi.verticles.transport

import com.wind.taiyi.Application
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.common.ClientEvent
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.InflightStatus
import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.InflightDirection
import com.wind.taiyi.storage.SessionTerminationCause
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.support.OwnedSessionTestStore
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import com.wind.taiyi.verticles.transport.handler.connect.ClientCreateHandler
import com.wind.taiyi.verticles.transport.handler.connect.ConnectMessage
import io.mockk.every
import io.mockk.clearMocks
import io.mockk.isMockKMock
import io.mockk.mockk
import io.mockk.verify
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import io.vertx.mqtt.MqttClientOptions
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.MqttServer
import io.vertx.mqtt.MqttServerOptions
import io.vertx.mqtt.MqttWill
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.kotlin.any as mockitoAny
import org.mockito.kotlin.anyOrNull
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.doCallRealMethod
import org.mockito.kotlin.doThrow
import org.mockito.kotlin.eq
import org.mockito.kotlin.times
import org.mockito.kotlin.verify as mockitoVerify
import org.mockito.kotlin.whenever
import java.nio.file.Path
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class ClientTerminationTest {
    @TempDir
    lateinit var workDirectory: Path

    @Test
    fun `saturated blocking capacity preserves the final session snapshot before releasing the client`() = withFixture {
        val current = client()
        val owner = requireNotNull(current.sessionOwner)
        val outbound = message(7)
        subscribe(current, 12)
        io { owned.saveInflight(owner, InflightDirection.OUTBOUND, outbound) }
        current.addInflightMessage(outbound)
        vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val holding = scope.async {
            awaitBlockingUnordered {
                entered.complete(Unit)
                check(release.await(10, TimeUnit.SECONDS))
            }
        }
        try {
            withTimeout(5_000) { entered.await() }
            val terminating = scope.async { processor.handleClientClose(current) }
            assertNull(withTimeoutOrNull(150) { terminating.await(); true },
                "Final persistence must wait for capacity instead of discarding the snapshot")
            assertSame(current, manager.getClient(current.clientId))
            assertTrue(current.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isActive == true)
            assertEquals(listOf(7), io { owned.snapshot(requireNotNull(current.sessionOwner)).outbound.map { it.messageId } })
            mockitoVerify(owned, times(0)).disconnect(mockitoAny(), anyOrNull(), mockitoAny(), anyOrNull())

            release.countDown()
            withTimeout(5_000) { holding.await(); terminating.await() }
            val restored = io { store.restore(current.clientId) }
            assertTrue(restored.sessionPresent)
            assertEquals(12, restored.snapshot.subscriptions.single().subscriptionIdentifier)
            assertEquals(listOf(7), restored.snapshot.outbound.map { it.messageId })
            mockitoVerify(owned, times(1)).disconnect(mockitoAny(), anyOrNull(), mockitoAny(), anyOrNull())
            assertNull(manager.getClient(current.clientId))
            assertFalse(current.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isActive ?: true)
        } finally {
            release.countDown()
        }
    }

    @Test
    fun `storage and transport close failures retain owned runtime until an explicit retry succeeds`() = withFixture {
        val current = client()
        val owner = requireNotNull(current.sessionOwner)
        doThrow(IllegalStateException("session store unavailable")).whenever(owned)
            .disconnect(mockitoAny(), anyOrNull(), mockitoAny(), anyOrNull())
        every { current.endpoint.close() } throws IllegalStateException("transport close unavailable")

        val result = runCatching { processor.handleClientClose(current) }
        val failures = generateSequence(result.exceptionOrNull()) { it.cause }.toList()
        val messages = failures.map { it.message } + failures.flatMap { it.suppressed.toList() }.map { it.message }
        assertTrue("session store unavailable" in messages)
        assertTrue("transport close unavailable" in messages)
        assertSame(current, manager.getClient(current.clientId))
        assertTrue(current.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isActive == true)
        assertFalse(io { owned.hasCompletedDisconnection(owner) })

        doCallRealMethod().whenever(owned).disconnect(mockitoAny(), anyOrNull(), mockitoAny(), anyOrNull())
        every { current.endpoint.close() } answers { current.markTransportClosed() }
        processor.handleClientClose(current)
        assertTrue(io { owned.hasCompletedDisconnection(owner) })
        assertEquals(0, manager.getActiveClientCount())
    }

    @Test
    fun `failed endpoint close retains the sealed snapshot until physical close is retried`() = withFixture {
        val current = client()
        val owner = requireNotNull(current.sessionOwner)
        val outbound = message(7)
        io { owned.saveInflight(owner, InflightDirection.OUTBOUND, outbound) }
        current.addInflightMessage(outbound)
        every { current.endpoint.close() } throws IllegalStateException("transport close unavailable")

        val result = runCatching { processor.handleClientClose(current) }
        assertEquals("transport close unavailable", result.exceptionOrNull()?.message)
        assertSame(current, manager.getClient(current.clientId))
        assertFalse(io { requireNotNull(owned.getClient(current.clientId)).isConnected })
        assertFalse(io { owned.hasCompletedDisconnection(owner) })
        assertTrue(current.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isActive == true)

        every { current.endpoint.close() } answers { current.markTransportClosed() }
        processor.handleClientClose(current)
        assertEquals(listOf(7), io { store.restore(current.clientId).snapshot.outbound.map { it.messageId } })
        assertEquals(0, manager.getActiveClientCount())
        assertFalse(current.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isActive ?: true)
    }

    @Test
    fun `persistent close saves the final outbound snapshot without deleting inbound receipts`() = withFixture {
        val current = client()
        subscribe(current, 12)
        val outbound = message(7)
        io { owned.saveInflight(requireNotNull(current.sessionOwner), InflightDirection.OUTBOUND, outbound) }
        current.addInflightMessage(outbound)
        io {
            val owner = requireNotNull(current.sessionOwner)
            owned.saveInflight(owner, InflightDirection.OUTBOUND, message(99))
            check(owned.removeInflight(owner, InflightDirection.OUTBOUND, 99))
            owned.receiveInboundQos2(owner, 9, com.wind.taiyi.codec.JsonPublishMessage.from(message(9).message).copy(qosLevel = 2),
                com.wind.taiyi.common.PublicationExtensions.EMPTY)
        }

        processor.handleClientClose(current)

        val restored = io { store.restore(current.clientId) }
        assertTrue(restored.sessionPresent)
        assertEquals(12, restored.snapshot.subscriptions.single().subscriptionIdentifier)
        assertEquals(listOf(7), restored.snapshot.outbound.map { it.messageId })
        assertEquals(listOf(9), restored.snapshot.receipts.map { it.packetId })
        assertNull(manager.getClient(current.clientId))
        assertFalse(current.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isActive ?: true)
    }

    @Test
    fun `graceful disconnect cancels the durable Will and duplicate close shares its result`() = withFixture {
        val current = client(will = will())
        val owner = requireNotNull(current.sessionOwner)
        val willId = io { requireNotNull(owned.snapshot(owner).willId) }

        processor.handleDisconnect(current, "normal disconnect")
        processor.handleClientClose(current)

        assertNull(io { owned.getWill(owner, willId) })
        assertNull(current.session.willMessage)
        assertTrue(io { owned.hasCompletedDisconnection(owner) })
        mockitoVerify(owned, times(1)).disconnect(eq(owner), anyOrNull(), eq(SessionTerminationCause.NORMAL_DISCONNECT), anyOrNull())
    }

    @Test
    fun `clean termination prevents recovery of both inflight directions and subscriptions on duplicate close`() = withFixture {
        val current = client(clean = true)
        val owner = requireNotNull(current.sessionOwner)
        subscribe(current, 12)
        val outbound = message(7)
        io { owned.saveInflight(owner, InflightDirection.OUTBOUND, outbound) }
        current.addInflightMessage(outbound)
        io { owned.receiveInboundQos2(owner, 9, com.wind.taiyi.codec.JsonPublishMessage.from(message(9).message).copy(qosLevel = 2),
            com.wind.taiyi.common.PublicationExtensions.EMPTY) }
        assertEquals(listOf(7), io { owned.snapshot(owner).outbound.map { it.messageId } })

        processor.handleClientClose(current)
        processor.handleClientClose(current)

        val restored = io { store.restore(current.clientId) }
        assertFalse(restored.sessionPresent)
        assertTrue(restored.snapshot.subscriptions.isEmpty())
        assertTrue(restored.snapshot.outbound.isEmpty())
        assertTrue(restored.snapshot.receipts.isEmpty())
        mockitoVerify(owned, times(1)).disconnect(eq(owner), anyOrNull(), mockitoAny(), anyOrNull())
        assertEquals(0, manager.getActiveClientCount())
    }

    @Test
    fun `failed final save retains owner and snapshot across repeated failures before successful retry`() = withFixture {
        val current = client()
        val owner = requireNotNull(current.sessionOwner)
        val outbound = message(7)
        io { owned.saveInflight(owner, InflightDirection.OUTBOUND, outbound) }
        current.addInflightMessage(outbound)
        val failure = IllegalStateException("session store unavailable")
        doThrow(failure).whenever(owned).disconnect(mockitoAny(), anyOrNull(), mockitoAny(), anyOrNull())

        val first = runCatching { processor.handleClientClose(current) }
        val duplicate = runCatching { processor.handleClientClose(current) }
        assertTrue(generateSequence(first.exceptionOrNull()) { it.cause }.any { it === failure })
        assertTrue(generateSequence(duplicate.exceptionOrNull()) { it.cause }.any { it === failure })
        mockitoVerify(owned, times(2)).disconnect(eq(owner), anyOrNull(), mockitoAny(), anyOrNull())
        assertTrue(io { requireNotNull(owned.getClient(current.clientId)).isConnected })
        assertSame(current, manager.getClient(current.clientId))
        assertTrue(current.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isActive == true)
        assertEquals(listOf(7), current.getInflightMessages().map { it.messageId })

        doCallRealMethod().whenever(owned).disconnect(mockitoAny(), anyOrNull(), mockitoAny(), anyOrNull())
        processor.handleClientClose(current)
        assertTrue(io { owned.hasCompletedDisconnection(owner) })
        assertEquals(listOf(7), io { store.restore(current.clientId).snapshot.outbound.map { it.messageId } })
        assertEquals(0, manager.getActiveClientCount())
    }

    @Test
    fun `clean finalization failure preserves atomic state and permits the same owner retry`() = withFixture {
        val current = client(clean = true)
        val owner = requireNotNull(current.sessionOwner)
        subscribe(current, 12)
        val failure = IllegalStateException("session store unavailable")
        doThrow(failure).whenever(owned).disconnect(mockitoAny(), anyOrNull(), mockitoAny(), anyOrNull())

        assertTrue(generateSequence(runCatching { processor.handleClientClose(current) }.exceptionOrNull()) { it.cause }.any { it === failure })
        val unchanged = io { owned.snapshot(owner) }
        assertTrue(unchanged.online)
        assertEquals(listOf("sensor/#"), unchanged.subscriptions.map { it.topicFilter })
        assertSame(current, manager.getClient(current.clientId))

        doCallRealMethod().whenever(owned).disconnect(mockitoAny(), anyOrNull(), mockitoAny(), anyOrNull())
        processor.handleClientClose(current)
        assertTrue(io { owned.hasCompletedDisconnection(owner) })
        assertFalse(io { store.restore(current.clientId).sessionPresent })
        assertEquals(0, manager.getActiveClientCount())
    }

    @Test
    fun `replacement PREPARE waits for physical final flush and the old connection cannot remove it`() = withFixture {
        vertx.deployVerticle(SessionMaintainVerticle(manager, storage)).coAwait()
        val original = client()
        subscribe(original, 17)
        val outbound = message(7)
        io { owned.saveInflight(requireNotNull(original.sessionOwner), InflightDirection.OUTBOUND, outbound) }
        original.addInflightMessage(outbound)
        val saving = CompletableDeferred<Unit>()
        val releaseSave = CountDownLatch(1)
        doAnswer {
            saving.complete(Unit)
            check(releaseSave.await(10, TimeUnit.SECONDS))
            it.callRealMethod()
        }.whenever(owned).disconnect(mockitoAny(), anyOrNull(), mockitoAny(), anyOrNull())
        val terminating = scope.async { processor.handleClientClose(original) }
        try {
            withTimeout(5_000) { saving.await() }
            val loading = scope.async {
                val replacement = manager.createClientAfterTermination(endpoint(), vertx) { processor.handleClientClose(it) }
                clients.add(replacement)
                val restored = vertx.eventBus().request<Boolean>(EventBusAddress.MQTT_SESSION_PREPARE, replacement.clientId,
                    DeliveryOptions().setLocalOnly(true).setSendTimeout(10_000)
                        .addHeader("taiyi.connectionId", replacement.connectionId)).coAwait().body()
                replacement to restored
            }
            assertNull(withTimeoutOrNull(150) { loading.await() }, "PREPARE must not overtake a physical final flush")
            releaseSave.countDown()
            withTimeout(5_000) { terminating.await() }
            val (replacement, restored) = withTimeout(5_000) { loading.await() }
            assertTrue(restored)
            processor.handleClientClose(original)
            assertSame(replacement, manager.getClient(replacement.clientId))
            assertEquals(17, replacement.getSubscriptionId("sensor/#"))
            assertEquals(listOf(7), replacement.getInflightMessages().map { it.messageId })
        } finally {
            releaseSave.countDown()
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `same ID CONNECT waits for the active connection final flush before restoring its outbound snapshot`(timeoutWhileSaving: Boolean) = withFixture {
        vertx.deployVerticle(SessionMaintainVerticle(manager, storage)).coAwait()
        val accepted = Channel<MqttClient>(2)
        val config = Application.config.mqtt.copy(connectionTimeout = if (timeoutWhileSaving) 500 else 5_000)
        val create = ClientCreateHandler(vertx, AuthManager(storage), config, Application.subTreeManager) { current, event ->
            when (event) {
                is ClientEvent.Disconnect -> processor.handleDisconnect(current, event.reason)
                ClientEvent.Close -> processor.handleClientClose(current)
                else -> Unit
            }
        }
        val server = MqttServer.create(vertx, MqttServerOptions().setHost("127.0.0.1").setPort(0))
        server.endpointHandler { endpoint ->
            scope.launch {
                create.handle(ChainContext(null, ConnectMessage(endpoint))) {
                    val current = requireNotNull(manager.getClient(endpoint.clientIdentifier()))
                    clients.add(current)
                    accepted.send(current)
                }
            }
        }.listen().coAwait()
        fun peer() = io.vertx.mqtt.MqttClient.create(vertx, MqttClientOptions().setClientId("client").setCleanSession(false))
        peer().connect(server.actualPort(), "127.0.0.1").coAwait()
        val original = withTimeout(5_000) { accepted.receive() }
        subscribe(original, 17)
        val outbound = message(7)
        io { owned.saveInflight(requireNotNull(original.sessionOwner), InflightDirection.OUTBOUND, outbound) }
        original.addInflightMessage(outbound)
        val inbound = io { owned.receiveInboundQos2(requireNotNull(original.sessionOwner), 9,
            com.wind.taiyi.codec.JsonPublishMessage.from(message(9).message).copy(qosLevel = 2),
            com.wind.taiyi.common.PublicationExtensions.EMPTY) }
        val saving = CompletableDeferred<Unit>()
        val releaseSave = CountDownLatch(1)
        doAnswer {
            saving.complete(Unit)
            check(releaseSave.await(10, TimeUnit.SECONDS))
            it.callRealMethod()
        }.whenever(owned).disconnect(mockitoAny(), anyOrNull(), mockitoAny(), anyOrNull())
        try {
            val connecting = scope.async { runCatching { peer().connect(server.actualPort(), "127.0.0.1").coAwait() } }
            val flushStartedFirst = withTimeout(5_000) {
                select { saving.onAwait { true }; connecting.onAwait { false } }
            }
            assertTrue(flushStartedFirst, "Same-ID CONNECT must flush the old runtime before accepting its replacement")
            assertFalse(connecting.isCompleted, "CONNACK must wait until physical persistence finishes")
            assertSame(original, manager.getClient("client"))
            if (timeoutWhileSaving) {
                assertTrue(withTimeout(5_000) { connecting.await() }.isFailure)
                assertFalse(io { owned.hasCompletedDisconnection(requireNotNull(original.sessionOwner)) })
            }
            releaseSave.countDown()
            val connack = if (timeoutWhileSaving) {
                withTimeout(10_000) {
                    while (manager.getClient("client") === original) delay(10)
                    peer().connect(server.actualPort(), "127.0.0.1").coAwait()
                }
            } else withTimeout(5_000) { connecting.await() }.getOrThrow()
            assertTrue(connack.isSessionPresent)
            val replacement = withTimeout(5_000) { accepted.receive() }
            assertSame(replacement, manager.getClient("client"))
            assertEquals(17, replacement.getSubscriptionId("sensor/#"))
            assertEquals(listOf(7), replacement.getInflightMessages().map { it.messageId })
            val restoredReceipt = io { owned.getInboundQos2Receipt(requireNotNull(replacement.sessionOwner), 9) }
            assertEquals(inbound.exchangeId, restoredReceipt?.exchangeId)
            assertEquals(inbound.publication, restoredReceipt?.publication)
            assertFalse(original.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isActive ?: true)
        } finally {
            releaseSave.countDown()
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = [true, false])
    fun `TCP disconnect and abrupt close finalize once and settle the durable Will obligation`(graceful: Boolean) = withFixture {
        val accepted = CompletableDeferred<MqttClient>()
        val terminated = CompletableDeferred<Unit>()
        val server = MqttServer.create(vertx, MqttServerOptions().setHost("127.0.0.1").setPort(0))
        server.endpointHandler { endpoint ->
            scope.launch {
                try {
                    val current = manager.createClient(endpoint, vertx)
                    clients.add(current)
                    io { store.activate(current) }
                    current.setupClientHandlers()
                    current.startEventProcessor { client, event ->
                        try {
                            when (event) {
                                is ClientEvent.Disconnect -> processor.handleDisconnect(client, event.reason)
                                ClientEvent.Close -> processor.handleClientClose(client)
                                else -> Unit
                            }
                        } finally {
                            if (event is ClientEvent.Disconnect || event == ClientEvent.Close) terminated.complete(Unit)
                        }
                    }
                    endpoint.accept(false)
                    accepted.complete(current)
                } catch (failure: Throwable) {
                    accepted.completeExceptionally(failure)
                    throw failure
                }
            }
        }.listen().coAwait()
        val transport = vertx.createNetClient()
        try {
            val socket = transport.connect(server.actualPort(), "127.0.0.1").coAwait()
            val transportClosed = CompletableDeferred<Unit>()
            socket.closeHandler { transportClosed.complete(Unit) }
            val payload = Buffer.buffer().appendShort(6).appendString("client")
                .appendShort(14).appendString("lifecycle/will").appendShort(7).appendString("offline")
            val connect = Buffer.buffer().appendByte(0x10).appendByte((10 + payload.length()).toByte())
                .appendShort(4).appendString("MQTT").appendByte(4).appendByte(4).appendShort(30).appendBuffer(payload)
            socket.write(connect).coAwait()
            val current = withTimeout(5_000) { accepted.await() }
            val owner = requireNotNull(current.sessionOwner)
            val willId = io { requireNotNull(owned.snapshot(owner).willId) }
            if (graceful) socket.write(Buffer.buffer(byteArrayOf(0xE0.toByte(), 0))).coAwait()
            else socket.close().coAwait()

            withTimeout(5_000) { terminated.await(); transportClosed.await() }
            processor.handleClientClose(current)
            assertEquals(0, manager.getActiveClientCount())
            assertTrue(io { owned.hasCompletedDisconnection(owner) })
            val obligation = io { owned.getWill(owner, willId) }
            if (graceful) assertNull(obligation)
            else {
                assertEquals("lifecycle/will", requireNotNull(requireNotNull(obligation).spec).publication.topicName)
                assertEquals(SessionTerminationCause.CONNECTION_LOST, obligation.terminationCause)
                assertNotNull(obligation.publishAtMillis)
            }
            mockitoVerify(owned, times(1)).disconnect(eq(owner), anyOrNull(), mockitoAny(), anyOrNull())
        } finally {
            transport.close().coAwait()
        }
    }

    @Test
    fun `an event processor cancellation still flushes and releases its connection without a takeover`() = withFixture {
        val accepted = CompletableDeferred<MqttClient>()
        val processingFailed = CompletableDeferred<Unit>()
        val terminated = CompletableDeferred<Unit>()
        val server = MqttServer.create(vertx, MqttServerOptions().setHost("127.0.0.1").setPort(0))
        server.endpointHandler { endpoint ->
            scope.launch {
                val current = manager.createClient(endpoint, vertx)
                clients.add(current)
                io { store.activate(current) }
                current.setupClientHandlers()
                current.startEventProcessor { client, event ->
                    when (event) {
                        is ClientEvent.Publish -> { processingFailed.complete(Unit); throw CancellationException("Publish processing cancelled") }
                        ClientEvent.Close -> { processor.handleClientClose(client); terminated.complete(Unit) }
                        else -> Unit
                    }
                }
                endpoint.accept(false)
                accepted.complete(current)
            }
        }.listen().coAwait()
        val peer = io.vertx.mqtt.MqttClient.create(vertx, MqttClientOptions().setClientId("client").setCleanSession(false))
        peer.connect(server.actualPort(), "127.0.0.1").coAwait()
        val original = withTimeout(5_000) { accepted.await() }
        val outbound = message(7)
        io { owned.saveInflight(requireNotNull(original.sessionOwner), InflightDirection.OUTBOUND, outbound) }
        original.addInflightMessage(outbound)
        peer.publish("sensor/fault", Buffer.buffer("payload"), MqttQoS.AT_MOST_ONCE, false, false).coAwait()
        withTimeout(5_000) { processingFailed.await() }
        runCatching { peer.disconnect().coAwait() }

        assertNotNull(withTimeoutOrNull(5_000) { terminated.await() }, "A dead actor must not strand its connection until another CONNECT")
        assertEquals(0, manager.getActiveClientCount())
        assertFalse(original.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isActive ?: true)
        assertEquals(listOf(7), io { store.restore("client").snapshot.outbound.map { it.messageId } })
    }

    private fun withFixture(test: suspend Fixture.() -> Unit) = runBlocking {
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousManager = runCatching { Application.clientManager }.getOrNull()
        val previousHandlers = runCatching { Application.handlerRegistry }.getOrNull()
        val previousTree = runCatching { Application.subTreeManager }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousMetrics = Application.metricsCollector
        val previousCluster = Application.isCluster
        val previousSharding = Application.isSharding
        Application.config = TaiyiConfig.fromJson(JsonObject())
        Application.handlerRegistry = HandlerRegistry()
        Application.nodeId = "client-termination-test"
        Application.isCluster = false
        Application.isSharding = false
        Application.metricsCollector = null
        val store = runInterruptible(Dispatchers.IO) { OwnedSessionTestStore(Application.nodeId, workDirectory) }
        var fixture: Fixture? = null
        var vertx: Vertx? = null
        var testFailure: Throwable? = null
        try {
            val runtime = Vertx.vertx().also { vertx = it }
            val current = Fixture(store, runtime).also { fixture = it }
            Application.clientManager = current.manager
            current.test()
        } catch (failure: Throwable) {
            testFailure = failure
            throw failure
        } finally {
            withContext(NonCancellable) {
                val failures = mutableListOf<Throwable>()
                fixture?.let { current ->
                    current.clients.forEach { client ->
                        runCatching { client.cancelScope() }.onFailure { failures.add(it) }
                    }
                    runCatching { current.processor.clear().coAwait() }.onFailure { failures.add(it) }
                    runCatching { current.scope.coroutineContext.job.cancelAndJoin() }.onFailure { failures.add(it) }
                }
                runCatching { vertx?.close()?.coAwait() }.onFailure { failures.add(it) }
                fixture?.clients?.forEach { client ->
                    runCatching {
                        if (isMockKMock(client.endpoint)) clearMocks(client.endpoint)
                    }.onFailure { failures.add(it) }
                }
                runCatching { runInterruptible(Dispatchers.IO) { store.close() } }.onFailure { failures.add(it) }
                runCatching {
                    previousConfig?.let { Application.config = it }
                    previousManager?.let { Application.clientManager = it }
                    previousHandlers?.let { Application.handlerRegistry = it }
                    previousTree?.let { Application.subTreeManager = it }
                    previousNode?.let { Application.nodeId = it }
                    Application.metricsCollector = previousMetrics
                    Application.isCluster = previousCluster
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

    private class Fixture(val store: OwnedSessionTestStore, val vertx: Vertx) {
        val scope = CoroutineScope(SupervisorJob() + vertx.dispatcher())
        val manager = ClientManager(Application.config.mqtt)
        val storage = store.storage
        val owned = store.owned
        val clients = CopyOnWriteArrayList<MqttClient>()
        val processor: MqttMessageProcessor

        init {
            Application.subTreeManager = SubscriptionTreeManager(storage)
            processor = MqttMessageProcessor(vertx, manager, AuthManager(storage), storage, Application.config.mqtt, scope)
        }

        suspend fun <T> io(action: () -> T): T = runInterruptible(Dispatchers.IO) { action() }

        fun endpoint(clean: Boolean = false, will: MqttWill? = null): MqttEndpoint = mockk<MqttEndpoint>(relaxed = true).also {
            every { it.clientIdentifier() } returns "client"
            every { it.protocolVersion() } returns 4
            every { it.isCleanSession } returns clean
            every { it.connectProperties() } returns MqttProperties()
            every { it.will() } returns will
        }

        suspend fun client(clean: Boolean = false, will: MqttWill? = null): MqttClient {
            val endpoint = endpoint(clean, will)
            return manager.createClient(endpoint, vertx).also { current ->
                clients.add(current)
                every { endpoint.close() } answers { current.markTransportClosed() }
                io { store.activate(current) }
            }
        }

        suspend fun subscribe(client: MqttClient, identifier: Int) {
            val owner = requireNotNull(client.sessionOwner)
            val record = SubscriptionRecord("${client.clientId}:sensor/#", client.clientId, "sensor/#", 1,
                owner.nodeId, "sensor", subscriptionIdentifier = identifier)
            io { owned.subscribe(owner, listOf(record)) }
            client.addSubscription(record.to())
            client.addSubscriptionId(record.topicFilter, identifier)
            Application.subTreeManager.subscribe(owner, record.topicFilter)
        }
    }

    private companion object {
        fun will() = MqttWill(true, "lifecycle/will", Buffer.buffer("offline"), 0, false, MqttProperties())
        fun message(id: Int) = InflightMessage(id,
            io.vertx.mqtt.messages.MqttPublishMessage.create(id, MqttQoS.AT_LEAST_ONCE, false, false,
                "sensor/value", Buffer.buffer("payload"), MqttProperties()),
            MqttQoS.AT_LEAST_ONCE, "sensor/value", status = InflightStatus.WAITING_FOR_PUBACK)
    }
}
