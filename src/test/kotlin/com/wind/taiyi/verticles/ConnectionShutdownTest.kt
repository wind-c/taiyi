package com.wind.taiyi.verticles

import com.wind.taiyi.Application
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.HandlerPosition
import com.wind.taiyi.chain.MessageType
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.InflightStatus
import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.InflightDirection
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.support.OwnedSessionTestStore
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import com.wind.taiyi.verticles.transport.ConnectionVerticle
import com.wind.taiyi.verticles.transport.handler.connect.ConnectMessage
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.netty.handler.codec.mqtt.MqttSubscriptionOption
import io.vertx.core.Vertx
import io.vertx.core.Context
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.WebSocketConnectOptions
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import io.vertx.mqtt.MqttClientOptions
import io.vertx.mqtt.impl.MqttTopicSubscriptionImpl
import io.vertx.mqtt.messages.MqttPublishMessage
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.job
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
import org.junit.jupiter.params.provider.CsvSource
import org.mockito.kotlin.any
import org.mockito.kotlin.anyOrNull
import org.mockito.kotlin.argThat
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.doCallRealMethod
import org.mockito.kotlin.doThrow
import org.mockito.kotlin.eq
import org.mockito.kotlin.whenever
import java.net.ServerSocket
import java.nio.file.Path
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

class ConnectionShutdownTest {
    @TempDir
    lateinit var workDirectory: Path

    @Test
    fun `undeploy also drains a client whose handshake completes after stopping began`() = withBroker {
        val authEntered = CompletableDeferred<Unit>()
        val releaseAuth = CompletableDeferred<Unit>()
        val handshakeFinished = CompletableDeferred<Unit>()
        Application.handlerRegistry.register(MessageType.CONNECT, TestConnectHandler { context, next ->
            if (context.message.endpoint.clientIdentifier() == "late-finisher") {
                authEntered.complete(Unit)
                releaseAuth.await()
            }
            next()
        }, HandlerPosition.FIRST)
        Application.handlerRegistry.register(MessageType.CONNECT, TestConnectHandler { context, next ->
            next()
            if (context.message.endpoint.clientIdentifier() == "late-finisher") handshakeFinished.complete(Unit)
        }, HandlerPosition.LAST)
        val managementEntered = CompletableDeferred<Unit>()
        val lateFinalizationEntered = CompletableDeferred<Unit>()
        val releaseManagement = CountDownLatch(1)
        val releaseLateFinalization = CountDownLatch(1)
        doAnswer { invocation ->
            val owner = invocation.getArgument<SessionOwner>(0)
            if (owner.clientId == "management-hold") {
                managementEntered.complete(Unit)
                check(releaseManagement.await(10, TimeUnit.SECONDS))
            } else if (owner.clientId == "late-finisher") {
                lateFinalizationEntered.complete(Unit)
                check(releaseLateFinalization.await(10, TimeUnit.SECONDS))
            }
            invocation.callRealMethod()
        }.whenever(owned).disconnect(any(), anyOrNull(), any(), anyOrNull())
        val deployment = deployConnection()
        val original = connect("management-hold")
        val connecting = scope.async { connect("late-finisher") }
        var stopping: kotlinx.coroutines.Deferred<Unit>? = null
        try {
            withTimeout(5_000) { authEntered.await() }
            val kicking = vertx.eventBus().request<Boolean>(
                com.wind.taiyi.common.EventBusAddress.clientKickAddr(Application.nodeId), original.clientId,
                com.wind.taiyi.common.SessionOwnerHeaders.options(requireNotNull(original.sessionOwner), 15_000)
            )
            withTimeout(5_000) { managementEntered.await() }
            val draining = scope.async {
                vertx.undeploy(deployment).coAwait()
                Unit
            }
            stopping = draining
            // Public NO_HANDLERS proves stop has passed its first snapshot and removed the
            // management endpoint; the entered termination still holds its drain open.
            withTimeout(5_000) {
                while (true) {
                    val failure = runCatching {
                        vertx.eventBus().request<JsonObject>(
                            com.wind.taiyi.common.EventBusAddress.clientStatusAddr(Application.nodeId), original.clientId,
                            io.vertx.core.eventbus.DeliveryOptions().setSendTimeout(200)
                        ).coAwait()
                    }.exceptionOrNull()
                    if (failure is io.vertx.core.eventbus.ReplyException &&
                        failure.failureType() == io.vertx.core.eventbus.ReplyFailure.NO_HANDLERS) break
                    delay(10)
                }
            }
            releaseAuth.complete(Unit)
            val late = withTimeout(5_000) { connecting.await() }
            withTimeout(5_000) { handshakeFinished.await() }
            releaseManagement.countDown()
            withTimeout(5_000) { lateFinalizationEntered.await() }

            assertNull(withTimeoutOrNull(150) { draining.await(); true },
                "The late accepted runtime's physical finalization must finish before undeploy returns")
            assertTrue(late.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isCompleted != true)
            releaseLateFinalization.countDown()
            withTimeout(5_000) { draining.await() }
            runCatching { kicking.coAwait() }
            assertTrue(late.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isCompleted == true)
        } finally {
            releaseAuth.complete(Unit)
            releaseManagement.countDown()
            releaseLateFinalization.countDown()
            stopping?.let { runCatching { withTimeout(5_000) { it.await() } } }
        }
    }

    @ParameterizedTest
    @CsvSource("subscribe,false", "subscribe,true", "unsubscribe,false", "unsubscribe,true")
    fun `disconnect and undeploy persist subscription identifiers only after physical mutations finish`(
        operation: String, undeploy: Boolean
    ) = withBroker {
        val id = "mutation-snapshot"
        val prepared = observeConnectCompletion(id)
        val deployment = deployConnection()
        val filter = "snapshot/#"
        val netClient = vertx.createNetClient()
        val release = CountDownLatch(1)
        try {
            val socket = netClient.connect(tcpPort, "127.0.0.1").coAwait()
            val accepted = CompletableDeferred<Unit>()
            socket.handler { accepted.complete(Unit) }
            socket.write(connectPacket(id, 5)).coAwait()
            withTimeout(5_000) { accepted.await() }
            withTimeout(5_000) { prepared.await() }
            val original = requireNotNull(manager.getClient(id))
            val owner = requireNotNull(original.sessionOwner)
            if (operation == "unsubscribe") {
                val subscription = MqttTopicSubscriptionImpl(filter,
                    MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_LEAST_ONCE))
                runInterruptible(Dispatchers.IO) {
                    owned.subscribe(owner, listOf(SubscriptionRecord.from(id, subscription).copy(
                        sessionOwner = owner, subscriptionIdentifier = 7)))
                }
                original.addSubscription(subscription)
                original.addSubscriptionId(filter, 7)
                Application.subTreeManager.subscribe(owner, filter)
            }
            val entered = CompletableDeferred<Unit>()
            val finalSaved = CompletableDeferred<Unit>()
            fun holdMutation() {
                entered.complete(Unit)
                check(release.await(10, TimeUnit.SECONDS))
            }
            doAnswer { holdMutation(); it.callRealMethod() }.whenever(owned).subscribe(eq(owner), any())
            doAnswer { holdMutation(); it.callRealMethod() }.whenever(owned).unsubscribe(eq(owner), eq(filter))
            doAnswer {
                it.callRealMethod()
                finalSaved.complete(Unit)
                Unit
            }.whenever(owned).disconnect(eq(owner), anyOrNull(), any(), anyOrNull())
            val subscribe = operation == "subscribe"
            val payload = Buffer.buffer().appendShort(9)
                .apply { if (subscribe) appendByte(2).appendByte(0x0b).appendByte(7) else appendByte(0) }
                .appendShort(filter.length.toShort()).appendString(filter)
                .apply { if (subscribe) appendByte(1) }
            socket.write(Buffer.buffer().appendByte(if (subscribe) 0x82.toByte() else 0xa2.toByte())
                .appendByte(payload.length().toByte()).appendBuffer(payload)).coAwait()
            withTimeout(5_000) { entered.await() }
            val stopping = scope.async {
                if (undeploy) vertx.undeploy(deployment).coAwait()
                else socket.close().coAwait()
                original.clientScope.coroutineContext[kotlinx.coroutines.Job]?.join()
            }

            assertNull(withTimeoutOrNull(150) { stopping.await(); true })
            assertFalse(finalSaved.isCompleted, "The final snapshot must not overtake an entered mutation")
            release.countDown()
            withTimeout(5_000) { stopping.await(); finalSaved.await() }
            assertNull(manager.getClient(id))
            val restored = restore(id)
            assertEquals(if (subscribe) listOf(filter) else emptyList<String>(),
                restored.snapshot.subscriptions.map { it.topicFilter })
            assertEquals(if (subscribe) 7 else null,
                restored.snapshot.subscriptions.singleOrNull()?.subscriptionIdentifier)
        } finally {
            release.countDown()
            netClient.close().coAwait()
        }
    }

    @Test
    fun `deployment awaits subscription recovery on a worker before opening listeners`() = withBroker {
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val worker = AtomicBoolean(false)
        doAnswer {
            worker.set(Context.isOnWorkerThread())
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            it.callRealMethod()
        }.whenever(owned).currentSubscriptions(anyOrNull(), anyOrNull(), anyOrNull(), any())
        val deploying = scope.async { deployConnection() }
        try {
            withTimeout(5_000) { entered.await() }
            assertTrue(worker.get(), "Recovery must not block a MQTT event loop")
            assertFalse(deploying.isCompleted, "Deployment cannot become ready before recovery finishes")
            val probe = vertx.createNetClient()
            try {
                assertTrue(runCatching { probe.connect(tcpPort, "127.0.0.1").coAwait() }.isFailure,
                    "The listener must remain closed during recovery")
            } finally {
                probe.close().coAwait()
            }
            release.countDown()
            withTimeout(5_000) { deploying.await() }
            assertEquals(0, connackCode("after-tree-ready", 4))
        } finally {
            release.countDown()
            runCatching { withTimeout(5_000) { deploying.await() } }
        }
    }

    @Test
    fun `subscription recovery failure fails deployment and allows a later retry`() = withBroker {
        doThrow(IllegalStateException("recovery unavailable")).whenever(owned)
            .currentSubscriptions(anyOrNull(), anyOrNull(), anyOrNull(), any())

        val failed = runCatching { withTimeout(5_000) { deployConnection() } }

        assertTrue(failed.isFailure, "A failed recovery must not leave a successful MQTT deployment")
        doCallRealMethod().whenever(owned).currentSubscriptions(anyOrNull(), anyOrNull(), anyOrNull(), any())
        deployConnection()
        assertEquals(0, connackCode("after-recovery-retry", 4))
    }

    @Test
    fun `a second MQTT deployment reuses the recovered tree without resurrecting removed subscriptions`() = withBroker {
        val firstRead = CompletableDeferred<Unit>()
        val secondRead = CompletableDeferred<Unit>()
        val seeded = restore("restored-client")
        runInterruptible(Dispatchers.IO) {
            owned.subscribe(seeded.owner, listOf(SubscriptionRecord(
                "restored-client:restored/#", "restored-client", "restored/#", 1,
                seeded.owner.nodeId, "", sessionOwner = seeded.owner)))
        }
        var reads = 0
        doAnswer {
            reads++
            if (reads == 1) firstRead.complete(Unit) else secondRead.complete(Unit)
            it.callRealMethod()
        }.whenever(owned).currentSubscriptions(anyOrNull(), anyOrNull(), anyOrNull(), any())
        deployConnection()
        withTimeout(5_000) {
            firstRead.await()
            while (Application.subTreeManager.findMatches("restored/value").isEmpty()) delay(10)
        }
        Application.subTreeManager.unsubscribe(seeded.owner, "restored/#")

        deployConnection()

        assertNull(withTimeoutOrNull(150) { secondRead.await(); true },
            "A shared tree must be initialized once before the first listener")
        assertTrue(Application.subTreeManager.findMatches("restored/value").isEmpty())
        assertEquals(1, reads)
    }

    @Test
    fun `failed online persistence closes its runtime and returns the connection quota`() = withBroker(maxConnections = 1) {
        val attempted = CompletableDeferred<MqttClient>()
        doAnswer {
            attempted.complete(requireNotNull(manager.getClient("failed-online")))
            throw IllegalStateException("online metadata unavailable")
        }.whenever(owned).updateClient(argThat { clientId == "failed-online" }, any())
        deployConnection()
        val netClient = vertx.createNetClient()
        try {
            val socket = netClient.connect(tcpPort, "127.0.0.1").coAwait()
            val closed = CompletableDeferred<Unit>()
            socket.closeHandler { closed.complete(Unit) }
            socket.write(connectPacket("failed-online", 4)).coAwait()
            val original = withTimeout(5_000) { attempted.await() }

            assertNotNull(withTimeoutOrNull(500) {
                closed.await()
                original.clientScope.coroutineContext[kotlinx.coroutines.Job]?.join()
                true
            }, "A failed online write must close the accepted runtime and finish its cleanup")
            assertNull(manager.getClient("failed-online"))
            assertEquals(0, connackCode("after-online-failure", 4))
        } finally {
            netClient.close().coAwait()
        }
    }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `rejected authentication flushes CONNACK and returns its connection slot`(protocol: Int) = withBroker(maxConnections = 1) {
        deployConnection()

        assertEquals(if (protocol == 5) 0x85 else 2, connackCode("invalid/id", protocol))
        withTimeout(5_000) {
            while (connackCode("after-rejection", protocol) != 0) delay(10)
        }
    }

    @Test
    fun `failed handler before client creation closes its transport and returns its slot`() = withBroker(maxConnections = 1) {
        Application.handlerRegistry.register(MessageType.CONNECT, TestConnectHandler { context, next ->
            if (context.message.endpoint.clientIdentifier() == "failed-handshake") error("handshake failed")
            next()
        }, HandlerPosition.FIRST)
        deployConnection()

        assertTrue(runCatching { connackCode("failed-handshake", 4) }.isFailure,
            "A failed handler must close the endpoint rather than orphan an unadmitted transport")
        withTimeout(5_000) {
            while (connackCode("after-handler-failure", 4) != 0) delay(10)
        }
    }

    @Test
    fun `transport close cancels authentication before client creation and returns its slot`() = withBroker(maxConnections = 1) {
        val entered = CompletableDeferred<Unit>()
        val cancelled = CompletableDeferred<Unit>()
        Application.handlerRegistry.register(MessageType.CONNECT, TestConnectHandler { context, next ->
            if (context.message.endpoint.clientIdentifier() == "waiting-auth") {
                entered.complete(Unit)
                try {
                    awaitCancellation()
                } finally {
                    cancelled.complete(Unit)
                }
            }
            next()
        }, HandlerPosition.FIRST)
        deployConnection()
        val netClient = vertx.createNetClient()
        try {
            val socket = netClient.connect(tcpPort, "127.0.0.1").coAwait()
            socket.write(connectPacket("waiting-auth", 4)).coAwait()
            withTimeout(5_000) { entered.await() }
            assertEquals(3, connackCode("while-authenticating", 4))
            socket.close().coAwait()
            withTimeout(5_000) { cancelled.await() }
            withTimeout(5_000) {
                while (connackCode("after-auth-close", 4) != 0) delay(10)
            }
        } finally {
            netClient.close().coAwait()
        }
    }

    @Test
    fun `handshake deadline closes a stalled preclient handler and returns its slot`() = withBroker(maxConnections = 1) {
        val entered = CompletableDeferred<Unit>()
        val cancelled = CompletableDeferred<Unit>()
        Application.handlerRegistry.register(MessageType.CONNECT, TestConnectHandler { context, next ->
            if (context.message.endpoint.clientIdentifier() == "stalled-handshake") {
                entered.complete(Unit)
                try {
                    awaitCancellation()
                } finally {
                    cancelled.complete(Unit)
                }
            }
            next()
        }, HandlerPosition.FIRST)
        deployConnection(connectionTimeout = 500)
        val netClient = vertx.createNetClient()
        try {
            val socket = netClient.connect(tcpPort, "127.0.0.1").coAwait()
            val closed = CompletableDeferred<Unit>()
            socket.closeHandler { closed.complete(Unit) }
            socket.write(connectPacket("stalled-handshake", 4)).coAwait()

            withTimeout(5_000) {
                entered.await()
                cancelled.await()
                closed.await()
            }
            assertNull(manager.getClient("stalled-handshake"))
            assertEquals(0, connackCode("after-handshake-timeout", 4))
        } finally {
            netClient.close().coAwait()
        }
    }

    @Test
    fun `configured preCONNECT idle timeout closes a silent TCP peer`() = withBroker(maxConnections = 1) {
        deployConnection(connectionTimeout = 500)
        val netClient = vertx.createNetClient()
        try {
            val socket = netClient.connect(tcpPort, "127.0.0.1").coAwait()
            val closed = CompletableDeferred<Unit>()
            socket.closeHandler { closed.complete(Unit) }

            withTimeout(5_000) { closed.await() }
            assertEquals(0, manager.getActiveClientCount())
            assertEquals(0, connackCode("after-idle-timeout", 4))
        } finally {
            netClient.close().coAwait()
        }
    }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `connection quota is shared across deployments TCP and WebSocket without replacing the admitted owner`(protocol: Int) = withBroker(maxConnections = 1) {
        deployConnection()
        val original = connect("admitted")
        deployConnection()
        val unavailable = if (protocol == 5) 0x88 else 3

        assertEquals(unavailable, connackCode("excess-tcp", protocol))
        assertEquals(unavailable, connackCode("excess-ws", protocol, websocket = true))
        assertEquals(unavailable, connackCode("admitted", protocol))
        assertSame(original, manager.getClient("admitted"))
        assertTrue(peer("admitted").isConnected)
        assertEquals(1, manager.getActiveClientCount())
        assertNull(manager.getClient("excess-tcp"))
        assertNull(manager.getClient("excess-ws"))
    }

    @Test
    fun `cancelled pending preparation retains quota until its physical storage work finishes`() = withBroker(maxConnections = 1) {
        deployConnection()
        val loading = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        doAnswer {
            loading.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            it.callRealMethod()
        }.whenever(owned).beginConnect(argThat { clientId == "pending-limit" })
        val netClient = vertx.createNetClient()
        val socket = netClient.connect(tcpPort, "127.0.0.1").coAwait()
        try {
            socket.write(connectPacket("pending-limit", 4)).coAwait()
            withTimeout(5_000) { loading.await() }
            assertEquals(3, connackCode("while-loading", 4))
            socket.close().coAwait()
            assertNotNull(manager.getClient("pending-limit"))
            assertEquals(3, connackCode("after-socket-close", 4),
                "Closing a pending transport must not release the physical preparation's admission")
            release.countDown()
            withTimeout(5_000) {
                while (connackCode("recovered-load", 4) != 0) delay(10)
            }
        } finally {
            release.countDown()
            netClient.close().coAwait()
        }
    }

    @Test
    fun `disconnect storm keeps quota until final saves finish then admits new connections`() = withBroker(maxConnections = 1) {
        val prepared = observeConnectCompletion("closing-limit")
        deployConnection()
        val original = connect("closing-limit")
        withTimeout(5_000) { prepared.await() }
        val saving = CompletableDeferred<Unit>()
        val finalSaveCompleted = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val owner = requireNotNull(original.sessionOwner)
        doAnswer {
            saving.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            it.callRealMethod()
            finalSaveCompleted.complete(Unit)
            Unit
        }.whenever(owned).disconnect(eq(owner), anyOrNull(), any(), anyOrNull())
        try {
            peer("closing-limit").disconnect().coAwait()
            withTimeout(5_000) { saving.await() }
            repeat(8) { attempt ->
                assertEquals(3, connackCode("storm-$attempt", 4),
                    "A closing owner must retain its slot while its snapshot waits for storage")
            }
            assertSame(original, manager.getClient("closing-limit"))
            assertFalse(finalSaveCompleted.isCompleted)
            release.countDown()
            withTimeout(5_000) { original.clientScope.coroutineContext[kotlinx.coroutines.Job]?.join() }
            withTimeout(5_000) {
                while (connackCode("after-final-save", 4) != 0) delay(10)
            }
            assertTrue(runInterruptible(Dispatchers.IO) { owned.hasCompletedDisconnection(owner) })
            assertTrue(finalSaveCompleted.isCompleted)
        } finally {
            release.countDown()
        }
    }

    @Test
    fun `failed WebSocket bind releases the started TCP server and its coroutine owner`() = withBroker {
        val occupied = vertx.createNetServer().connectHandler { it.close() }.listen(0, "127.0.0.1").coAwait()
        val rebuilt = CompletableDeferred<Unit>()
        doAnswer {
            rebuilt.complete(Unit)
            it.callRealMethod()
        }.whenever(owned).currentSubscriptions(anyOrNull(), anyOrNull(), anyOrNull(), any())
        try {
            val result = runCatching { deployConnection(occupied.actualPort()) }
            assertTrue(result.isFailure)
            withTimeout(5_000) { rebuilt.await() }
            assertNotNull(withTimeoutOrNull(500) {
                lastConnection.coroutineContext[kotlinx.coroutines.Job]?.join()
                true
            }, "A failed deployment must release the owner of its started background work")
            val rebound = vertx.createNetServer().connectHandler { it.close() }.listen(tcpPort, "127.0.0.1").coAwait()
            rebound.close().coAwait()
        } finally {
            lastConnection.coroutineContext[kotlinx.coroutines.Job]?.cancel()
            occupied.close().coAwait()
        }
    }

    @Test
    fun `undeploy waits for its persistent connections final physical save and scope completion`() = withBroker {
        val prepared = observeConnectCompletion("persistent")
        val deployment = deployConnection()
        val original = connect("persistent")
        withTimeout(5_000) { prepared.await() }
        val outbound = message(7)
        runInterruptible(Dispatchers.IO) {
            owned.saveInflight(requireNotNull(original.sessionOwner), InflightDirection.OUTBOUND, outbound)
        }
        original.addInflightMessage(outbound)
        val saving = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        doAnswer {
            saving.complete(Unit)
            check(release.await(5, TimeUnit.SECONDS))
            it.callRealMethod()
            Unit
        }.whenever(owned).disconnect(eq(requireNotNull(original.sessionOwner)), anyOrNull(), any(), anyOrNull())
        try {
            val stopping = scope.async { vertx.undeploy(deployment).coAwait() }
            val flushStartedFirst = withTimeout(5_000) {
                select {
                    saving.onAwait { true }
                    stopping.onAwait { false }
                }
            }
            assertTrue(flushStartedFirst, "Undeploy must persist a session before discarding its runtime")
            assertFalse(stopping.isCompleted, "Undeploy must wait until the physical save finishes")
            release.countDown()
            withTimeout(5_000) { stopping.await() }
            assertEquals(0, manager.getActiveClientCount())
            assertTrue(original.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isCompleted == true)
            val restored = restore("persistent")
            assertTrue(restored.sessionPresent)
            assertEquals(listOf(7), restored.snapshot.outbound.map { it.messageId })
        } finally {
            release.countDown()
        }
    }

    @Test
    fun `undeploy drains only its own clients while another deployment stays connected`() = withBroker {
        val firstDeployment = deployConnection()
        val first = connect("first")
        val secondDeployment = deployConnection()
        val second = connect("second")

        vertx.undeploy(firstDeployment).coAwait()

        assertNull(manager.getClient("first"))
        assertTrue(first.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isCompleted == true)
        assertSame(second, manager.getClient("second"))
        assertTrue(peer("second").isConnected)
        assertTrue(runInterruptible(Dispatchers.IO) {
            owned.hasCompletedDisconnection(requireNotNull(first.sessionOwner))
        })
        vertx.undeploy(secondDeployment).coAwait()
        assertEquals(0, manager.getActiveClientCount())
        assertTrue(second.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isCompleted == true)
    }

    @Test
    fun `failed final save retains its sealed owner while healthy connections drain and allows retry`() = withBroker {
        val brokenPrepared = observeConnectCompletion("broken")
        val healthyPrepared = observeConnectCompletion("healthy")
        val deployment = deployConnection()
        val broken = connect("broken")
        val healthy = connect("healthy")
        withTimeout(5_000) { brokenPrepared.await(); healthyPrepared.await() }
        val outbound = message(7)
        runInterruptible(Dispatchers.IO) {
            owned.saveInflight(requireNotNull(healthy.sessionOwner), InflightDirection.OUTBOUND, outbound)
        }
        healthy.addInflightMessage(outbound)
        val owner = requireNotNull(broken.sessionOwner)
        doThrow(IllegalStateException("session store unavailable")).whenever(owned)
            .disconnect(eq(owner), anyOrNull(), any(), anyOrNull())

        val result = runCatching { vertx.undeploy(deployment).coAwait() }

        assertTrue(result.isFailure, "Failed persistence must fail the public undeploy result")
        assertEquals(1, manager.getActiveClientCount())
        assertSame(broken, manager.getClient("broken"))
        assertTrue(broken.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isCompleted != true)
        assertTrue(healthy.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isCompleted == true)
        assertEquals(listOf(7), restore("healthy").snapshot.outbound.map { it.messageId })
        assertFalse(runInterruptible(Dispatchers.IO) { owned.hasCompletedDisconnection(owner) })

        doCallRealMethod().whenever(owned).disconnect(eq(owner), anyOrNull(), any(), anyOrNull())
        withTimeout(5_000) { broken.terminateAndJoin() }
        assertNull(manager.getClient("broken"))
        assertEquals(0, manager.getActiveClientCount())
        assertTrue(broken.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isCompleted == true)
        assertTrue(runInterruptible(Dispatchers.IO) { owned.hasCompletedDisconnection(owner) })
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `an entered online write finishes before disconnect or undeploy persists the final offline state`(undeploy: Boolean) = withBroker {
        val writing = CompletableDeferred<Unit>()
        val written = CompletableDeferred<Unit>()
        val offline = CompletableDeferred<Unit>()
        val connectJob = CompletableDeferred<kotlinx.coroutines.Job>()
        val postConnectExecuted = AtomicBoolean(false)
        Application.handlerRegistry.register(MessageType.CONNECT, TestConnectHandler { context, next ->
            if (context.message.endpoint.clientIdentifier() == "online-write") {
                connectJob.complete(currentCoroutineContext().job)
            }
            next()
        }, HandlerPosition.FIRST)
        Application.handlerRegistry.register(MessageType.CONNECT, TestConnectHandler { context, next ->
            if (context.message.endpoint.clientIdentifier() == "online-write") postConnectExecuted.set(true)
            next()
        }, HandlerPosition.LAST)
        val release = CountDownLatch(1)
        doAnswer {
            writing.complete(Unit)
            check(release.await(5, TimeUnit.SECONDS))
            it.callRealMethod()
            written.complete(Unit)
            Unit
        }.whenever(owned).updateClient(any(), any())
        doAnswer {
            it.callRealMethod()
            offline.complete(Unit)
            Unit
        }.whenever(owned).disconnect(any(), anyOrNull(), any(), anyOrNull())
        val deployment = deployConnection()
        val original = connect("online-write")
        try {
            withTimeout(5_000) { writing.await() }
            val stopping = if (undeploy) scope.async { vertx.undeploy(deployment).coAwait() }
            else {
                peer("online-write").disconnect().coAwait()
                null
            }
            assertNull(withTimeoutOrNull(150) { offline.await(); true }, "Offline cannot overtake an entered online write")
            stopping?.let { assertFalse(it.isCompleted, "Undeploy must wait for its accepted CONNECT write") }
            if (undeploy) {
                withTimeout(5_000) {
                    val handshake = connectJob.await()
                    while (handshake.isActive) delay(10)
                }
            }
            release.countDown()
            withTimeout(5_000) {
                written.await()
                offline.await()
                original.clientScope.coroutineContext[kotlinx.coroutines.Job]?.join()
            }
            assertEquals(false, runInterruptible(Dispatchers.IO) { owned.getClient("online-write") }?.isConnected,
                "No online write may resurrect a closed connection")
            if (stopping != null) {
                withTimeout(5_000) { stopping.await() }
                assertFalse(postConnectExecuted.get(),
                    "A cancelled CONNECT must finish its physical write without entering later handlers")
            }
            else vertx.undeploy(deployment).coAwait()
        } finally {
            release.countDown()
        }
    }

    @Test
    fun `undeploy waits for a cancelled preparation and rejects new handshakes during the drain`() = withBroker {
        val deployment = deployConnection()
        val loading = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        doAnswer {
            loading.complete(Unit)
            check(release.await(5, TimeUnit.SECONDS))
            it.callRealMethod()
        }.whenever(owned).beginConnect(argThat { clientId == "pending" })
        val connecting = scope.async { runCatching { connect("pending") } }
        try {
            withTimeout(5_000) { loading.await() }
            val pending = requireNotNull(manager.getClient("pending"))
            val stopping = scope.async { vertx.undeploy(deployment).coAwait() }
            assertNull(withTimeoutOrNull(150) { stopping.await(); true }, "The cancelled request still owns physical preparation work")
            val late = runCatching { withTimeout(2_000) { connect("late") } }
            assertTrue(late.isFailure, "No new CONNECT may enter a stopping deployment")
            assertNull(manager.getClient("late"))
            release.countDown()
            withTimeout(5_000) { stopping.await() }
            assertTrue(withTimeout(5_000) { connecting.await() }.isFailure)
            assertTrue(pending.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isCompleted == true)
            assertEquals(0, manager.getActiveClientCount())
        } finally {
            release.countDown()
        }
    }

    private fun withBroker(maxConnections: Int = 1_000_000, test: suspend Broker.() -> Unit) = runBlocking {
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousManager = runCatching { Application.clientManager }.getOrNull()
        val previousTree = runCatching { Application.subTreeManager }.getOrNull()
        val previousHandlers = runCatching { Application.handlerRegistry }.getOrNull()
        val previousKeys = runCatching { Application.shardKeyGenerator }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousMetrics = Application.metricsCollector
        val previousCluster = Application.isCluster
        val previousSharding = Application.isSharding
        val testStore = runInterruptible(Dispatchers.IO) {
            OwnedSessionTestStore("connection-shutdown-test", workDirectory)
        }
        var broker: Broker? = null
        var vertx: Vertx? = null
        var testFailure: Throwable? = null
        try {
            val runtime = Vertx.vertx().also { vertx = it }
            val current = Broker(maxConnections, testStore, runtime).also { broker = it }
            Application.storageManager = current.storage
            Application.clientManager = current.manager
            Application.subTreeManager = SubscriptionTreeManager(current.storage)
            Application.handlerRegistry = HandlerRegistry()
            Application.shardKeyGenerator = ShardingKeyGenerator()
            Application.nodeId = "connection-shutdown-test"
            Application.metricsCollector = null
            Application.isCluster = false
            Application.isSharding = false
            runtime.deployVerticle(SessionMaintainVerticle(current.manager, current.storage)).coAwait()
            current.test()
        } catch (failure: Throwable) {
            testFailure = failure
            throw failure
        } finally {
            withContext(NonCancellable) {
                val failures = mutableListOf<Throwable>()
                broker?.let { current ->
                    current.manager.getClients().forEach { client ->
                        runCatching { client.cancelScope() }.onFailure { failures.add(it) }
                    }
                    runCatching { current.scope.coroutineContext.job.cancelAndJoin() }.onFailure { failures.add(it) }
                }
                runCatching { vertx?.close()?.coAwait() }.onFailure { failures.add(it) }
                runCatching { runInterruptible(Dispatchers.IO) { testStore.close() } }.onFailure { failures.add(it) }
                runCatching {
                    previousConfig?.let { Application.config = it }
                    previousStorage?.let { Application.storageManager = it }
                    previousManager?.let { Application.clientManager = it }
                    previousTree?.let { Application.subTreeManager = it }
                    previousHandlers?.let { Application.handlerRegistry = it }
                    previousKeys?.let { Application.shardKeyGenerator = it }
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

    private class TestConnectHandler(
        private val action: suspend (ChainContext<ConnectMessage>, suspend () -> Unit) -> Unit
    ) : StepHandler<ConnectMessage>() {
        override suspend fun handle(context: ChainContext<ConnectMessage>, next: suspend () -> Unit) = action(context, next)
    }

    private class Broker(
        private val maxConnections: Int,
        private val testStore: OwnedSessionTestStore,
        val vertx: Vertx
    ) {
        val scope = CoroutineScope(SupervisorJob() + vertx.dispatcher())
        val manager = ClientManager(TaiyiConfig.fromJson(JsonObject().put("mqtt", JsonObject().put("maxConnections", maxConnections))).mqtt)
        val storage = testStore.storage
        val owned = testStore.owned
        private val peers = ConcurrentHashMap<String, io.vertx.mqtt.MqttClient>()
        var tcpPort = 0
            private set
        private var websocketPort = 0
        lateinit var lastConnection: ConnectionVerticle
            private set

        suspend fun restore(clientId: String) = runInterruptible(Dispatchers.IO) { testStore.restore(clientId) }

        fun observeConnectCompletion(clientId: String): CompletableDeferred<Unit> {
            val completed = CompletableDeferred<Unit>()
            Application.handlerRegistry.register(MessageType.CONNECT, TestConnectHandler { context, next ->
                next()
                if (context.message.endpoint.clientIdentifier() == clientId) completed.complete(Unit)
            }, HandlerPosition.LAST)
            return completed
        }

        suspend fun deployConnection(wsPort: Int = freePort(), connectionTimeout: Int = 30_000): String {
            tcpPort = freePort()
            websocketPort = wsPort
            Application.config = TaiyiConfig.fromJson(JsonObject().put("mqtt", JsonObject()
                .put("allowAnonymous", true)
                .put("maxConnections", maxConnections)
                .put("connectionTimeout", connectionTimeout)
                .put("tcp", JsonObject().put("host", "127.0.0.1").put("port", tcpPort))
                .put("websocket", JsonObject().put("host", "127.0.0.1").put("port", wsPort))))
            lastConnection = ConnectionVerticle()
            return vertx.deployVerticle(lastConnection).coAwait()
        }

        suspend fun connect(id: String): MqttClient {
            val peer = io.vertx.mqtt.MqttClient.create(vertx, MqttClientOptions().setClientId(id).setCleanSession(false))
            peers[id] = peer
            peer.connect(tcpPort, "127.0.0.1").coAwait()
            return requireNotNull(manager.getClient(id))
        }

        fun peer(id: String) = requireNotNull(peers[id])

        suspend fun connackCode(id: String, protocol: Int, websocket: Boolean = false): Int = withTimeout(5_000) {
            val response = CompletableDeferred<Buffer>()
            if (websocket) {
                val client = vertx.createWebSocketClient()
                try {
                    val socket = client.connect(WebSocketConnectOptions()
                        .setHost("127.0.0.1").setPort(websocketPort).setURI("/mqtt").addSubProtocol("mqtt")).coAwait()
                    socket.binaryMessageHandler { response.complete(it) }
                    socket.exceptionHandler { response.completeExceptionally(it) }
                    socket.closeHandler {
                        if (!response.isCompleted) response.completeExceptionally(IllegalStateException("Closed before CONNACK"))
                    }
                    socket.writeBinaryMessage(connectPacket(id, protocol)).coAwait()
                    response.await().getUnsignedByte(3).toInt()
                } finally {
                    client.close().coAwait()
                }
            } else {
                val client = vertx.createNetClient()
                try {
                    val socket = client.connect(tcpPort, "127.0.0.1").coAwait()
                    val received = Buffer.buffer()
                    socket.handler {
                        received.appendBuffer(it)
                        if (received.length() >= 4) response.complete(received)
                    }
                    socket.exceptionHandler { response.completeExceptionally(it) }
                    socket.closeHandler {
                        if (!response.isCompleted) response.completeExceptionally(IllegalStateException("Closed before CONNACK"))
                    }
                    socket.write(connectPacket(id, protocol)).coAwait()
                    response.await().getUnsignedByte(3).toInt()
                } finally {
                    client.close().coAwait()
                }
            }
        }
    }

    companion object {
        private fun freePort() = ServerSocket(0).use { it.localPort }

        private fun connectPacket(id: String, protocol: Int): Buffer = Buffer.buffer()
            .appendByte(0x10).appendByte(((if (protocol == 5) 18 else 12) + id.length).toByte())
            .appendShort(4).appendString("MQTT").appendByte(protocol.toByte()).appendByte(0).appendShort(30)
            .apply { if (protocol == 5) appendByte(5).appendByte(0x11).appendInt(60) }
            .appendShort(id.length.toShort()).appendString(id)

        private fun message(id: Int) = InflightMessage(id,
            MqttPublishMessage.create(id, MqttQoS.AT_LEAST_ONCE, false, false, "sensor/value", Buffer.buffer("payload"), MqttProperties()),
            MqttQoS.AT_LEAST_ONCE, "sensor/value", status = InflightStatus.WAITING_FOR_PUBACK)
    }
}
