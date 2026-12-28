package com.wind.taiyi.common

import com.wind.taiyi.storage.InflightDirection
import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.SessionTerminationCause
import com.wind.taiyi.utils.NoOpRateLimiter
import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import io.mockk.verify
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Future
import io.vertx.core.Handler
import io.vertx.core.Promise
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.messages.MqttDisconnectMessage
import io.vertx.mqtt.messages.MqttPublishMessage
import io.vertx.mqtt.messages.codes.MqttDisconnectReasonCode
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.isActive
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

class OwnedSessionOutboundLifecycleTest {
    @ParameterizedTest(name = "close after active publication={0}")
    @ValueSource(booleans = [false, true])
    fun `transport closure discards queued publications while decoded acknowledgements still drain`(closeTransport: Boolean) =
        withClient { client, _ ->
            val entered = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            val finished = CompletableDeferred<Unit>()
            val publications = AtomicInteger()
            val acknowledgements = AtomicInteger()
            val publish = slot<Handler<MqttPublishMessage>>()
            val acknowledge = slot<Handler<Int>>()
            every { client.endpoint.publishHandler(capture(publish)) } returns client.endpoint
            every { client.endpoint.publishAcknowledgeHandler(capture(acknowledge)) } returns client.endpoint
            client.setupClientHandlers()
            client.startEventProcessor { current, event ->
                when (event) {
                    is ClientEvent.Publish -> if (publications.incrementAndGet() == 1) {
                        entered.complete(Unit)
                        release.await()
                        if (closeTransport) current.closeEndpoint()
                    }
                    is ClientEvent.PubAck -> acknowledgements.incrementAndGet()
                    ClientEvent.Close -> current.terminateOnce {
                        current.closeResources()
                        finished.complete(Unit)
                    }
                    else -> error("Unexpected event: $event")
                }
            }
            try {
                publish.captured.handle(publication())
                withTimeout(5000) { entered.await() }
                repeat(64) { publish.captured.handle(publication()) }
                acknowledge.captured.handle(7)
                client.eventChannel.close()
                release.complete(Unit)
                withTimeout(5000) { finished.await() }

                assertEquals(if (closeTransport) 1 else 65, publications.get(),
                    "Only transport closure discards publications that have not entered processing")
                assertEquals(1, acknowledgements.get(), "Closing must retain the decoded ACK before Close")
            } finally {
                release.complete(Unit)
            }
        }

    @ParameterizedTest(name = "transport closes during save={0}")
    @ValueSource(booleans = [false, true])
    fun `final drain retains admitted packets and distinguishes sealing from transport closure`(closeTransport: Boolean) =
        withClient { client, storage ->
            val entered = CompletableDeferred<Unit>()
            val release = CountDownLatch(1)
            val saves = AtomicInteger()
            every { storage.saveInflight(any(), InflightDirection.OUTBOUND, any()) } answers {
                if (saves.incrementAndGet() == 1) {
                    entered.complete(Unit)
                    check(release.await(10, TimeUnit.SECONDS))
                }
            }
            try {
                coroutineScope {
                    val first = client.publishMessageFuture(publication(), MqttQoS.AT_LEAST_ONCE)
                    withTimeout(5000) { entered.await() }
                    val second = client.publishMessageFuture(publication(), MqttQoS.EXACTLY_ONCE)
                    if (closeTransport) client.markTransportClosed()
                    val drain = async(start = CoroutineStart.UNDISPATCHED) { client.sealAndDrainOutbound() }
                    assertNull(withTimeoutOrNull(150) { drain.await() },
                        "Transport closure must not release ownership of the entered physical save")

                    release.countDown()
                    val results = withTimeout(5000) { listOf(first, second).map { runCatching { it.coAwait() } } }
                    val snapshot = withTimeout(5000) { drain.await() }
                    assertEquals(setOf(1, 2), snapshot.map { it.messageId }.toSet())
                    assertEquals(MqttQoS.AT_LEAST_ONCE, snapshot.single { it.messageId == 1 }.effectiveQos)
                    assertEquals(MqttQoS.EXACTLY_ONCE, snapshot.single { it.messageId == 2 }.effectiveQos)
                    if (closeTransport) {
                        assertTrue(results.all { it.isFailure }, "A save must not resume into the closed transport")
                        verify(exactly = 0) { client.endpoint.publish(any(), any(), any(), any(), any(), any(), any()) }
                        assertEquals(1, saves.get())
                    } else {
                        assertTrue(results.all { it.isSuccess }, "Normal sealing must finish every admitted write")
                        verify(exactly = 2) { client.endpoint.publish(any(), any(), any(), any(), any(), any(), any()) }
                        assertEquals(2, saves.get())
                    }
                }
            } finally {
                release.countDown()
            }
        }

    @Test
    fun `a failed transport write stops queued writers while retaining admitted QoS state`() = withClient(64) { client, _ ->
        val entered = CompletableDeferred<Unit>()
        val transportWrite = Promise.promise<Int>()
        every { client.endpoint.publish(any(), any(), any(), any(), any(), any(), any()) } answers {
            entered.complete(Unit)
            transportWrite.future()
        }
        try {
            val first = client.publishMessageFuture(publication(), MqttQoS.AT_MOST_ONCE)
            withTimeout(5000) { entered.await() }
            val queued = (1..63).map { index ->
                client.publishMessageFuture(publication(), MqttQoS.valueOf(index % 3))
            }

            transportWrite.fail("transport write failed")
            val results = withTimeout(5000) {
                (listOf(first) + queued).map { runCatching { it.coAwait() } }
            }

            assertTrue(results.all { it.isFailure }, "Queued writes must fail without entering the closed transport")
            verify(exactly = 1) { client.endpoint.publish(any(), any(), any(), any(), any(), any(), any()) }
            verify(exactly = 1) { client.endpoint.close() }
            val snapshot = withTimeout(5000) { client.sealAndDrainOutbound() }
            assertEquals((1..42).toSet(), snapshot.map { it.messageId }.toSet(),
                "Every admitted QoS 1/2 packet must remain available to the final durable snapshot")
            assertEquals(21, snapshot.count { it.effectiveQos == MqttQoS.AT_LEAST_ONCE })
            assertEquals(21, snapshot.count { it.effectiveQos == MqttQoS.EXACTLY_ONCE })
        } finally {
            transportWrite.tryFail("test cleanup")
        }
    }

    @Test
    fun `an error reason in client DISCONNECT retains the Will obligation`() = withClient { client, _ ->
        val disconnect = slot<Handler<MqttDisconnectMessage>>()
        every { client.endpoint.disconnectMessageHandler(capture(disconnect)) } returns client.endpoint
        client.setupClientHandlers()
        val message = mockk<MqttDisconnectMessage> {
            every { code() } returns MqttDisconnectReasonCode.UNSPECIFIED_ERROR
            every { properties() } returns MqttProperties.NO_PROPERTIES
        }

        disconnect.captured.handle(message)

        assertEquals(SessionTerminationCause.CONNECTION_LOST, client.terminationCause,
            "MQTT-3.1.2-8 deletes the Will only for client DISCONNECT reason 0x00")
        assertFalse(client.isGracefulDisconnect)
    }

    @Test
    fun `failed owned persistence closes the subscriber without putting PUBLISH on the wire`() = withClient { client, storage ->
        every { storage.saveInflight(any(), InflightDirection.OUTBOUND, any()) } throws IllegalStateException("store failed")

        val result = runCatching { client.publishMessageFuture(publication(), MqttQoS.AT_LEAST_ONCE).coAwait() }

        assertEquals("store failed", result.exceptionOrNull()?.message)
        withTimeout(5000) { client.awaitTransportClosed() }
        verify(exactly = 0) { client.endpoint.publish(any(), any(), any(), any(), any(), any(), any()) }
    }

    @Test
    fun `cancelling a waiter keeps its physical write owned and final drain freezes payload and properties`() = withClient { client, storage ->
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val committed = AtomicReference<InflightMessage>()
        every { storage.saveInflight(any(), InflightDirection.OUTBOUND, any()) } answers {
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            committed.set(thirdArg())
        }
        val payload = Buffer.buffer(byteArrayOf(3, 0, -3))
        val properties = MqttProperties().apply { add(MqttProperties.IntegerProperty(0x0B, 7)) }
        val publication = MqttPublishMessage.create(71, MqttQoS.AT_LEAST_ONCE, false, false, "test/topic", payload, properties)
        try {
            coroutineScope {
                val result = client.publishMessageFuture(publication, MqttQoS.AT_LEAST_ONCE)
                withTimeout(5000) { entered.await() }
                val waiter = async(start = CoroutineStart.UNDISPATCHED) { result.coAwait() }
                waiter.cancelAndJoin()
                payload.setByte(0, 99)
                properties.add(MqttProperties.IntegerProperty(0x0B, 8))
                val drain = async(start = CoroutineStart.UNDISPATCHED) { client.sealAndDrainOutbound() }
                assertNull(withTimeoutOrNull(150) { drain.await() }, "Finalization must await the entered physical worker")
                release.countDown()
                val snapshot = withTimeout(5000) { drain.await() }.single()
                assertArrayEquals(byteArrayOf(3, 0, -3), committed.get().message.payload().bytes)
                assertEquals(7, committed.get().message.properties().getProperties(0x0B).single().value())
                committed.get().message.payload().setByte(0, 88)
                assertArrayEquals(byteArrayOf(3, 0, -3), snapshot.message.payload().bytes)
                assertTrue(result.succeeded(), "A cancelled caller must not cancel its owned write")
            }
        } finally {
            release.countDown()
        }
    }

    @Test
    fun `outbound capacity rejects an additional writer while retaining the entered worker until drain`() = withClient(1) { client, storage ->
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val writes = AtomicInteger()
        every { storage.saveInflight(any(), InflightDirection.OUTBOUND, any()) } answers {
            writes.incrementAndGet()
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
        }
        try {
            val first = client.publishMessageFuture(publication(), MqttQoS.AT_LEAST_ONCE)
            withTimeout(5000) { entered.await() }
            val rejected = client.publishMessageFuture(publication(), MqttQoS.AT_LEAST_ONCE)
            assertTrue(rejected.failed())
            assertTrue(rejected.cause().message.orEmpty().contains("capacity exhausted"))
            assertEquals(1, client.getInflightMessages().size)
            release.countDown()
            val result = withTimeout(5000) { runCatching { first.coAwait() } }
            assertTrue(result.isFailure, "Capacity rejection closes the transport while the entered save still completes")
            val snapshot = withTimeout(5000) { client.sealAndDrainOutbound() }
            assertEquals(listOf(1), snapshot.map { it.messageId }, "The saved packet must remain recoverable")
            assertEquals(1, writes.get())
            verify(exactly = 0) { client.endpoint.publish(any(), any(), any(), any(), any(), any(), any()) }
            verify(exactly = 1) { client.endpoint.close() }
        } finally {
            release.countDown()
        }
    }

    @Test
    fun `a bound pre CONNACK connection without an event actor still runs owned finalization`() = withClient { client, _ ->
        val finalizations = AtomicInteger()
        client.finishBeforeReplacement {
            client.terminateOnce { finalizations.incrementAndGet(); client.closeResources() }
        }
        assertEquals(1, finalizations.get())
        assertFalse(client.hasStartedEventProcessor)
    }

    @Test
    fun `management reports a failed finalization and can explicitly retry the same bound connection`() = withClient { client, _ ->
        val attempts = AtomicInteger()
        val owner = requireNotNull(client.sessionOwner)
        val manager = ClientManager(MqttServerConfig.fromJson(JsonObject().put("maxConnections", 1)))
        val admission = requireNotNull(manager.tryAcquireConnection())
        admission.attachClient(client)
        admission.finishHandshake()
        client.startEventProcessor { current, event ->
            if (event == ClientEvent.Close) {
                current.terminateOnce {
                    if (attempts.incrementAndGet() == 1) throw IllegalStateException("final store failed")
                    current.closeResources()
                }
            }
        }

        val first = withTimeout(5000) { runCatching { client.terminateAndJoin() } }
        assertEquals("final store failed", first.exceptionOrNull()?.message)
        assertEquals(1, attempts.get(), "An actor failure must not silently retry the failed finalization")
        assertEquals(owner, client.sessionOwner, "The failed attempt must retain the exact owner for retry")
        assertTrue(client.clientScope.isActive, "A failed owned finalization must remain owned by its lifecycle")
        assertNull(manager.tryAcquireConnection(), "Frozen failed sessions must still consume their bounded admission slot")

        withTimeout(5000) { client.terminateAndJoin() }
        assertEquals(2, attempts.get())
        requireNotNull(manager.tryAcquireConnection()) { "Successful retry must release the original admission" }.finishHandshake()
        client.terminateAndJoin()
        assertEquals(2, attempts.get(), "A successful finalization must not run again")
    }

    private fun publication() = MqttPublishMessage.create(
        71, MqttQoS.AT_LEAST_ONCE, false, false, "test/topic", Buffer.buffer("payload")
    )

    private fun withClient(capacity: Int = 8, test: suspend (MqttClient, OwnedSessionStorage) -> Unit): Unit = runBlocking {
        val vertx = Vertx.vertx()
        val endpoint = mockk<MqttEndpoint>(relaxed = true)
        every { endpoint.clientIdentifier() } returns "owned-writer"
        every { endpoint.protocolVersion() } returns 5
        every { endpoint.isConnected } returns true
        every { endpoint.isCleanSession } returns false
        every { endpoint.connectProperties() } returns MqttProperties()
        every { endpoint.will() } returns null
        every { endpoint.publish(any(), any(), any(), any(), any(), any(), any()) } answers { Future.succeededFuture(arg<Int>(5)) }
        val storage = mockk<OwnedSessionStorage>(relaxed = true)
        val client = MqttClient(endpoint, vertx, NoOpRateLimiter(), capacity)
        every { endpoint.close() } answers { client.markTransportClosed() }
        client.bindSessionOwner(SessionOwner(client.clientId, "session", 1, "node", UUID.randomUUID(), client.connectionId), storage)
        try {
            test(client, storage)
        } finally {
            client.closeResources()
            vertx.close().coAwait()
        }
    }
}
