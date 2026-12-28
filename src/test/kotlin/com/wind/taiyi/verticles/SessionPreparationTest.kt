package com.wind.taiyi.verticles

import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.InflightStatus
import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.common.SessionOwnerHeaders
import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.storage.ConnectedSession
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.SessionConnectClaim
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.SessionSnapshot
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.mockk.verifyOrder
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.messages.impl.MqttPublishMessageImpl
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

/** Exercises the production PREPARE consumer through its public EventBus boundary. */
class SessionPreparationTest {
    @Test
    fun `local replacement waits for entered activation and sees the complete restored final snapshot`() = runBlocking {
        val fixture = Fixture()
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val outbound = inflight(7)
        fixture.snapshot = fixture.snapshot.copy(outbound = listOf(outbound))
        every { fixture.owned.activate(any()) } answers {
            entered.complete(Unit)
            check(release.await(5, TimeUnit.SECONDS))
            ConnectedSession(true, fixture.snapshot)
        }
        every { fixture.client.endpoint.close() } answers { fixture.client.markTransportClosed() }
        var finalOutbound: InflightMessage? = null
        try {
            fixture.start()
            val preparing = async { runCatching { fixture.request() } }
            withTimeout(5_000) { entered.await() }

            val replacing = async(start = CoroutineStart.UNDISPATCHED) {
                fixture.manager.createClientAfterTermination(fixture.client.endpoint, fixture.vertx) { old ->
                    old.terminateOnce { finalOutbound = old.getInflightMessage(7) }
                }
            }
            try {
                assertFalse(replacing.isCompleted, "Replacement cannot inspect or close a runtime while activation is still entered")
                assertTrue(fixture.client.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isActive == true)
                release.countDown()

                val replacement = withTimeout(5_000) { replacing.await() }
                replacement.cancelScope()
                withTimeout(5_000) { preparing.await() }
                assertSame(outbound, finalOutbound, "Finalization must receive the restored outbound exchange")
            } finally {
                release.countDown()
            }
        } finally {
            release.countDown()
            fixture.close()
        }
    }

    @Test
    fun `prepare restores outbound inflight subscription options and identifiers without aliases`() = runBlocking {
        val fixture = Fixture()
        val outbound = inflight(7)
        val subscription = SubscriptionRecord(
            "client:sensor/#", "client", "sensor/#", 2, "node", "sensor",
            noLocal = true, retainAsPublished = true, retainHandling = 2, subscriptionIdentifier = 41
        )
        fixture.snapshot = fixture.snapshot.copy(
            subscriptions = listOf(subscription), outbound = listOf(outbound)
        )
        try {
            fixture.start()

            assertTrue(fixture.request())

            assertEquals(fixture.owner, fixture.client.sessionOwner)
            val restored = requireNotNull(fixture.client.session.subscriptions["sensor/#"])
            assertEquals(MqttQoS.EXACTLY_ONCE, restored.qualityOfService())
            assertTrue(restored.subscriptionOption().isNoLocal)
            assertTrue(restored.subscriptionOption().isRetainAsPublished)
            assertEquals(2, restored.subscriptionOption().retainHandling().value())
            assertEquals(41, fixture.client.getSubscriptionId("sensor/#"))
            assertSame(outbound, fixture.client.getInflightMessage(7))
            assertTrue(fixture.client.session.topicAlias.isEmpty())
            verify(exactly = 0) { fixture.owned.abandon(any()) }
        } finally {
            fixture.close()
        }
    }

    @Test
    fun `prepare forwards protocol clean start and negotiated expiry to owned storage`() = runBlocking {
        val fixture = Fixture(cleanStart = true, protocolVersion = 5, expirySeconds = 37)
        fixture.present = false
        try {
            fixture.start()

            assertFalse(fixture.request())

            verify(exactly = 1) {
                fixture.owned.beginConnect(match {
                    it.clientId == "client" && it.nodeId == "node" && it.connectionId == fixture.client.connectionId &&
                        it.nodeBootId == fixture.bootId && it.protocolVersion == 5 &&
                        it.cleanStart && it.expiryIntervalSeconds == 37L
                })
            }
        } finally {
            fixture.close()
        }
    }

    @Test
    fun `prepare confirms only exact predecessor physical close acknowledgement before activation`() = runBlocking {
        val fixture = Fixture()
        val previous = fixture.owner.copy(nodeId = "previous-node", nodeBootId = UUID.randomUUID(), connectionId = "previous")
        fixture.predecessor = previous
        val handoff = fixture.vertx.eventBus().consumer<String>(
            EventBusAddress.sessionHandoffAddr(previous.nodeId, previous.nodeBootId)
        ) { message ->
            assertEquals("client", message.body())
            assertTrue(SessionOwnerHeaders.matches(message.headers(), previous))
            message.reply(true)
        }
        try {
            handoff.completion().coAwait()
            fixture.start()

            assertTrue(fixture.request())

            verifyOrder {
                fixture.owned.beginConnect(any())
                fixture.owned.confirmHandoff(match { it.predecessor == previous }, previous)
                fixture.owned.activate(any())
            }
        } finally {
            fixture.close()
        }
    }

    @Test
    fun `negative handoff abandons claim without activating or restoring state`() = runBlocking {
        val fixture = Fixture()
        val previous = fixture.owner.copy(connectionId = "previous")
        fixture.predecessor = previous
        val handoff = fixture.vertx.eventBus().consumer<String>(
            EventBusAddress.sessionHandoffAddr(previous.nodeId, previous.nodeBootId)
        ) { it.reply(false) }
        try {
            handoff.completion().coAwait()
            fixture.start()

            assertTrue(runCatching { fixture.request() }.exceptionOrNull() is ReplyException)

            verify(exactly = 1) { fixture.owned.abandon(any()) }
            verify(exactly = 0) { fixture.owned.confirmHandoff(any(), any()) }
            verify(exactly = 0) { fixture.owned.activate(any()) }
            assertNull(fixture.client.sessionOwner)
            assertTrue(fixture.client.session.inflightMessages.isEmpty())
        } finally {
            fixture.close()
        }
    }

    @Test
    fun `missing predecessor consumer does not prove node death or permit activation`() = runBlocking {
        val fixture = Fixture()
        fixture.predecessor = fixture.owner.copy(nodeId = "unreachable", connectionId = "previous")
        try {
            fixture.start()

            assertTrue(runCatching { fixture.request() }.exceptionOrNull() is ReplyException)

            verify(exactly = 1) { fixture.owned.abandon(any()) }
            verify(exactly = 0) { fixture.owned.confirmHandoff(any(), any()) }
            verify(exactly = 0) { fixture.owned.activate(any()) }
            assertNull(fixture.client.sessionOwner)
        } finally {
            fixture.close()
        }
    }

    @Test
    fun `confirmed predecessor node failure permits takeover without a handoff reply`() = runBlocking {
        val fixture = Fixture()
        val previous = fixture.owner.copy(nodeId = "failed-node", connectionId = "previous")
        fixture.predecessor = previous
        every { fixture.owned.confirmOwnerFailure(any(), previous) } returns true
        try {
            fixture.start()

            assertTrue(fixture.request())

            verify(exactly = 1) {
                fixture.owned.confirmOwnerFailure(match { it.predecessor == previous }, previous)
            }
            verify(exactly = 1) { fixture.owned.activate(any()) }
        } finally {
            fixture.close()
        }
    }

    @Test
    fun `handoff timeout does not release predecessor close obligation`() = runBlocking {
        val fixture = Fixture()
        val previous = fixture.owner.copy(connectionId = "previous")
        fixture.predecessor = previous
        val handoff = fixture.vertx.eventBus().consumer<String>(
            EventBusAddress.sessionHandoffAddr(previous.nodeId, previous.nodeBootId)
        ) { /* An unresponsive predecessor cannot prove physical socket closure. */ }
        try {
            handoff.completion().coAwait()
            fixture.start()

            assertTrue(runCatching { fixture.request() }.exceptionOrNull() is ReplyException)

            verify(exactly = 1) { fixture.owned.abandon(any()) }
            verify(exactly = 0) { fixture.owned.confirmHandoff(any(), any()) }
            verify(exactly = 0) { fixture.owned.activate(any()) }
        } finally {
            fixture.close()
        }
    }

    @Test
    fun `replacement during activation keeps old activated owner visible for CONNECT cleanup`() = runBlocking {
        val fixture = Fixture()
        val outbound = inflight(7)
        fixture.snapshot = fixture.snapshot.copy(outbound = listOf(outbound))
        every { fixture.owned.activate(any()) } answers {
            fixture.createClient()
            ConnectedSession(true, fixture.snapshot)
        }
        try {
            fixture.start()

            assertTrue(runCatching { fixture.request() }.exceptionOrNull() is ReplyException)

            assertEquals(fixture.owner, fixture.client.sessionOwner)
            assertSame(outbound, fixture.client.getInflightMessage(7))
            verify(exactly = 1) { fixture.owned.abandon(any()) }
        } finally {
            fixture.close()
        }
    }

    @Test
    fun `stale connection preparation cannot acquire or restore a session`() = runBlocking {
        val fixture = Fixture()
        try {
            fixture.start()

            assertTrue(runCatching { fixture.request("stale-connection") }.exceptionOrNull() is ReplyException)

            verify(exactly = 0) { fixture.owned.beginConnect(any()) }
            assertNull(fixture.client.sessionOwner)
        } finally {
            fixture.close()
        }
    }

    @Test
    fun `activation failure abandons claim without partial runtime restoration`() = runBlocking {
        val fixture = Fixture()
        every { fixture.owned.activate(any()) } throws IllegalStateException("activation failed")
        try {
            fixture.start()

            assertTrue(runCatching { fixture.request() }.exceptionOrNull() is ReplyException)

            verify(exactly = 1) { fixture.owned.abandon(any()) }
            assertNull(fixture.client.sessionOwner)
            assertTrue(fixture.client.session.subscriptions.isEmpty())
            assertTrue(fixture.client.session.inflightMessages.isEmpty())
        } finally {
            fixture.close()
        }
    }

    private class Fixture(
        private val cleanStart: Boolean = false,
        private val protocolVersion: Int = 4,
        private val expirySeconds: Int = 0
    ) {
        val vertx: Vertx = Vertx.vertx()
        val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
        val storage = mockk<StorageManager>(relaxed = true)
        val owned = mockk<OwnedSessionStorage>(relaxed = true)
        val bootId: UUID = UUID.randomUUID()
        val client: MqttClient
        val owner: SessionOwner
        var predecessor: SessionOwner? = null
        var present = true
        var snapshot: SessionSnapshot
        private val clients = mutableListOf<MqttClient>()

        init {
            client = createClient()
            owner = SessionOwner("client", "session", 1, "node", bootId, client.connectionId)
            snapshot = SessionSnapshot(owner, true, emptyList())
            every { storage.ownedSessionStorage } returns owned
            every { storage.nodeBootId } returns bootId
            every { owned.beginConnect(any()) } answers {
                SessionConnectClaim("claim", firstArg(), predecessor, System.currentTimeMillis() + 10_000)
            }
            every { owned.activate(any()) } answers { ConnectedSession(present, snapshot) }
        }

        fun createClient(): MqttClient {
            val endpoint = mockk<MqttEndpoint>(relaxed = true)
            every { endpoint.clientIdentifier() } returns "client"
            every { endpoint.protocolVersion() } returns protocolVersion
            every { endpoint.isCleanSession } returns cleanStart
            every { endpoint.connectProperties() } returns MqttProperties().apply {
                add(MqttProperties.IntegerProperty(0x11, expirySeconds))
            }
            every { endpoint.will() } returns null
            return manager.createClient(endpoint, vertx).also { clients.add(it) }
        }

        suspend fun start() {
            vertx.deployVerticle(SessionMaintainVerticle(manager, storage, "node")).coAwait()
        }

        suspend fun request(connectionId: String = client.connectionId): Boolean = vertx.eventBus().request<Boolean>(
            EventBusAddress.MQTT_SESSION_PREPARE, "client",
            DeliveryOptions().setSendTimeout(5_000).addHeader("taiyi.connectionId", connectionId)
        ).coAwait().body()

        suspend fun close() {
            clients.forEach { it.cancelScope() }
            vertx.close().coAwait()
        }
    }

    private fun inflight(packetId: Int) = InflightMessage(
        messageId = packetId,
        message = MqttPublishMessageImpl(packetId, MqttQoS.EXACTLY_ONCE, false, false,
            "sensor/data", Buffer.buffer("payload"), MqttProperties.NO_PROPERTIES),
        effectiveQos = MqttQoS.EXACTLY_ONCE,
        actualTopic = "sensor/data",
        status = InflightStatus.PENDING
    )
}
