package com.wind.taiyi.common

import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.support.OwnedSessionTestStore
import com.wind.taiyi.utils.NoOpRateLimiter
import io.mockk.clearMocks
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.netty.handler.codec.mqtt.MqttSubscriptionOption
import io.vertx.core.Promise
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.MqttTopicSubscription
import io.vertx.mqtt.messages.MqttPublishMessage
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.MethodSource
import java.nio.file.Path

class LocalPublishAcceptanceTest {
    @TempDir
    lateinit var work: Path
    private lateinit var store: OwnedSessionTestStore
    private lateinit var vertx: Vertx
    private lateinit var manager: ClientManager
    private lateinit var subscriber: MqttClient
    private lateinit var subscriptions: SubscriptionTreeManager
    private lateinit var write: Promise<Int>

    private fun setUp(protocolVersion: Int) {
        vertx = Vertx.vertx()
        store = OwnedSessionTestStore("local-acceptance", work)
        manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
        subscriptions = SubscriptionTreeManager(store.storage)
        val endpoint = mockk<MqttEndpoint>(relaxed = true)
        every { endpoint.clientIdentifier() } returns "subscriber"
        every { endpoint.protocolVersion() } returns protocolVersion
        every { endpoint.isConnected } returns true
        every { endpoint.connectProperties() } returns MqttProperties()
        every { endpoint.will() } returns null
        write = Promise.promise()
        every { endpoint.publish(any(), any(), any(), any(), any(), any(), any()) } returns write.future()
        subscriber = MqttClient(endpoint, vertx, NoOpRateLimiter())
        store.activate(subscriber)
        val subscription = mockk<MqttTopicSubscription>()
        every { subscription.topicName() } returns "test/topic"
        every { subscription.qualityOfService() } returns MqttQoS.EXACTLY_ONCE
        every { subscription.subscriptionOption() } returns MqttSubscriptionOption.onlyFromQos(MqttQoS.EXACTLY_ONCE)
        subscriber.addSubscription(subscription)
        manager.addClient(subscriber)
        subscriptions.subscribe(requireNotNull(subscriber.sessionOwner), "test/topic")
    }

    @AfterEach
    fun tearDown() = runBlocking<Unit> {
        withContext(NonCancellable) {
            if (::write.isInitialized) write.tryFail("Acceptance test is cleaning up its write gate")
            var cleanupFailure: Throwable? = null
            suspend fun cleanup(action: suspend () -> Unit) {
                runCatching { action() }.onFailure { failure ->
                    val first = cleanupFailure
                    if (first == null) cleanupFailure = failure
                    else if (first !== failure) first.addSuppressed(failure)
                }
            }

            if (::subscriber.isInitialized) {
                cleanup { subscriber.cancelScope() }
                cleanup { subscriber.clientScope.coroutineContext.job.join() }
            }
            if (::vertx.isInitialized) cleanup { withTimeout(10_000) { vertx.close().coAwait() } }
            if (::store.isInitialized) cleanup { runInterruptible(Dispatchers.IO) { store.close() } }
            if (::subscriber.isInitialized) cleanup { clearMocks(subscriber.endpoint) }
            cleanupFailure?.let { throw it }
        }
    }

    @Test
    fun `local acceptance waits for the transport write future`() = withClient {
        val accepted = async(start = CoroutineStart.UNDISPATCHED) {
            manager.acceptMessageLocally(subscriptions, "publisher", "test/topic", message())
        }

        assertFalse(accepted.isCompleted)
        write.complete(1)
        accepted.await()
        assertTrue(subscriber.getInflightMessages().isNotEmpty())
    }

    @Test
    fun `failed transport write rejects acceptance and preserves the committed exchange for recovery`() = withClient {
        val accepted = async(start = CoroutineStart.UNDISPATCHED) {
            runCatching { manager.acceptMessageLocally(subscriptions, "publisher", "test/topic", message()) }
        }

        write.fail("socket write failed")

        assertTrue(accepted.await().isFailure)
        assertTrue(subscriber.getInflightMessages().isNotEmpty())
        assertTrue(store.owned.snapshot(requireNotNull(subscriber.sessionOwner)).outbound.isNotEmpty())
    }

    @Test
    fun `remote acceptance waits for the transport write future`() = withClient {
        val accepted = async(start = CoroutineStart.UNDISPATCHED) {
            manager.distributeRemoteMessageToLocalClients("publisher", "test/topic", message(),
                setOf(subscriber.clientId), mapOf(subscriber.clientId to requireNotNull(subscriber.sessionOwner)))
        }

        assertFalse(accepted.isCompleted, "Remote acceptance must await subscriber writes")
        write.complete(1)
        accepted.await()
        assertTrue(subscriber.getInflightMessages().isNotEmpty())
    }

    @Test
    fun `failed remote write rejects acceptance and preserves committed outbound state`() = withClient {
        val accepted = async(start = CoroutineStart.UNDISPATCHED) {
            runCatching {
                manager.distributeRemoteMessageToLocalClients("publisher", "test/topic", message(),
                    setOf(subscriber.clientId), mapOf(subscriber.clientId to requireNotNull(subscriber.sessionOwner)))
            }
        }

        write.fail("remote socket write failed")

        assertTrue(accepted.await().isFailure, "A failed subscriber write must reject the remote publication")
        assertTrue(store.owned.snapshot(requireNotNull(subscriber.sessionOwner)).outbound.isNotEmpty())
    }

    @ParameterizedTest(name = "{0}, remote={1}")
    @MethodSource("retainScenarios")
    fun `live acceptance applies the subscriber retain option`(scenario: RetainScenario, remote: Boolean) =
        withClient(scenario.protocolVersion) {
            fun subscribe(filter: String, retainAsPublished: Boolean, noLocal: Boolean = false) {
                val subscription = mockk<MqttTopicSubscription>()
                every { subscription.topicName() } returns filter
                every { subscription.qualityOfService() } returns MqttQoS.EXACTLY_ONCE
                every { subscription.subscriptionOption() } returns MqttSubscriptionOption(
                    MqttQoS.EXACTLY_ONCE, noLocal, retainAsPublished,
                    MqttSubscriptionOption.RetainedHandlingPolicy.valueOf(0))
                subscriber.addSubscription(subscription)
                subscriptions.subscribe(requireNotNull(subscriber.sessionOwner), filter)
            }
            subscribe("test/topic", scenario.retainAsPublished, scenario.noLocal)
            scenario.secondRetainAsPublished?.let { subscribe("test/+", it) }
            var observedRetain: Boolean? = null
            every { subscriber.endpoint.publish(any(), any(), any(), any(), any(), any(), any()) } answers {
                observedRetain = arg(4)
                write.future()
            }
            write.complete(1)
            val publisherId = if (scenario.noLocal) subscriber.clientId else "publisher"
            val publication = MqttPublishMessage.create(7, MqttQoS.EXACTLY_ONCE, false,
                scenario.incomingRetain, "test/topic", Buffer.buffer("retained payload"), MqttProperties())

            if (remote) manager.distributeRemoteMessageToLocalClients(publisherId, "test/topic", publication,
                setOf(subscriber.clientId), mapOf(subscriber.clientId to requireNotNull(subscriber.sessionOwner)))
            else manager.acceptMessageLocally(subscriptions, publisherId, "test/topic", publication)

            assertEquals(scenario.expectedRetain, observedRetain, "Live RETAIN must follow the eligible subscription options")
            assertEquals(scenario.expectedRetain,
                store.owned.snapshot(requireNotNull(subscriber.sessionOwner)).outbound.single().message.isRetain,
                "Reconnect must preserve the original outbound RETAIN decision")
        }

    @Test
    fun `direct retained replay preserves RETAIN by default`() = withClient(5) {
        var observedRetain: Boolean? = null
        every { subscriber.endpoint.publish(any(), any(), any(), any(), any(), any(), any()) } answers {
            observedRetain = arg(4)
            write.future()
        }
        write.complete(1)
        val retained = MqttPublishMessage.create(7, MqttQoS.EXACTLY_ONCE, false, true,
            "test/topic", Buffer.buffer("retained payload"), MqttProperties())

        subscriber.publishMessageFuture(retained, MqttQoS.EXACTLY_ONCE).coAwait()

        assertEquals(true, observedRetain)
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Qos0ExpiryScenario::class)
    fun `QoS0 writer wait consumes the original publication expiry`(scenario: Qos0ExpiryScenario) =
        withClient(if (scenario == Qos0ExpiryScenario.MQTT311_EXPIRED) 4 else 5) {
            val deliveries = mutableListOf<Pair<String, Long?>>()
            val endpointEntered = CompletableDeferred<Unit>()
            every { subscriber.endpoint.publish(any(), any(), any(), any(), any(), any(), any()) } answers {
                val properties = arg<MqttProperties?>(6)
                val expiry = (properties?.getProperty(0x02) as? MqttProperties.IntegerProperty)
                    ?.value()?.let(Integer::toUnsignedLong)
                deliveries += arg<Buffer>(1).toString(Charsets.UTF_8) to expiry
                endpointEntered.complete(Unit)
                write.future()
            }
            try {
                val first = async(start = CoroutineStart.UNDISPATCHED) {
                    val publication = MqttPublishMessage.create(0, MqttQoS.AT_MOST_ONCE, false, false,
                        "test/topic", Buffer.buffer("first"), MqttProperties())
                    manager.acceptMessageLocally(subscriptions, "publisher", "test/topic", publication)
                }
                withTimeout(5_000) { endpointEntered.await() }
                assertFalse(first.isCompleted, "The first QoS0 write must hold the outbound writer")
                assertEquals(listOf("first"), deliveries.map { it.first })

                val remaining = scenario == Qos0ExpiryScenario.MQTT5_REMAINING
                val interval = if (remaining) 30 else 1
                val startedAt = System.currentTimeMillis()
                val deadline = startedAt + interval * 1_000L
                val second = async(start = CoroutineStart.UNDISPATCHED) {
                    val properties = MqttProperties().apply { add(MqttProperties.IntegerProperty(0x02, interval)) }
                    val publication = MqttPublishMessage.create(0, MqttQoS.AT_MOST_ONCE, false, false,
                        "test/topic", Buffer.buffer("second"), properties)
                    manager.acceptMessageLocally(subscriptions, "publisher", "test/topic", publication,
                        expiresAtMillis = deadline)
                }
                assertFalse(second.isCompleted, "The second publication must wait behind the entered writer")
                assertTrue(System.currentTimeMillis() < deadline,
                    "The second publication must enter the writer queue before its original deadline")
                delay((startedAt + 1_100 - System.currentTimeMillis()).coerceAtLeast(0))
                write.complete(1)
                withTimeout(5_000) {
                    first.await()
                    second.await()
                }

                assertEquals(if (remaining) listOf("first", "second") else listOf("first"),
                    deliveries.map { it.first }, "Only publications unexpired at the physical write may be sent")
                if (remaining) assertTrue(requireNotNull(deliveries[1].second) in 1L..29L,
                    "The MQTT5 wire expiry must consume time spent waiting for the writer")
                assertTrue(runInterruptible(Dispatchers.IO) {
                    store.owned.snapshot(requireNotNull(subscriber.sessionOwner)).outbound.isEmpty()
                }, "QoS0 acceptance must not create a durable outbound exchange")
                verify(exactly = 0) { subscriber.endpoint.close() }
            } finally {
                write.tryComplete(1)
            }
        }

    enum class Qos0ExpiryScenario { MQTT311_EXPIRED, MQTT5_EXPIRED, MQTT5_REMAINING }

    data class RetainScenario(
        val description: String,
        val protocolVersion: Int,
        val retainAsPublished: Boolean,
        val secondRetainAsPublished: Boolean? = null,
        val noLocal: Boolean = false,
        val incomingRetain: Boolean = true,
        val expectedRetain: Boolean
    ) {
        override fun toString(): String = description
    }

    companion object {
        @JvmStatic
        fun retainScenarios(): List<Arguments> = listOf(
            RetainScenario("MQTT311 live retain is clear", 4, true, expectedRetain = false),
            RetainScenario("MQTT5 RAP=false clears retain", 5, false, expectedRetain = false),
            RetainScenario("MQTT5 RAP=true preserves retain", 5, true, expectedRetain = true),
            RetainScenario("MQTT5 any eligible RAP=true preserves retain", 5, false,
                secondRetainAsPublished = true, expectedRetain = true),
            RetainScenario("MQTT5 noLocal excludes RAP=true from merged delivery", 5, true,
                secondRetainAsPublished = false, noLocal = true, expectedRetain = false),
            RetainScenario("MQTT5 RAP=true preserves incoming retain=false", 5, true,
                incomingRetain = false, expectedRetain = false)
        ).flatMap { scenario -> listOf(false, true).map { remote -> Arguments.of(scenario, remote) } }
    }

    private fun withClient(protocolVersion: Int = 4, action: suspend CoroutineScope.() -> Unit) {
        setUp(protocolVersion)
        runBlocking(vertx.dispatcher(), action)
    }

    private fun message(): MqttPublishMessage = MqttPublishMessage.create(
        7, MqttQoS.EXACTLY_ONCE, false, false, "test/topic", Buffer.buffer("payload"), MqttProperties()
    )
}
