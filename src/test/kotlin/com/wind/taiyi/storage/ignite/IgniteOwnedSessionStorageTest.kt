package com.wind.taiyi.storage.ignite

import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.InflightStatus
import com.wind.taiyi.common.PublicationExtensions
import com.wind.taiyi.common.DurablePublishHandlerRef
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.DEFAULT_MAX_OUTBOUND_BYTES_PER_SESSION
import com.wind.taiyi.config.PublicationCapacityConfig
import com.wind.taiyi.storage.InflightDirection
import com.wind.taiyi.storage.InboundQos2Receipt
import com.wind.taiyi.storage.InboundQos2State
import com.wind.taiyi.storage.PublicationSource
import com.wind.taiyi.storage.PublicationCapacityExceededException
import com.wind.taiyi.storage.DurablePublication
import com.wind.taiyi.storage.PublicationDeliveryIdentity
import com.wind.taiyi.storage.PublicationDeliveryTarget
import com.wind.taiyi.storage.PublicationDeliveryResult
import com.wind.taiyi.storage.PublicationPrepareBatchItem
import com.wind.taiyi.storage.ClientRecord
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.OfflineSessionImport
import com.wind.taiyi.storage.OfflineSessionImportInventory
import com.wind.taiyi.storage.OfflineSessionImportReceipt
import com.wind.taiyi.storage.SessionRoutingHeader
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.SessionIdentity
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.SessionOutboundCapacityExceededException
import com.wind.taiyi.storage.SessionWillSpec
import com.wind.taiyi.storage.SessionTerminationCause
import com.wind.taiyi.storage.WillPublicationState
import com.wind.taiyi.storage.StaleSessionOwnerException
import com.wind.taiyi.storage.SubscriptionRecord
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.core.json.JsonArray
import io.vertx.mqtt.messages.MqttPublishMessage
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteLogger
import org.apache.ignite.Ignition
import org.apache.ignite.binary.BinaryObject
import org.apache.ignite.cache.CacheInterceptorAdapter
import org.apache.ignite.cache.CacheRebalanceMode
import org.apache.ignite.cache.PartitionLossPolicy
import org.apache.ignite.cache.eviction.lru.LruEvictionPolicyFactory
import org.apache.ignite.cache.store.CacheStoreAdapter
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.logger.java.JavaLogger
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.junit.jupiter.api.Assertions.assertDoesNotThrow
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.MethodSource
import org.junit.jupiter.params.provider.ValueSource
import java.io.Serializable
import java.nio.file.Path
import java.time.Clock
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.logging.ConsoleHandler
import java.util.logging.Level
import java.util.logging.Logger
import java.util.stream.Stream
import javax.cache.Cache
import javax.cache.configuration.FactoryBuilder
import javax.cache.expiry.AccessedExpiryPolicy
import javax.cache.expiry.Duration

class IgniteOwnedSessionStorageTest {
    @TempDir
    lateinit var workDir: Path

    @Test
    fun `outbound byte admission is atomic and updates and removal return only their exact capacity`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock, maxOutboundBytesPerSession = 134)
        val owner = store.activate(store.beginConnect(sessionRequest(ignite, "outbound-byte-capacity", 60))).owner
        fun record(packetId: Int, payload: ByteArray = byteArrayOf(0)) = InflightMessage(
            packetId, MqttPublishMessage.create(packetId, MqttQoS.EXACTLY_ONCE, false, false,
                "a", Buffer.buffer(payload), MqttProperties()),
            MqttQoS.EXACTLY_ONCE, "a", createdAt = clock.millis(), lastSendAt = clock.millis(),
            status = InflightStatus.WAITING_FOR_PUBREC)
        fun assertOutbound(vararg expected: InflightMessage) {
            val actual = store.snapshot(owner).outbound
            assertEquals(expected.map { it.messageId }.toSet(), actual.map { it.messageId }.toSet())
            assertEquals(expected.size, actual.size)
            expected.forEach { message ->
                val stored = actual.single { it.messageId == message.messageId }
                assertEquals(message.actualTopic, stored.actualTopic)
                assertEquals(message.message.topicName(), stored.message.topicName())
                assertArrayEquals(message.message.payload().bytes, stored.message.payload().bytes)
                assertEquals(message.retryCount, stored.retryCount)
                assertEquals(message.lastSendAt, stored.lastSendAt)
                assertEquals(message.status, stored.status)
            }
        }

        // The public accounting contract charges 67 bytes for this minimal one-byte publication.
        val first = record(1)
        val second = record(2)
        store.saveInflight(owner, InflightDirection.OUTBOUND, first)
        store.saveInflight(owner, InflightDirection.OUTBOUND, second)
        assertOutbound(first, second)
        assertThrows(SessionOutboundCapacityExceededException::class.java) {
            store.saveInflight(owner, InflightDirection.OUTBOUND, record(3))
        }
        assertThrows(SessionOutboundCapacityExceededException::class.java) {
            store.saveInflight(owner, InflightDirection.OUTBOUND, record(3, byteArrayOf()))
        }
        assertOutbound(first, second)

        val progressed = first.copy(retryCount = 1, lastSendAt = clock.millis() + 1_000,
            status = InflightStatus.WAITING_FOR_PUBCOMP)
        store.saveInflight(owner, InflightDirection.OUTBOUND, progressed)
        assertOutbound(progressed, second)
        val enlarged = progressed.copy(message = record(1, byteArrayOf(0, 1)).message)
        assertThrows(SessionOutboundCapacityExceededException::class.java) {
            store.saveInflight(owner, InflightDirection.OUTBOUND, enlarged)
        }
        assertOutbound(progressed, second)

        assertTrue(store.removeInflight(owner, InflightDirection.OUTBOUND, 2))
        assertFalse(store.removeInflight(owner, InflightDirection.OUTBOUND, 2),
            "Repeating removal must not release the same record's capacity twice")
        store.saveInflight(owner, InflightDirection.OUTBOUND, enlarged)
        val empty = record(3, byteArrayOf())
        store.saveInflight(owner, InflightDirection.OUTBOUND, empty)
        assertOutbound(enlarged, empty)
        assertThrows(SessionOutboundCapacityExceededException::class.java) {
            store.saveInflight(owner, InflightDirection.OUTBOUND, record(4, byteArrayOf()))
        }
        assertOutbound(enlarged, empty)
    }

    @Test
    fun `expired offline publications release capacity on the next enqueue`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock, maxOutboundBytesPerSession = 134)
        val request = sessionRequest(ignite, "offline-queue-capacity", 0xFFFFFFFF)
        val owner = store.activate(store.beginConnect(request)).owner
        val session = SessionIdentity(owner.clientId, owner.sessionId)
        store.subscribe(owner, listOf(SubscriptionRecord("offline-queue-capacity:a", owner.clientId, "a", 1, owner.nodeId, "a")))
        store.disconnect(owner)
        store.completeDisconnection(owner, clock.millis())

        fun enqueue(payload: Byte, expiresAtMillis: Long? = null) {
            assertNull(store.enqueueOfflineQos1(session, listOf("a"), "publisher",
                JsonPublishMessage(1, 1, false, false, "a", byteArrayOf(payload)), expiresAtMillis))
        }

        val expiration = clock.millis() + 1000
        enqueue(1, expiration)
        enqueue(2)
        assertThrows(SessionOutboundCapacityExceededException::class.java) { enqueue(3) }
        clock.setMillis(expiration)
        enqueue(3)

        val resumed = store.activate(store.beginConnect(request.copy(connectionId = UUID.randomUUID().toString())))
        assertTrue(resumed.sessionPresent)
        assertEquals(listOf(2, 3), resumed.snapshot.outbound.map { it.message.payload().bytes.single().toInt() })
        assertEquals(listOf(InflightStatus.WAITING_FOR_FIRST_SEND, InflightStatus.WAITING_FOR_FIRST_SEND),
            resumed.snapshot.outbound.map { it.status })
    }

    @Test
    fun `offline enqueue returns the active owner of a resumed zero expiry session`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val request = sessionRequest(ignite, "resumed-zero-expiry", 60)
        val owner = store.activate(store.beginConnect(request)).owner
        val session = SessionIdentity(owner.clientId, owner.sessionId)
        store.subscribe(owner, listOf(SubscriptionRecord("resumed-zero-expiry:a", owner.clientId, "a", 1, owner.nodeId, "a")))
        store.disconnect(owner)
        store.completeDisconnection(owner, clock.millis())
        val resumed = store.activate(store.beginConnect(request.copy(expiryIntervalSeconds = 0,
            connectionId = UUID.randomUUID().toString())))
        assertTrue(resumed.sessionPresent)
        assertEquals(resumed.owner, store.enqueueOfflineQos1(session, listOf("a"), "publisher",
            JsonPublishMessage(1, 1, false, false, "a", byteArrayOf(1)), null))
        assertTrue(store.snapshot(resumed.owner).outbound.isEmpty())
    }

    @Test
    fun `offline persistent QoS 2 projection derives MQTT5 delivery options from stored subscriptions`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "offline-qos2-projection-source", 60))).owner
        val target = store.activate(store.beginConnect(sessionRequest(ignite, "offline-qos2-projection-target", 60))).owner
        store.subscribe(target, listOf(
            SubscriptionRecord("offline-qos2-projection-target:offline/#", target.clientId, "offline/#", 1,
                target.nodeId, "offline", retainAsPublished = true, sessionOwner = target, subscriptionIdentifier = 7),
            SubscriptionRecord("offline-qos2-projection-target:offline/topic", target.clientId, "offline/topic", 2,
                target.nodeId, "offline", sessionOwner = target, subscriptionIdentifier = 8),
            SubscriptionRecord("offline-qos2-projection-target:other/#", target.clientId, "other/#", 2,
                target.nodeId, "other", sessionOwner = target, subscriptionIdentifier = 9)
        ))
        store.disconnect(target)
        store.completeDisconnection(target, clock.millis())
        val session = SessionIdentity(target.clientId, target.sessionId)
        val publication = releasedDeliveryWork(store, clock, source, "offline/topic", retain = true)

        val projected = store.projectOfflinePublicationTargets(publication,
            listOf(session, SessionIdentity("missing-offline-target", "missing-session")))

        assertEquals(listOf(PublicationDeliveryTarget(target.clientId, target.sessionId, 2, true, listOf(7, 8))),
            projected.map { it.copy(subscriptionIdentifiers = it.subscriptionIdentifiers) })
        assertEquals(setOf(7, 8), projected.single().subscriptionIdentifiers.toSet())
    }

    @Test
    fun `offline projection applies MQTT3 options and MQTT5 no local filtering`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "offline-projection-source", 60))).owner
        val mqtt3 = store.activate(store.beginConnect(sessionRequest(ignite, "offline-projection-mqtt3", 0xFFFFFFFFL, 4))).owner
        store.subscribe(mqtt3, listOf(
            SubscriptionRecord("offline-projection-mqtt3:offline/#", mqtt3.clientId, "offline/#", 1,
                mqtt3.nodeId, "offline", retainAsPublished = true, sessionOwner = mqtt3, subscriptionIdentifier = 7)
        ))
        store.disconnect(mqtt3)
        store.completeDisconnection(mqtt3, clock.millis())
        val mqtt3Publication = releasedDeliveryWork(store, clock, source, "offline/topic", retain = true)
        assertEquals(listOf(PublicationDeliveryTarget(mqtt3.clientId, mqtt3.sessionId, 1, false)),
            store.projectOfflinePublicationTargets(mqtt3Publication, listOf(SessionIdentity(mqtt3.clientId, mqtt3.sessionId))))

        val selfSource = store.activate(store.beginConnect(sessionRequest(ignite, "offline-projection-self-source", 60))).owner
        val noLocalTarget = store.activate(store.beginConnect(sessionRequest(ignite, "offline-projection-no-local", 60))).owner
        store.subscribe(noLocalTarget, listOf(
            SubscriptionRecord("offline-projection-no-local:self/topic", noLocalTarget.clientId, "self/topic", 2,
                noLocalTarget.nodeId, "self", noLocal = true, sessionOwner = noLocalTarget, subscriptionIdentifier = 9),
            SubscriptionRecord("offline-projection-no-local:self/#", noLocalTarget.clientId, "self/#", 1,
                noLocalTarget.nodeId, "self", sessionOwner = noLocalTarget, subscriptionIdentifier = 11)
        ))
        store.disconnect(noLocalTarget)
        store.completeDisconnection(noLocalTarget, clock.millis())
        val selfPublication = releasedDeliveryWork(store, clock, selfSource, "self/topic").copy(
            sourceOwner = selfSource.copy(clientId = noLocalTarget.clientId))
        assertEquals(listOf(PublicationDeliveryTarget(noLocalTarget.clientId, noLocalTarget.sessionId, 1, false, listOf(11))),
            store.projectOfflinePublicationTargets(selfPublication, listOf(SessionIdentity(noLocalTarget.clientId, noLocalTarget.sessionId))))
    }

    @Test
    fun `offline persistent QoS 2 acceptance assigns outbound packet identity and deduplicates completion`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "offline-qos2-accept-source", 60))).owner
        val target = store.activate(store.beginConnect(sessionRequest(ignite, "offline-qos2-accept-target", 60))).owner
        store.subscribe(target, listOf(
            SubscriptionRecord("offline-qos2-accept-target:offline/topic", target.clientId, "offline/topic", 2,
                target.nodeId, "offline", retainAsPublished = true, sessionOwner = target, subscriptionIdentifier = 17)
        ))
        store.disconnect(target)
        store.completeDisconnection(target, clock.millis())
        val publication = releasedDeliveryWork(store, clock, source, "offline/topic")
        val deliveryTarget = PublicationDeliveryTarget(target.clientId, target.sessionId, 2, false, listOf(17))
        assertEquals(listOf(deliveryTarget),
            store.preparePublicationDeliveries(publication, listOf(deliveryTarget), "shard:acceptance-node"))

        assertEquals(PublicationDeliveryResult.ACCEPTED,
            store.acceptPublicationDelivery(publication, deliveryTarget, null, null))
        assertEquals(PublicationDeliveryResult.ALREADY_ACCEPTED,
            store.acceptPublicationDelivery(publication, deliveryTarget, null, null))
        assertTrue(store.completePublication(publication, clock.millis()))

        val resumed = store.activate(store.beginConnect(sessionRequest(ignite, target.clientId, 60)))
        val outbound = resumed.snapshot.outbound.single()
        assertEquals("offline/topic", outbound.message.topicName())
        assertEquals(InflightStatus.WAITING_FOR_PUBREC, outbound.status)
        assertEquals(MqttQoS.EXACTLY_ONCE, outbound.effectiveQos)
        assertEquals(PublicationDeliveryIdentity(publication.publicationId, target.clientId, target.sessionId),
            outbound.deliveryIdentity)
        assertEquals("offline", outbound.message.payload().toString())
        assertFalse(outbound.message.isRetain)
        assertTrue(outbound.message.messageId() in 1..65535)
    }

    @Test
    fun `offline persistent QoS 2 retries capacity and reclaims expired unsent outbound`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock, maxOutboundBytesPerSession = 512)
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "offline-qos2-capacity-source", 60))).owner
        val target = store.activate(store.beginConnect(sessionRequest(ignite, "offline-qos2-capacity-target", 60))).owner
        store.subscribe(target, listOf(
            SubscriptionRecord("offline-qos2-capacity-target:offline/capacity", target.clientId, "offline/capacity", 2,
                target.nodeId, "offline", sessionOwner = target)
        ))
        val expiration = clock.millis() + 500
        store.saveInflight(target, InflightDirection.OUTBOUND, InflightMessage(
            1,
            MqttPublishMessage.create(1, MqttQoS.EXACTLY_ONCE, false, false, "occupied",
                Buffer.buffer(ByteArray(400)), MqttProperties()),
            MqttQoS.EXACTLY_ONCE, "occupied", status = InflightStatus.WAITING_FOR_FIRST_SEND,
            expiresAtMillis = expiration))
        store.disconnect(target)
        store.completeDisconnection(target, clock.millis())
        val publication = releasedDeliveryWork(store, clock, source, "offline/capacity", payload = ByteArray(100))
        val deliveryTarget = PublicationDeliveryTarget(target.clientId, target.sessionId, 2, false)
        assertEquals(listOf(deliveryTarget),
            store.preparePublicationDeliveries(publication, listOf(deliveryTarget), "shard:acceptance-node"))

        assertEquals(PublicationDeliveryResult.RETRY,
            store.acceptPublicationDelivery(publication, deliveryTarget, null, null))
        assertFalse(store.completePublication(publication, clock.millis()),
            "The capacity refusal must not record target progress")
        clock.setMillis(expiration)

        assertEquals(PublicationDeliveryResult.ACCEPTED,
            store.acceptPublicationDelivery(publication, deliveryTarget, null, null))
        assertTrue(store.completePublication(publication, clock.millis()))
        val resumed = store.activate(store.beginConnect(sessionRequest(ignite, target.clientId, 60)))
        val outbound = resumed.snapshot.outbound.single()
        assertEquals(InflightStatus.WAITING_FOR_PUBREC, outbound.status)
        assertEquals(PublicationDeliveryIdentity(publication.publicationId, target.clientId, target.sessionId),
            outbound.deliveryIdentity)
        assertEquals(100, outbound.message.payload().length())
    }

    @Test
    fun `offline persistent QoS 2 rejects expired and zero expiry MQTT311 targets`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "offline-qos2-skip-source", 60))).owner
        val clean = store.activate(store.beginConnect(sessionRequest(ignite, "offline-qos2-clean-target", 0, protocol = 4)
            .copy(cleanStart = true))).owner
        store.subscribe(clean, listOf(
            SubscriptionRecord("offline-qos2-clean-target:offline/skip", clean.clientId, "offline/skip", 2,
                clean.nodeId, "offline", sessionOwner = clean)
        ))
        store.disconnect(clean)
        store.completeDisconnection(clean, clock.millis())
        val expired = store.activate(store.beginConnect(sessionRequest(ignite, "offline-qos2-expired-target", 1))).owner
        store.subscribe(expired, listOf(
            SubscriptionRecord("offline-qos2-expired-target:offline/skip", expired.clientId, "offline/skip", 2,
                expired.nodeId, "offline", sessionOwner = expired)
        ))
        store.disconnect(expired)
        store.completeDisconnection(expired, clock.millis())
        clock.setMillis(clock.millis() + 2_000)
        val publication = releasedDeliveryWork(store, clock, source, "offline/skip")
        assertEquals(emptyList<PublicationDeliveryTarget>(), store.projectOfflinePublicationTargets(publication,
            listOf(SessionIdentity(clean.clientId, clean.sessionId), SessionIdentity(expired.clientId, expired.sessionId))))

        for (target in listOf(
            PublicationDeliveryTarget(clean.clientId, clean.sessionId, 2, false),
            PublicationDeliveryTarget(expired.clientId, expired.sessionId, 2, false)
        )) {
            store.preparePublicationDeliveries(publication, listOf(target), "shard:${target.clientId}")
            assertEquals(PublicationDeliveryResult.SKIPPED,
                store.acceptPublicationDelivery(publication, target, null, null))
        }
        assertTrue(store.completePublication(publication, clock.millis()))
    }

    @Test
    fun `offline persistent QoS 2 outbound survives storage reopen`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "offline-qos2-reopen-source", 60))).owner
        val target = store.activate(store.beginConnect(sessionRequest(ignite, "offline-qos2-reopen-target", 60))).owner
        store.subscribe(target, listOf(
            SubscriptionRecord("offline-qos2-reopen-target:offline/reopen", target.clientId, "offline/reopen", 2,
                target.nodeId, "offline", sessionOwner = target)
        ))
        store.disconnect(target)
        store.completeDisconnection(target, clock.millis())
        val publication = releasedDeliveryWork(store, clock, source, "offline/reopen")
        val deliveryTarget = PublicationDeliveryTarget(target.clientId, target.sessionId, 2, false)
        store.preparePublicationDeliveries(publication, listOf(deliveryTarget), "shard:acceptance-node")
        assertEquals(PublicationDeliveryResult.ACCEPTED,
            store.acceptPublicationDelivery(publication, deliveryTarget, null, null))
        assertTrue(store.completePublication(publication, clock.millis()))

        val reopened = storage(ignite, clock)
        val resumed = reopened.activate(reopened.beginConnect(sessionRequest(ignite, target.clientId, 60)))
        assertTrue(resumed.sessionPresent)
        val outbound = resumed.snapshot.outbound.single()
        assertEquals(InflightStatus.WAITING_FOR_PUBREC, outbound.status)
        assertEquals(PublicationDeliveryIdentity(publication.publicationId, target.clientId, target.sessionId),
            outbound.deliveryIdentity)
    }

    @Test
    fun `durable delivery retries byte exhaustion and duplicate acceptance never charges twice`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock, maxOutboundBytesPerSession = 512)
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "byte-delivery-source", 60))).owner
        val owner = store.activate(store.beginConnect(sessionRequest(ignite, "byte-delivery-target", 60))).owner
        val work = releasedDeliveryWork(store, clock, source)
        val target = PublicationDeliveryTarget(owner.clientId, owner.sessionId, 1, false)
        assertEquals(listOf(target), store.preparePublicationDeliveries(work, listOf(target)))
        val occupied = outboundByteFixture(1, ByteArray(400))
        store.saveInflight(owner, InflightDirection.OUTBOUND, occupied)
        val candidate = deliveryOutbound(work, target, 2)

        assertEquals(PublicationDeliveryResult.RETRY, store.acceptPublicationDelivery(work, target, owner, candidate))
        assertEquals(listOf(target), store.preparePublicationDeliveries(work, emptyList()))
        assertFalse(store.completePublication(work, clock.millis()))
        assertEquals(listOf(1), store.snapshot(owner).outbound.map { it.messageId })
        assertEquals(JsonPublishMessage.from(occupied.message),
            JsonPublishMessage.from(store.snapshot(owner).outbound.single().message))

        assertTrue(store.removeInflight(owner, InflightDirection.OUTBOUND, 1))
        assertEquals(PublicationDeliveryResult.ACCEPTED, store.acceptPublicationDelivery(work, target, owner, candidate))
        assertEquals(PublicationDeliveryResult.ALREADY_ACCEPTED, store.acceptPublicationDelivery(work, target, owner, candidate))
        val accepted = store.snapshot(owner).outbound.single()
        assertEquals(2, accepted.messageId)
        assertEquals(candidate.deliveryIdentity, accepted.deliveryIdentity)
        assertEquals(JsonPublishMessage.from(candidate.message), JsonPublishMessage.from(accepted.message))
        assertTrue(store.removeInflight(owner, InflightDirection.OUTBOUND, 2))
        assertEquals(PublicationDeliveryResult.ALREADY_ACCEPTED, store.acceptPublicationDelivery(work, target, owner, candidate))
        assertTrue(store.snapshot(owner).outbound.isEmpty())

        // This ordinary publication occupies the whole 512-byte budget after the durable ACK.
        val wholeBudget = outboundByteFixture(3, ByteArray(446))
        store.saveInflight(owner, InflightDirection.OUTBOUND, wholeBudget)
        assertEquals(PublicationDeliveryResult.ALREADY_ACCEPTED, store.acceptPublicationDelivery(work, target, owner, candidate))
        assertThrows(SessionOutboundCapacityExceededException::class.java) {
            store.saveInflight(owner, InflightDirection.OUTBOUND, outboundByteFixture(4, byteArrayOf()))
        }
        assertEquals(listOf(3), store.snapshot(owner).outbound.map { it.messageId })
        assertEquals(emptyList<PublicationDeliveryTarget>(), store.preparePublicationDeliveries(work, emptyList()))
        assertTrue(store.completePublication(work, clock.millis()))
    }

    @Test
    fun `final outbound rollback shrink and retired cleanup preserve the current session budget`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock, maxOutboundBytesPerSession = 134)
        val owner = store.activate(store.beginConnect(sessionRequest(ignite, "byte-final-snapshot", 60))).owner
        val first = outboundByteFixture(1)
        val second = outboundByteFixture(2)
        store.saveInflight(owner, InflightDirection.OUTBOUND, first)
        store.saveInflight(owner, InflightDirection.OUTBOUND, second)
        assertThrows(SessionOutboundCapacityExceededException::class.java) {
            store.disconnect(owner, listOf(first, second, outboundByteFixture(3)))
        }
        val unchanged = store.snapshot(owner)
        assertTrue(unchanged.online, "An excess final snapshot must not begin disconnection")
        assertEquals(owner, unchanged.owner)
        assertEquals(listOf(first, second).map { JsonPublishMessage.from(it.message) }.toSet(),
            unchanged.outbound.map { JsonPublishMessage.from(it.message) }.toSet())

        val shrunk = outboundByteFixture(1, byteArrayOf())
        store.disconnect(owner, listOf(shrunk))
        store.completeDisconnection(owner, clock.millis())
        val reopened = storage(ignite, clock, maxOutboundBytesPerSession = 134)
        val restored = reopened.activate(reopened.beginConnect(sessionRequest(ignite, owner.clientId, 60)))
        assertTrue(restored.sessionPresent)
        assertEquals(owner.sessionId, restored.owner.sessionId)
        assertEquals(JsonPublishMessage.from(shrunk.message),
            JsonPublishMessage.from(restored.snapshot.outbound.single().message))
        reopened.saveInflight(restored.owner, InflightDirection.OUTBOUND, second)
        assertThrows(SessionOutboundCapacityExceededException::class.java) {
            reopened.saveInflight(restored.owner, InflightDirection.OUTBOUND, outboundByteFixture(3, byteArrayOf()))
        }

        reopened.disconnect(restored.owner)
        reopened.completeDisconnection(restored.owner, clock.millis())
        val replacement = reopened.activate(reopened.beginConnect(
            sessionRequest(ignite, owner.clientId, 60).copy(cleanStart = true)))
        assertFalse(replacement.sessionPresent)
        assertNotEquals(owner.sessionId, replacement.owner.sessionId)
        assertTrue(replacement.snapshot.outbound.isEmpty())
        reopened.saveInflight(replacement.owner, InflightDirection.OUTBOUND, first)
        reopened.saveInflight(replacement.owner, InflightDirection.OUTBOUND, second)
        repeat(2) { page ->
            val reader = storage(ignite, clock, maxOutboundBytesPerSession = 134)
            val cleanup = reader.cleanupRetiredSession(owner.clientId, owner.sessionId, 1)
            assertEquals(1, cleanup.processedRecords)
            assertEquals(1, cleanup.removedRecords)
            assertEquals(page == 1, cleanup.complete)
            assertEquals(setOf(1, 2), reader.snapshot(replacement.owner).outbound.map { it.messageId }.toSet())
            assertThrows(SessionOutboundCapacityExceededException::class.java) {
                reader.saveInflight(replacement.owner, InflightDirection.OUTBOUND, outboundByteFixture(3))
            }
        }
        val repeated = reopened.cleanupRetiredSession(owner.clientId, owner.sessionId, 1)
        assertTrue(repeated.complete)
        assertEquals(0, repeated.processedRecords)
        assertEquals(0, repeated.removedRecords)
        assertThrows(SessionOutboundCapacityExceededException::class.java) {
            reopened.saveInflight(replacement.owner, InflightDirection.OUTBOUND, outboundByteFixture(3))
        }
    }

    @Test
    fun `offline import rejects excess bytes atomically and first connection retains imported byte occupancy`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock, maxOutboundBytesPerSession = 134)
        val request = OfflineSessionImport("outbound-byte-import", "ab".repeat(32),
            ClientRecord("outbound-byte-import-device", false, lastLoginAt = 1000),
            "outbound-byte-import-session", 5, 0xFFFFFFFFL, clock.millis(), true,
            outbound = listOf(outboundByteFixture(1), outboundByteFixture(2), outboundByteFixture(3)))
        val names = ignite.cacheNames().toSet()
        val before = rawImportVerificationState(ignite)

        assertThrows(SessionOutboundCapacityExceededException::class.java) { store.importOfflineSession(request) }
        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals(before, rawImportVerificationState(ignite))
        assertNull(store.getClient(request.client.id))

        val corrected = request.copy(outbound = request.outbound.take(2))
        val receipt = store.importOfflineSession(corrected)
        assertEquals(receipt, store.verifyOfflineSessionImport(corrected))
        val reader = storage(ignite, clock, maxOutboundBytesPerSession = 134)
        assertEquals(receipt, reader.importOfflineSession(corrected))
        assertNull(requireNotNull(reader.getClient(corrected.client.id)).sessionOwner)
        val restored = reader.activate(reader.beginConnect(sessionRequest(ignite, corrected.client.id, 0xFFFFFFFFL)))
        assertTrue(restored.sessionPresent)
        assertEquals(corrected.sessionId, restored.owner.sessionId)
        assertEquals(corrected.outbound.map { JsonPublishMessage.from(it.message) }.toSet(),
            restored.snapshot.outbound.map { JsonPublishMessage.from(it.message) }.toSet())
        assertThrows(SessionOutboundCapacityExceededException::class.java) {
            reader.saveInflight(restored.owner, InflightDirection.OUTBOUND, outboundByteFixture(3))
        }
        assertTrue(reader.removeInflight(restored.owner, InflightDirection.OUTBOUND, 1))
        reader.saveInflight(restored.owner, InflightDirection.OUTBOUND, outboundByteFixture(3))
        assertEquals(setOf(2, 3), reader.snapshot(restored.owner).outbound.map { it.messageId }.toSet())
    }

    @ParameterizedTest(name = "outbound byte literal boundary {0}")
    @ValueSource(strings = ["ascii", "utf8-topic", "utf8-property"])
    fun `competing outbound writers respect literal UTF8 and property byte boundaries`(boundary: String): Unit = withIgnite { ignite ->
        val limit = when (boundary) {
            "ascii" -> 67L
            "utf8-topic" -> 71L
            "utf8-property" -> 89L
            else -> error("Unknown outbound byte boundary: $boundary")
        }
        val topic = if (boundary == "utf8-topic") "中" else "a"
        val actualTopic = if (boundary == "utf8-topic") "文" else "a"
        val properties = MqttProperties().apply {
            if (boundary == "utf8-property") add(MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.CONTENT_TYPE.value(), "中"))
        }
        val first = storage(ignite, maxOutboundBytesPerSession = limit)
        val second = storage(ignite, maxOutboundBytesPerSession = limit)
        val owner = first.activate(first.beginConnect(sessionRequest(ignite, "competing-byte-$boundary", 60))).owner
        val candidates = listOf(1, 2).map { outboundByteFixture(it, topic = topic,
            actualTopic = actualTopic, properties = properties) }
        assertThrows(SessionOutboundCapacityExceededException::class.java) {
            first.saveInflight(owner, InflightDirection.OUTBOUND,
                outboundByteFixture(3, byteArrayOf(0, 1), topic, actualTopic, properties))
        }
        assertTrue(first.snapshot(owner).outbound.isEmpty())

        val ready = CountDownLatch(2)
        val start = CountDownLatch(1)
        val accepted = Executors.newFixedThreadPool(2).use { executor ->
            val attempts = listOf(first, second).mapIndexed { index, repository ->
                executor.submit<Boolean> {
                    ready.countDown()
                    check(start.await(5, TimeUnit.SECONDS)) { "Concurrent outbound writers were not released" }
                    try {
                        repository.saveInflight(owner, InflightDirection.OUTBOUND, candidates[index])
                        true
                    } catch (_: SessionOutboundCapacityExceededException) {
                        false
                    }
                }
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS), "Both independent repositories must reach the admission race")
            start.countDown()
            attempts.map { it.get(5, TimeUnit.SECONDS) }
        }
        assertEquals(1, accepted.count { it }, "Only one writer may consume the single-record budget")
        val winner = candidates[accepted.indexOf(true)]
        val loser = candidates[accepted.indexOf(false)]
        val stored = first.snapshot(owner).outbound.single()
        assertEquals(winner.messageId, stored.messageId)
        assertEquals(actualTopic, stored.actualTopic)
        assertEquals(JsonPublishMessage.from(winner.message), JsonPublishMessage.from(stored.message))
        assertTrue(second.removeInflight(owner, InflightDirection.OUTBOUND, winner.messageId))
        second.saveInflight(owner, InflightDirection.OUTBOUND, loser)
        assertEquals(JsonPublishMessage.from(loser.message),
            JsonPublishMessage.from(first.snapshot(owner).outbound.single().message))
    }

    @ParameterizedTest(name = "outbound storage opening protection {0}")
    @ValueSource(strings = ["version7-header", "version7-control", "version7-orphan-control", "zero", "negative", "mismatch"])
    fun `storage opening rejects old writer schema invalid byte policy and cross instance mismatch without mutation`(
        protection: String
    ): Unit = withIgnite { ignite ->
        if (protection == "zero" || protection == "negative") {
            val names = ignite.cacheNames().toSet()
            val before = rawImportVerificationState(ignite)
            val failure = assertThrows(IllegalArgumentException::class.java) {
                storage(ignite, maxOutboundBytesPerSession = if (protection == "zero") 0 else -1)
            }
            assertTrue(failure.message.orEmpty().contains("maxOutboundBytesPerSession"))
            assertEquals(names, ignite.cacheNames().toSet())
            assertEquals(before, rawImportVerificationState(ignite))
            return@withIgnite
        }
        val clock = AdjustableSessionClock()
        val initialLimit = if (protection == "mismatch") 134L else 67L
        val store = storage(ignite, clock, maxOutboundBytesPerSession = initialLimit)
        val owner = store.activate(store.beginConnect(sessionRequest(ignite, "old-byte-policy-owner", 60))).owner
        store.saveInflight(owner, InflightDirection.OUTBOUND, outboundByteFixture(1))
        val work = releasedDeliveryWork(store, clock, owner)
        val reopened = storage(ignite, clock, maxOutboundBytesPerSession = initialLimit)
        assertEquals(listOf(1), reopened.snapshot(owner).outbound.map { it.messageId })
        when (protection) {
            "version7-header" -> {
                val headers = ignite.cache<String, Any>(IgniteOwnedSessionStorage.HEADER_CACHE_NAME)
                    .withKeepBinary<String, BinaryObject>()
                val header = checkNotNull(headers.get(owner.clientId))
                assertEquals(LegacySessionMigrationGuard.SCHEMA_VERSION, header.field<Int>("writerVersion"))
                headers.put(owner.clientId, header.toBuilder().setField("writerVersion", 7).build())
            }
            "version7-control", "version7-orphan-control" -> {
                val publications = ignite.cache<Any, Any>(IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME)
                    .withKeepBinary<BinaryObject, BinaryObject>()
                val control = publications.query(org.apache.ignite.cache.query.ScanQuery<BinaryObject, BinaryObject>())
                    .use { cursor -> cursor.single {
                        it.value.type().typeName() == "com.wind.taiyi.storage.ignite.PublicationQuotaConfiguration"
                    } }
                assertEquals(LegacySessionMigrationGuard.SCHEMA_VERSION, control.value.field<Int>("writerVersion"))
                publications.put(control.key, control.value.toBuilder().setField("writerVersion", 7).build())
                if (protection == "version7-orphan-control") {
                    val headers = ignite.cache<String, Any>(IgniteOwnedSessionStorage.HEADER_CACHE_NAME)
                    assertTrue(headers.remove(owner.clientId))
                    assertEquals(0, headers.size())
                    assertEquals(1, ignite.cache<Any, Any>(IgniteOwnedSessionStorage.RECEIPT_CACHE_NAME).size())
                    val persisted = publications.query(org.apache.ignite.cache.query.ScanQuery<BinaryObject, BinaryObject>())
                        .use { cursor -> cursor.single {
                            it.value.type().typeName() == "com.wind.taiyi.storage.ignite.StoredPublication"
                        }.value }
                    assertEquals(work.publicationId, persisted.field<String>("publicationId"))
                }
            }
            "mismatch" -> Unit
            else -> error("Unknown outbound storage opening protection: $protection")
        }
        val names = ignite.cacheNames().toSet()
        val before = rawImportVerificationState(ignite)
        val failure = assertThrows(IllegalStateException::class.java) {
            storage(ignite, clock, maxOutboundBytesPerSession = if (protection == "mismatch") 133 else 67)
        }
        val diagnostic = when (protection) {
            "version7-header" -> "incompatible session header"
            "mismatch" -> "maxOutboundBytesPerSession"
            else -> "schema"
        }
        assertTrue(failure.message.orEmpty().contains(diagnostic))
        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals(before, rawImportVerificationState(ignite))
        if (protection == "mismatch") {
            assertEquals(listOf(1), storage(ignite, clock, maxOutboundBytesPerSession = initialLimit)
                .snapshot(owner).outbound.map { it.messageId })
            assertEquals(before, rawImportVerificationState(ignite))
        }
    }

    @Test
    fun `increasing the outbound byte policy unblocks oversized durable work without readmitting progress`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock, maxOutboundBytesPerSession = 512)
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "expand-byte-source", 60))).owner
        val owner = store.activate(store.beginConnect(sessionRequest(ignite, "expand-byte-target", 60))).owner
        val receipt = store.receiveInboundQos2(source, 11,
            JsonPublishMessage(11, 2, false, false, "a", ByteArray(600)), PublicationExtensions.EMPTY)
        store.releaseInboundQos2(source, 11, receipt.exchangeId)
        val work = claimDeliveryWork(store, clock)
        val target = PublicationDeliveryTarget(owner.clientId, owner.sessionId, 1, false)
        assertEquals(listOf(target), store.preparePublicationDeliveries(work, listOf(target)))
        val candidate = deliveryOutbound(work, target, 2)
        assertEquals(PublicationDeliveryResult.RETRY, store.acceptPublicationDelivery(work, target, owner, candidate))
        assertEquals(listOf(target), store.preparePublicationDeliveries(work, emptyList()))
        assertTrue(store.snapshot(owner).outbound.isEmpty())

        val expanded = storage(ignite, clock, maxOutboundBytesPerSession = 1024)
        assertEquals(listOf(target), expanded.preparePublicationDeliveries(work, emptyList()))
        assertTrue(expanded.snapshot(owner).outbound.isEmpty())
        val names = ignite.cacheNames().toSet()
        val before = rawImportVerificationState(ignite)
        listOf(512L, 768L).forEach { lowered ->
            assertThrows(IllegalStateException::class.java) {
                storage(ignite, clock, maxOutboundBytesPerSession = lowered)
            }
            assertEquals(names, ignite.cacheNames().toSet())
            assertEquals(before, rawImportVerificationState(ignite),
                "A smaller policy must be refused even while all target headers have zero outbound bytes")
        }
        assertEquals(PublicationDeliveryResult.ACCEPTED, expanded.acceptPublicationDelivery(work, target, owner, candidate))
        assertEquals(PublicationDeliveryResult.ALREADY_ACCEPTED, expanded.acceptPublicationDelivery(work, target, owner, candidate))
        val accepted = expanded.snapshot(owner).outbound.single()
        assertEquals(candidate.deliveryIdentity, accepted.deliveryIdentity)
        assertEquals(JsonPublishMessage.from(candidate.message), JsonPublishMessage.from(accepted.message))
        assertTrue(expanded.removeInflight(owner, InflightDirection.OUTBOUND, 2))
        assertEquals(PublicationDeliveryResult.ALREADY_ACCEPTED, expanded.acceptPublicationDelivery(work, target, owner, candidate))
        val wholeBudget = outboundByteFixture(3, ByteArray(958))
        expanded.saveInflight(owner, InflightDirection.OUTBOUND, wholeBudget)
        assertEquals(JsonPublishMessage.from(wholeBudget.message),
            JsonPublishMessage.from(expanded.snapshot(owner).outbound.single().message))
        assertThrows(SessionOutboundCapacityExceededException::class.java) {
            expanded.saveInflight(owner, InflightDirection.OUTBOUND, outboundByteFixture(4, byteArrayOf()))
        }
        assertEquals(emptyList<PublicationDeliveryTarget>(), expanded.preparePublicationDeliveries(work, emptyList()))
        assertTrue(expanded.completePublication(work, clock.millis()))
    }

    @Test
    fun `frozen delivery progress survives target ACK source replacement and exact claim retry`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val capacity = PublicationCapacityConfig(maxDeliveryTargetSlots = 128)
        val store = storage(ignite, clock, capacity)
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "delivery-source", 60))).owner
        val a = store.activate(store.beginConnect(sessionRequest(ignite, "delivery-a", 60))).owner
        val b = store.activate(store.beginConnect(sessionRequest(ignite, "delivery-b", 60))).owner
        val work = releasedDeliveryWork(store, clock, source)
        val identifiers = mutableListOf(7, 8)
        val targetA = PublicationDeliveryTarget(a.clientId, a.sessionId, 1, false)
        val targetB = PublicationDeliveryTarget(b.clientId, b.sessionId, 2, true, identifiers)
        assertFalse(store.completePublication(work, clock.millis()), "Unprepared work must not complete")
        val frozen = requireNotNull(store.preparePublicationDeliveries(work, listOf(targetA, targetB)))
        identifiers.add(9)
        assertEquals(listOf(7, 8), frozen[1].subscriptionIdentifiers)
        assertFalse(store.completePublication(work, clock.millis()), "A pending target must prevent completion")
        val messageA = deliveryOutbound(work, frozen[0], 101)
        assertEquals(PublicationDeliveryResult.ACCEPTED, store.acceptPublicationDelivery(work, frozen[0], a, messageA))
        assertEquals(messageA.deliveryIdentity, store.getInflight(a, InflightDirection.OUTBOUND, 101)?.deliveryIdentity)
        assertTrue(store.removeInflight(a, InflightDirection.OUTBOUND, 101))
        assertEquals(PublicationDeliveryResult.ALREADY_ACCEPTED, store.acceptPublicationDelivery(work, frozen[0], a, messageA))
        assertNull(store.getInflight(a, InflightDirection.OUTBOUND, 101), "ACK must not erase the source's deduplication progress")

        // The publisher can disappear or acquire an unrelated Session while its work remains independent.
        store.disconnect(source)
        store.completeDisconnection(source, clock.millis())
        val replacementSource = store.activate(store.beginConnect(sessionRequest(ignite, source.clientId, 60).copy(cleanStart = true))).owner
        assertTrue(store.failPublication(work, clock.millis(), clock.millis()))
        val reopened = storage(ignite, clock, capacity)
        val retried = claimDeliveryWork(reopened, clock)
        assertNull(reopened.preparePublicationDeliveries(work, emptyList()))
        assertEquals(PublicationDeliveryResult.STALE,
            reopened.acceptPublicationDelivery(work, frozen[1], b, deliveryOutbound(work, frozen[1], 102)))
        assertEquals(listOf(frozen[1]), reopened.preparePublicationDeliveries(retried, emptyList()),
            "Retries must ignore changed subscriptions and keep the first plan")

        store.disconnect(b)
        store.completeDisconnection(b, clock.millis())
        assertEquals(PublicationDeliveryResult.RETRY, reopened.acceptPublicationDelivery(retried, frozen[1], b, null))
        val bRestored = reopened.activate(reopened.beginConnect(sessionRequest(ignite, b.clientId, 60)))
        assertTrue(bRestored.sessionPresent)
        assertEquals(PublicationDeliveryResult.RETRY, reopened.acceptPublicationDelivery(retried, frozen[1], b, null))
        val messageB = deliveryOutbound(retried, frozen[1], 103)
        assertEquals(PublicationDeliveryResult.ACCEPTED,
            reopened.acceptPublicationDelivery(retried, frozen[1], bRestored.owner, messageB))
        assertTrue(reopened.completePublication(retried, clock.millis()))
        assertNull(reopened.preparePublicationDeliveries(retried, emptyList()))
        reopened.saveInflight(bRestored.owner, InflightDirection.OUTBOUND, messageB.copy(retryCount = 1))
        assertEquals(1, reopened.getInflight(bRestored.owner, InflightDirection.OUTBOUND, 103)?.retryCount,
            "Outbound replay remains legal after the source work and progress are cleaned")
        assertTrue(reopened.removeInflight(bRestored.owner, InflightDirection.OUTBOUND, 103))
        assertThrows(IllegalStateException::class.java) {
            reopened.saveInflight(bRestored.owner, InflightDirection.OUTBOUND, messageB)
        }
        val next = releasedDeliveryWork(reopened, clock, replacementSource)
        assertEquals(frozen, reopened.preparePublicationDeliveries(next, frozen),
            "Completion must return both target slots to this two-target pool")
    }

    @Test
    fun `disconnect preserves accepted delivery after unknown commit and never admits an unaccepted snapshot candidate`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "unknown-commit-source", 60))).owner
        val acceptedOwner = store.activate(store.beginConnect(sessionRequest(ignite, "unknown-commit-accepted", 60))).owner
        val rejectedOwner = store.activate(store.beginConnect(sessionRequest(ignite, "unknown-commit-rejected", 60))).owner
        val work = releasedDeliveryWork(store, clock, source)
        val accepted = PublicationDeliveryTarget(acceptedOwner.clientId, acceptedOwner.sessionId, 1, false)
        val rejected = PublicationDeliveryTarget(rejectedOwner.clientId, rejectedOwner.sessionId, 1, false)
        store.preparePublicationDeliveries(work, listOf(accepted, rejected))
        val durable = deliveryOutbound(work, accepted, 201)
        val candidate = deliveryOutbound(work, rejected, 202)
        assertEquals(PublicationDeliveryResult.ACCEPTED, store.acceptPublicationDelivery(work, accepted, acceptedOwner, durable))
        assertThrows(IllegalStateException::class.java) {
            store.saveInflight(rejectedOwner, InflightDirection.OUTBOUND, candidate)
        }
        assertThrows(IllegalStateException::class.java) {
            store.saveInflight(acceptedOwner, InflightDirection.OUTBOUND, durable.copy(deliveryIdentity = null))
        }

        store.disconnect(acceptedOwner, emptyList())
        store.disconnect(rejectedOwner, listOf(candidate))
        store.completeDisconnection(acceptedOwner, clock.millis())
        store.completeDisconnection(rejectedOwner, clock.millis())
        val acceptedRestored = store.activate(store.beginConnect(sessionRequest(ignite, acceptedOwner.clientId, 60)))
        val rejectedRestored = store.activate(store.beginConnect(sessionRequest(ignite, rejectedOwner.clientId, 60)))
        assertEquals(listOf(durable.deliveryIdentity), acceptedRestored.snapshot.outbound.map { it.deliveryIdentity })
        assertTrue(rejectedRestored.snapshot.outbound.isEmpty())
        assertEquals(listOf(rejected), store.preparePublicationDeliveries(work, emptyList()))
        assertFalse(store.completePublication(work, clock.millis()))
    }

    @ParameterizedTest(name = "disconnect outbound order includes accepted delivery={0}")
    @ValueSource(booleans = [false, true])
    fun `disconnect preserves mixed normal and durable outbound order after owner replacement`(
        includeDurableInSnapshot: Boolean
    ): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "mixed-order-source", 60))).owner
        val owner = store.activate(store.beginConnect(sessionRequest(ignite, "mixed-order-target", 60))).owner
        val createdAt = 1_700_000_000_000L
        val first = inflightFixture(InflightDirection.OUTBOUND).copy(
            messageId = 30, createdAt = createdAt, lastSendAt = createdAt + 30, retryCount = 0)
        val last = inflightFixture(InflightDirection.OUTBOUND).copy(
            messageId = 10, createdAt = createdAt, lastSendAt = createdAt + 10, retryCount = 0)
        store.saveInflight(owner, InflightDirection.OUTBOUND, first)
        val work = releasedDeliveryWork(store, clock, source)
        val target = PublicationDeliveryTarget(owner.clientId, owner.sessionId, 1, false)
        assertEquals(listOf(target), store.preparePublicationDeliveries(work, listOf(target)))
        val durable = deliveryOutbound(work, target, 20).copy(
            createdAt = createdAt, lastSendAt = createdAt + 20, status = InflightStatus.WAITING_FOR_PUBACK)
        assertEquals(PublicationDeliveryResult.ACCEPTED, store.acceptPublicationDelivery(work, target, owner, durable))
        store.saveInflight(owner, InflightDirection.OUTBOUND, last)
        assertEquals(listOf(30, 20, 10), store.snapshot(owner).outbound.map { it.messageId })

        val finalFirst = first.copy(retryCount = 1, lastSendAt = createdAt + 300)
        val finalLast = last.copy(retryCount = 1, lastSendAt = createdAt + 100)
        // A lost acceptance acknowledgement may leave the committed durable delivery out of runtime state.
        val finalOutbound = if (includeDurableInSnapshot) listOf(finalFirst, durable, finalLast)
            else listOf(finalFirst, finalLast)
        store.disconnect(owner, finalOutbound)
        store.completeDisconnection(owner, clock.millis())

        val reopened = storage(ignite, clock)
        val restored = reopened.activate(reopened.beginConnect(sessionRequest(ignite, owner.clientId, 60)))
        assertTrue(restored.sessionPresent)
        assertEquals(owner.sessionId, restored.owner.sessionId)
        assertTrue(restored.owner.epoch > owner.epoch)
        assertNotEquals(owner.connectionId, restored.owner.connectionId)
        val outbound = reopened.snapshot(restored.owner).outbound
        assertEquals(listOf(30, 20, 10), restored.snapshot.outbound.map { it.messageId })
        assertEquals(listOf(30, 20, 10), outbound.map { it.messageId })
        assertInflightFields(finalFirst, outbound[0])
        assertInflightFields(finalLast, outbound[2])
        assertNull(outbound[0].deliveryIdentity)
        assertNull(outbound[2].deliveryIdentity)
        val accepted = outbound[1]
        assertEquals(durable.deliveryIdentity, accepted.deliveryIdentity)
        assertEquals(createdAt, accepted.createdAt)
        assertEquals(durable.lastSendAt, accepted.lastSendAt)
        assertEquals(InflightStatus.WAITING_FOR_PUBACK, accepted.status)
        assertEquals(0, accepted.retryCount)
        assertEquals(durable.actualTopic, accepted.actualTopic)
        assertEquals(MqttQoS.AT_LEAST_ONCE, accepted.effectiveQos)
        assertArrayEquals(durable.message.payload().bytes, accepted.message.payload().bytes)
    }

    @ParameterizedTest(name = "stale disconnect snapshot for durable outbound={0}")
    @ValueSource(booleans = [false, true])
    fun `disconnect cannot roll back a committed PUBREC with a stale runtime snapshot`(
        durable: Boolean
    ): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val owner = store.activate(store.beginConnect(sessionRequest(ignite, "stale-pubrec-target", 60))).owner
        val createdAt = 1_700_000_000_000L
        fun publication(packetId: Int) = InflightMessage(packetId,
            MqttPublishMessage.create(packetId, MqttQoS.EXACTLY_ONCE, false, false, "stale/pubrec",
                Buffer.buffer("stale-runtime-$packetId"), MqttProperties()),
            MqttQoS.EXACTLY_ONCE, "stale/pubrec", createdAt = createdAt, lastSendAt = createdAt + packetId,
            status = InflightStatus.WAITING_FOR_PUBREC)
        val first = if (durable) {
            val source = store.activate(store.beginConnect(sessionRequest(ignite, "stale-pubrec-source", 60))).owner
            val work = releasedDeliveryWork(store, clock, source)
            val target = PublicationDeliveryTarget(owner.clientId, owner.sessionId, 2, false)
            assertEquals(listOf(target), store.preparePublicationDeliveries(work, listOf(target)))
            val candidate = deliveryOutbound(work, target, 2).copy(createdAt = createdAt,
                lastSendAt = createdAt + 2, status = InflightStatus.WAITING_FOR_PUBREC)
            assertEquals(PublicationDeliveryResult.ACCEPTED, store.acceptPublicationDelivery(work, target, owner, candidate))
            candidate
        } else publication(2).also { store.saveInflight(owner, InflightDirection.OUTBOUND, it) }
        val second = publication(1)
        store.saveInflight(owner, InflightDirection.OUTBOUND, second)
        assertEquals(listOf(2, 1), store.snapshot(owner).outbound.map { it.messageId })
        val committed = first.copy(status = InflightStatus.WAITING_FOR_PUBCOMP,
            retryCount = first.retryCount + 1, lastSendAt = createdAt + 1_000)
        store.saveInflight(owner, InflightDirection.OUTBOUND, committed)
        assertEquals(listOf(1, 2), store.snapshot(owner).outbound.map { it.messageId })

        // Commit succeeded, but the runtime still holds the pre-PUBREC state after a lost response.
        store.disconnect(owner, listOf(first, second))
        store.completeDisconnection(owner, clock.millis())

        val reopened = storage(ignite, clock)
        val restored = reopened.activate(reopened.beginConnect(sessionRequest(ignite, owner.clientId, 60)))
        assertTrue(restored.sessionPresent)
        assertEquals(owner.sessionId, restored.owner.sessionId)
        assertTrue(restored.owner.epoch > owner.epoch)
        val outbound = reopened.snapshot(restored.owner).outbound
        assertEquals(listOf(1, 2), restored.snapshot.outbound.map { it.messageId })
        assertEquals(listOf(1, 2), outbound.map { it.messageId })
        val released = outbound.single { it.messageId == 2 }
        assertEquals(InflightStatus.WAITING_FOR_PUBCOMP, released.status)
        assertEquals(1, released.retryCount)
        assertEquals(createdAt + 1_000, released.lastSendAt)
        assertEquals(durable, released.deliveryIdentity != null)
        val waiting = outbound.single { it.messageId == 1 }
        assertEquals(InflightStatus.WAITING_FOR_PUBREC, waiting.status)
        assertEquals(0, waiting.retryCount)
        assertEquals(createdAt + 1, waiting.lastSendAt)
        assertNull(waiting.deliveryIdentity)
        assertEquals(listOf(1), outbound.filter { it.status == InflightStatus.WAITING_FOR_PUBREC }.map { it.messageId })
        assertEquals(listOf(2), outbound.filter { it.status == InflightStatus.WAITING_FOR_PUBCOMP }.map { it.messageId })
        for (expected in listOf(second, committed)) {
            val actual = outbound.single { it.messageId == expected.messageId }
            assertEquals(createdAt, actual.createdAt)
            assertEquals(expected.actualTopic, actual.actualTopic)
            assertEquals(MqttQoS.EXACTLY_ONCE, actual.effectiveQos)
            assertEquals(expected.deliveryIdentity, actual.deliveryIdentity)
            assertEquals(expected.message.messageId(), actual.message.messageId())
            assertEquals(expected.message.topicName(), actual.message.topicName())
            assertArrayEquals(expected.message.payload().bytes, actual.message.payload().bytes)
        }
    }

    @ParameterizedTest(name = "expand delivery {0}")
    @ValueSource(strings = ["maxDeliveryPlanBytes", "maxDeliveryTargetSlots"])
    fun `delivery plan capacity can expand after atomic rejection while old instances finish larger plans`(field: String): Unit = withIgnite { ignite ->
        val small = when (field) {
            "maxDeliveryPlanBytes" -> PublicationCapacityConfig(maxDeliveryPlanBytes = 64)
            else -> PublicationCapacityConfig(maxDeliveryTargetSlots = 64)
        }
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock, small)
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "plan-expand-source", 60))).owner
        val work = releasedDeliveryWork(store, clock, source)
        val targets = listOf(PublicationDeliveryTarget("absent-a", "session-a", 0, false),
            PublicationDeliveryTarget("absent-b", "session-b", 0, false))
        val failure = assertThrows(PublicationCapacityExceededException::class.java) {
            store.preparePublicationDeliveries(work, targets)
        }
        assertTrue(failure.message.orEmpty().contains(field))
        assertTrue(failure.message.orEmpty().contains("requires"))
        assertTrue(failure.message.orEmpty().contains("limit="))
        assertThrows(PublicationCapacityExceededException::class.java) {
            store.preparePublicationDeliveries(work, targets)
        }
        // Size the expanded pool from its public rejection diagnostic so this complete plan
        // fills the byte pool exactly, without inspecting a private quota or storage key.
        val expanded = if (field == "maxDeliveryPlanBytes") {
            val requiredBytes = requireNotNull(Regex("requires (\\d+) bytes").find(failure.message.orEmpty())).groupValues[1].toLong()
            small.copy(maxDeliveryPlanBytes = Math.multiplyExact(64, requiredBytes))
        } else small.copy(maxDeliveryTargetSlots = 128)
        val larger = storage(ignite, clock, expanded)
        val frozen = larger.preparePublicationDeliveries(work, targets)
        assertThrows(IllegalStateException::class.java) { storage(ignite, clock, small) }
        assertThrows(IllegalStateException::class.java) {
            storage(ignite, clock, expanded.copy(maxPendingPublications = expanded.maxPendingPublications + 64))
        }
        assertEquals(frozen, larger.preparePublicationDeliveries(work, targets), "Rejected reopening must leave the accepted plan available")
        assertEquals(frozen, store.preparePublicationDeliveries(work, emptyList()), "Existing plans do not recheck local admission limits")
        targets.forEach { assertEquals(PublicationDeliveryResult.SKIPPED, store.acceptPublicationDelivery(work, it, null, null)) }
        assertTrue(store.completePublication(work, clock.millis()))
        val next = releasedDeliveryWork(larger, clock, source)
        assertEquals(targets, larger.preparePublicationDeliveries(next, targets),
            "Completion must return the complete plan's byte and target reservation")
    }

    @Test
    fun `independent plan budget can dispatch when the pending payload bucket cannot admit another publication`(): Unit = withIgnite { ignite ->
        val capacity = PublicationCapacityConfig(maxPendingBytes = 64L * 512, maxDeliveryTargetSlots = 192)
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock, capacity)
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "full-payload-source", 60))).owner
        val publication = JsonPublishMessage(11, 2, false, false, "delivery/full", ByteArray(128))
        store.receiveInboundQos2(source, 11, publication, PublicationExtensions.EMPTY)
        assertThrows(PublicationCapacityExceededException::class.java) {
            store.receiveInboundQos2(source, 12, publication.copy(messageId = 12), PublicationExtensions.EMPTY)
        }
        store.releaseInboundQos2(source, 11)
        val work = claimDeliveryWork(store, clock)
        val targets = (1..3).map { PublicationDeliveryTarget("absent-$it-" + "x".repeat(512), "session-$it", 0, false) }
        assertEquals(targets, store.preparePublicationDeliveries(work, targets))
        targets.forEach { assertEquals(PublicationDeliveryResult.SKIPPED, store.acceptPublicationDelivery(work, it, null, null)) }
        assertTrue(store.completePublication(work, clock.millis()))
        val next = releasedDeliveryWork(store, clock, source)
        assertEquals(targets, store.preparePublicationDeliveries(next, targets), "All three target slots must be reusable")
    }

    @Test
    fun `publication expiry terminates pending frozen targets and releases the complete plan budget`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock, PublicationCapacityConfig(maxDeliveryTargetSlots = 64))
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "delivery-expiry", 60))).owner
        store.receiveInboundQos2(source, 11, JsonPublishMessage(11, 2, false, false, "delivery/expiry", byteArrayOf(1),
            JsonArray().add(JsonObject().put("id", 2).put("val", 1))), PublicationExtensions.EMPTY)
        store.releaseInboundQos2(source, 11)
        val work = claimDeliveryWork(store, clock)
        val targets = listOf(PublicationDeliveryTarget("offline", "session", 1, false))
        store.preparePublicationDeliveries(work, targets)
        assertFalse(store.completePublication(work, clock.millis()))
        val previousTime = clock.millis()
        clock.setMillis(clock.millis() + 1_000)
        assertFalse(store.completePublication(work, previousTime), "A delayed completion must not renew an expired claim using its caller's old timestamp")
        assertFalse(store.failPublication(work, clock.millis(), previousTime), "A delayed failure must not renew an expired claim using its caller's old timestamp")
        val reclaimed = claimDeliveryWork(store, clock)
        assertTrue(store.completePublication(reclaimed, clock.millis()))
        val next = releasedDeliveryWork(store, clock, source)
        assertEquals(targets, store.preparePublicationDeliveries(next, targets), "Expiry must return the only target slot")
    }

    @ParameterizedTest(name = "message expired={0}")
    @ValueSource(booleans = [false, true])
    fun `retained publication completion waits for its mutation even after message expiry`(expired: Boolean): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        IgniteRetainedMessageStorage(ignite, cacheConfig(CacheName.RETAINED_MESSAGES), clock)
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "retained-completion-source", 60))).owner
        val receivedAt = clock.millis()
        store.receiveInboundQos2(source, 11, JsonPublishMessage(11, 2, false, true, "retained/completion", byteArrayOf(1),
            JsonArray().add(JsonObject().put("id", 2).put("val", 1))), PublicationExtensions.EMPTY)
        if (expired) clock.setMillis(receivedAt + 1_000)
        store.releaseInboundQos2(source, 11)
        val work = claimDeliveryWork(store, clock)
        assertTrue(work.leaseUntilMillis > clock.millis(), "The publication claim must remain valid after advancing the message clock")
        assertEquals(emptyList<PublicationDeliveryTarget>(), store.preparePublicationDeliveries(work, emptyList()))

        assertFalse(store.completePublication(work, clock.millis()),
            "A retained mutation must be applied before completion even when its publication has expired")

        assertTrue(store.applyRetainedPublication(work))
        assertTrue(store.completePublication(work, clock.millis()),
            "Applying the retained mutation must allow completion with no pending targets")
    }

    private fun releasedDeliveryWork(
        store: IgniteOwnedSessionStorage,
        clock: Clock,
        source: SessionOwner,
        topic: String = "delivery/topic",
        retain: Boolean = false,
        payload: ByteArray = if (topic == "delivery/topic") byteArrayOf(1) else "offline".toByteArray()
    ): DurablePublication {
        store.receiveInboundQos2(source, 11, JsonPublishMessage(11, 2, false, retain, topic, payload), PublicationExtensions.EMPTY)
        store.releaseInboundQos2(source, 11)
        return claimDeliveryWork(store, clock)
    }

    @Test
    fun `new dispatch scopes recover unfinished old scope targets and share terminal identity after ACK`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val capacity = PublicationCapacityConfig(maxDeliveryTargetSlots = 256)
        val store = storage(ignite, clock, capacity)
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "scope-source", 60))).owner
        val a = store.activate(store.beginConnect(sessionRequest(ignite, "scope-a", 60))).owner
        val b = store.activate(store.beginConnect(sessionRequest(ignite, "scope-b", 60))).owner
        val work = releasedDeliveryWork(store, clock, source)
        val targetA = PublicationDeliveryTarget(a.clientId, a.sessionId, 1, false)
        val targetB = PublicationDeliveryTarget(b.clientId, b.sessionId, 1, false)
        assertEquals(listOf(targetA), store.preparePublicationDeliveries(work, listOf(targetA), "node-one"))
        assertTrue(store.failPublication(work, clock.millis(), clock.millis()))
        val recovered = claimDeliveryWork(storage(ignite, clock, capacity), clock)
        assertEquals(setOf(targetA, targetB),
            store.preparePublicationDeliveries(recovered, listOf(targetB), "node-two")?.toSet(),
            "A new dispatcher must recover old pending targets as well as freeze its own local targets")
        assertEquals(PublicationDeliveryResult.ACCEPTED,
            store.acceptPublicationDelivery(recovered, targetA, a, deliveryOutbound(recovered, targetA, 301)))
        assertTrue(store.removeInflight(a, InflightDirection.OUTBOUND, 301))
        assertEquals(listOf(targetB), store.preparePublicationDeliveries(recovered, listOf(targetA, targetB), "node-three"))
        assertEquals(PublicationDeliveryResult.ALREADY_ACCEPTED,
            store.acceptPublicationDelivery(recovered, targetA, a, deliveryOutbound(recovered, targetA, 302)))
        assertEquals(PublicationDeliveryResult.ACCEPTED,
            store.acceptPublicationDelivery(recovered, targetB, b, deliveryOutbound(recovered, targetB, 303)))
        assertTrue(store.completePublication(recovered, clock.millis()))
        val next = releasedDeliveryWork(store, clock, source)
        store.preparePublicationDeliveries(next, listOf(targetA), "node-one")
        store.preparePublicationDeliveries(next, listOf(targetB), "node-two")
        assertEquals(setOf(targetA, targetB),
            store.preparePublicationDeliveries(next, listOf(targetA, targetB), "node-three")?.toSet(),
            "Completion must return all four reservations, including identities repeated in other scopes")
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `orphan outbox without a current writer control schema fails startup even without any session header`(missingConfiguration: Boolean): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "orphan-outbox-source", 60))).owner
        releasedDeliveryWork(store, clock, source)
        val cache = requireNotNull(ignite.cache<Any, Any>(IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME))
            .withKeepBinary<BinaryObject, BinaryObject>()
        val configuration = cache.query(org.apache.ignite.cache.query.ScanQuery<BinaryObject, BinaryObject>()).use { cursor ->
            cursor.single { it.value.type().typeName() == "com.wind.taiyi.storage.ignite.PublicationQuotaConfiguration" }
        }
        if (missingConfiguration) cache.remove(configuration.key)
        else cache.put(configuration.key, configuration.value.toBuilder().setField("writerVersion", 4).build())
        ignite.cache<String, Any>(IgniteOwnedSessionStorage.HEADER_CACHE_NAME).remove(source.clientId)
        val failure = assertThrows(IllegalStateException::class.java) { storage(ignite, clock) }
        assertTrue(failure.message.orEmpty().contains("schema"))
    }

    @ParameterizedTest(name = "version 5 persisted schema in {0}")
    @ValueSource(strings = ["header", "publications"])
    fun `reopening rejects version 5 persisted session schema without changing physical data`(
        record: String
    ): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val owner = store.activate(store.beginConnect(sessionRequest(ignite, "version-five-schema-device", 60))).owner
        store.saveInflight(owner, InflightDirection.OUTBOUND, inflightFixture(InflightDirection.OUTBOUND))
        releasedDeliveryWork(store, clock, owner)
        when (record) {
            "header" -> {
                val headers = ignite.cache<String, Any>(IgniteOwnedSessionStorage.HEADER_CACHE_NAME)
                    .withKeepBinary<String, BinaryObject>()
                val header = checkNotNull(headers.get(owner.clientId))
                assertEquals(LegacySessionMigrationGuard.SCHEMA_VERSION, header.field<Int>("writerVersion"))
                headers.put(owner.clientId, header.toBuilder().setField("writerVersion", 5).build())
            }
            "publications" -> {
                val publications = ignite.cache<Any, Any>(IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME)
                    .withKeepBinary<BinaryObject, BinaryObject>()
                val control = publications.query(org.apache.ignite.cache.query.ScanQuery<BinaryObject, BinaryObject>())
                    .use { cursor -> cursor.single {
                        it.value.type().typeName() == "com.wind.taiyi.storage.ignite.PublicationQuotaConfiguration"
                    } }
                assertEquals(LegacySessionMigrationGuard.SCHEMA_VERSION, control.value.field<Int>("writerVersion"))
                publications.put(control.key, control.value.toBuilder().setField("writerVersion", 5).build())
            }
            else -> error("Unknown persisted schema fixture: $record")
        }
        val names = ignite.cacheNames().toSet()
        val before = rawImportVerificationState(ignite)

        val failure = assertThrows(IllegalStateException::class.java) { storage(ignite, clock) }

        val expectedFailure = if (record == "header") "incompatible session header" else "schema"
        assertTrue(failure.message.orEmpty().contains(expectedFailure))
        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals(before, rawImportVerificationState(ignite))
    }

    @ParameterizedTest(name = "version 6 persisted schema in {0}")
    @ValueSource(strings = ["header", "publications", "orphan-publications"])
    fun `reopening rejects version 6 retained publication schema without changing physical data`(
        record: String
    ): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val owner = store.activate(store.beginConnect(sessionRequest(ignite, "version-six-schema-device", 60))).owner
        store.saveInflight(owner, InflightDirection.OUTBOUND, inflightFixture(InflightDirection.OUTBOUND))
        val receipt = store.receiveInboundQos2(owner, 11,
            JsonPublishMessage(11, 2, false, true, "retained/schema", byteArrayOf(1)), PublicationExtensions.EMPTY)
        val released = requireNotNull(store.releaseInboundQos2(owner, 11, receipt.exchangeId))
        val work = claimDeliveryWork(store, clock)
        assertEquals(released.publicationId, work.publicationId)
        assertTrue(work.publication.isRetain)
        assertEquals(InboundQos2State.RELEASED, store.getInboundQos2Receipt(owner, 11)?.state)
        val publications = ignite.cache<Any, Any>(IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME)
            .withKeepBinary<BinaryObject, BinaryObject>()
        val control = publications.query(org.apache.ignite.cache.query.ScanQuery<BinaryObject, BinaryObject>())
            .use { cursor -> cursor.single {
                it.value.type().typeName() == "com.wind.taiyi.storage.ignite.PublicationQuotaConfiguration"
            } }
        assertEquals(LegacySessionMigrationGuard.SCHEMA_VERSION, control.value.field<Int>("writerVersion"))
        when (record) {
            "header" -> {
                val headers = ignite.cache<String, Any>(IgniteOwnedSessionStorage.HEADER_CACHE_NAME)
                    .withKeepBinary<String, BinaryObject>()
                val header = checkNotNull(headers.get(owner.clientId))
                assertEquals(LegacySessionMigrationGuard.SCHEMA_VERSION, header.field<Int>("writerVersion"))
                headers.put(owner.clientId, header.toBuilder().setField("writerVersion", 6).build())
            }
            "publications", "orphan-publications" -> {
                publications.put(control.key, control.value.toBuilder().setField("writerVersion", 6).build())
                if (record == "orphan-publications") {
                    val headers = ignite.cache<String, Any>(IgniteOwnedSessionStorage.HEADER_CACHE_NAME)
                    assertTrue(headers.remove(owner.clientId))
                    assertEquals(0, headers.size(), "The version 6 control must reject startup without any session header")
                    assertEquals(1, ignite.cache<Any, Any>(IgniteOwnedSessionStorage.RECEIPT_CACHE_NAME).size(),
                        "Removing the source header must leave its real released receipt present")
                    val persistedWork = publications.query(org.apache.ignite.cache.query.ScanQuery<BinaryObject, BinaryObject>())
                        .use { cursor -> cursor.single {
                            it.value.type().typeName() == "com.wind.taiyi.storage.ignite.StoredPublication"
                        }.value }
                    assertEquals(work.publicationId, persistedWork.field<String>("publicationId"),
                        "The orphan fixture must retain its real released work alongside the version 6 writer control")
                    assertEquals(6, publications.get(control.key).field<Int>("writerVersion"))
                }
            }
            else -> error("Unknown persisted schema fixture: $record")
        }
        val names = ignite.cacheNames().toSet()
        val before = rawImportVerificationState(ignite)

        val failure = assertThrows(IllegalStateException::class.java) { storage(ignite, clock) }

        val expectedFailure = if (record == "header") "incompatible session header" else "schema"
        assertTrue(failure.message.orEmpty().contains(expectedFailure))
        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals(before, rawImportVerificationState(ignite))
    }

    private fun claimDeliveryWork(store: IgniteOwnedSessionStorage, clock: Clock): DurablePublication =
        store.openMaintenance().use { maintenance ->
            var work: DurablePublication? = null
            repeat(8) { if (work == null) work = maintenance.claimDuePublications(clock.millis(), 1_000, 1, 1_000).items.singleOrNull() }
            requireNotNull(work)
        }

    private fun deliveryOutbound(work: DurablePublication, target: PublicationDeliveryTarget, packetId: Int): InflightMessage =
        InflightMessage(packetId, work.publication.copy(messageId = packetId, qosLevel = target.effectiveQos,
            isRetain = target.isRetain).toMqttPublishMessage(), MqttQoS.valueOf(target.effectiveQos), work.publication.topicName,
            deliveryIdentity = PublicationDeliveryIdentity(work.publicationId, target.clientId, target.sessionId))

    @Test
    fun `qos2 publication FIFO waits for the first receipt and exact completion while other publishers progress`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val owner = store.activate(store.beginConnect(sessionRequest(ignite, "fifo-source", 60))).owner
        val otherOwner = store.activate(store.beginConnect(sessionRequest(ignite, "fifo-other", 60))).owner
        fun publication(packetId: Int, value: String) =
            JsonPublishMessage(packetId, 2, false, false, "fifo/topic", value.toByteArray())

        // Receive order remains authoritative even when the later exchange is released first.
        val first = store.receiveInboundQos2(owner, 61, publication(61, "a"), PublicationExtensions.EMPTY)
        val second = store.receiveInboundQos2(owner, 62, publication(62, "b"), PublicationExtensions.EMPTY)
        val releasedSecond = requireNotNull(store.releaseInboundQos2(owner, 62, second.exchangeId))
        val other = store.receiveInboundQos2(otherOwner, 61, publication(61, "other"), PublicationExtensions.EMPTY)
        val releasedOther = requireNotNull(store.releaseInboundQos2(otherOwner, 61, other.exchangeId))

        store.openMaintenance().use { maintenance ->
            // Every fixture row fits in one scan; no assertion depends on the cache's hash order.
            fun claim() = maintenance.claimDuePublications(clock.millis(), 1_000, 8, 1_000).items

            val whileFirstWaits = claim()
            assertEquals(listOf(releasedOther.publicationId), whileFirstWaits.map { it.publicationId },
                "A later released exchange must wait for its publisher's earlier PUBLISH, without blocking another publisher")
            store.preparePublicationDeliveries(whileFirstWaits.single(), emptyList())
            assertTrue(store.completePublication(whileFirstWaits.single(), clock.millis()))

            val releasedFirst = requireNotNull(store.releaseInboundQos2(owner, 61, first.exchangeId))
            val initialClaim = claim().single()
            assertEquals(releasedFirst.publicationId, initialClaim.publicationId)
            assertEquals("a", initialClaim.publication.payload.decodeToString())
            assertTrue(claim().isEmpty(), "The second exchange must not pass an active first claim")

            val retryAt = clock.millis() + 500
            assertTrue(store.failPublication(initialClaim, retryAt, clock.millis()))
            clock.setMillis(retryAt - 1)
            assertTrue(claim().isEmpty(), "A retry backoff must retain the publisher's place in the queue")
            clock.setMillis(retryAt)
            val retried = claim().single()
            assertEquals(releasedFirst.publicationId, retried.publicationId)
            assertNotEquals(initialClaim.claimId, retried.claimId)
            assertEquals(initialClaim.attempt + 1, retried.attempt)
            assertTrue(claim().isEmpty())

            clock.setMillis(retried.leaseUntilMillis - 1)
            assertTrue(claim().isEmpty(), "An unexpired head lease must block its successor")
            clock.setMillis(retried.leaseUntilMillis)
            val reclaimed = claim().single()
            assertEquals(releasedFirst.publicationId, reclaimed.publicationId)
            assertNotEquals(retried.claimId, reclaimed.claimId)
            assertEquals(retried.attempt + 1, reclaimed.attempt)
            assertFalse(store.completePublication(retried, clock.millis()))
            assertFalse(store.failPublication(retried, clock.millis() + 500, clock.millis()))
            assertTrue(claim().isEmpty(), "A stale claimant must not advance the publisher's queue")

            store.preparePublicationDeliveries(reclaimed, emptyList())
            assertTrue(store.completePublication(reclaimed, clock.millis()))
            val next = claim().single()
            assertEquals(releasedSecond.publicationId, next.publicationId)
            assertEquals("b", next.publication.payload.decodeToString())
            store.preparePublicationDeliveries(next, emptyList())
            assertTrue(store.completePublication(next, clock.millis()))
            assertTrue(claim().isEmpty())
        }
    }

    @Test
    fun `ordered publication claim takes consecutive FIFO heads per publisher and completes them in one batch`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val owner = store.activate(store.beginConnect(sessionRequest(ignite, "ordered-source", 60))).owner
        val other = store.activate(store.beginConnect(sessionRequest(ignite, "ordered-other", 60))).owner
        fun publication(packetId: Int) = JsonPublishMessage(packetId, 2, false, false, "ordered/topic", "p$packetId".toByteArray())
        val released = (61..63).map { packetId ->
            val receipt = store.receiveInboundQos2(owner, packetId, publication(packetId), PublicationExtensions.EMPTY)
            requireNotNull(store.releaseInboundQos2(owner, packetId, receipt.exchangeId))
        }
        val otherReceipt = store.receiveInboundQos2(other, 61, publication(61), PublicationExtensions.EMPTY)
        val otherReleased = requireNotNull(store.releaseInboundQos2(other, 61, otherReceipt.exchangeId))

        val claimed = store.openMaintenance().use { maintenance ->
            maintenance.hintPublisher(owner.clientId)
            maintenance.hintPublisher(other.clientId)
            maintenance.claimDuePublicationsOrdered(clock.millis(), 1_000, 8, 1_000, 4)
        }
        val ownerClaims = claimed.items.filter { it.sourceOwner == owner }
        assertEquals(released.map { it.publicationId }, ownerClaims.map { it.publicationId })
        assertEquals(listOf(otherReleased.publicationId), claimed.items.filter { it.sourceOwner == other }.map { it.publicationId })
        assertEquals(4, claimed.items.size)
        assertTrue(store.openMaintenance().use { it.claimDuePublications(clock.millis(), 1_000, 8, 1_000).items }.isEmpty(),
            "Claimed heads must not become claimable again through the single-entry contract")

        val prepared = store.preparePublicationDeliveriesBatch(claimed.items.map { PublicationPrepareBatchItem(it, emptyList()) })
        assertTrue(prepared.all { it == emptyList<PublicationDeliveryTarget>() })
        assertEquals(List(4) { true }, store.completePublicationBatch(claimed.items, clock.millis()))
        assertTrue(store.openMaintenance().use { it.claimDuePublicationsOrdered(clock.millis(), 1_000, 8, 1_000, 4).items }.isEmpty())
    }

    @Test
    fun `ordered publication claim respects per-publisher cap retry and expired lease recovery`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val owner = store.activate(store.beginConnect(sessionRequest(ignite, "ordered-recover", 60))).owner
        fun publication(packetId: Int) = JsonPublishMessage(packetId, 2, false, false, "ordered/recover", "p$packetId".toByteArray())
        val released = (1..3).map { packetId ->
            val receipt = store.receiveInboundQos2(owner, packetId, publication(packetId), PublicationExtensions.EMPTY)
            requireNotNull(store.releaseInboundQos2(owner, packetId, receipt.exchangeId))
        }
        store.openMaintenance().use { maintenance ->
            maintenance.hintPublisher(owner.clientId)
            val firstTwo = maintenance.claimDuePublicationsOrdered(clock.millis(), 1_000, 2, 1_000, 2)
            assertEquals(released.take(2).map { it.publicationId }, firstTwo.items.map { it.publicationId })
            assertTrue(maintenance.claimDuePublicationsOrdered(clock.millis(), 1_000, 8, 1_000, 2).items.isEmpty(),
                "A retry or active lease must stop later queue entries")

            clock.setMillis(clock.millis() + 1_000)
            val recovered = maintenance.claimDuePublicationsOrdered(clock.millis(), 1_000, 8, 1_000, 1)
            assertEquals(released.first().publicationId, recovered.items.single().publicationId)
            assertEquals(firstTwo.items.first().attempt + 1, recovered.items.single().attempt)
            assertFalse(store.completePublication(firstTwo.items.first(), clock.millis()))
            store.preparePublicationDeliveries(recovered.items.single(), emptyList())
            assertTrue(store.completePublication(recovered.items.single(), clock.millis()))
        }
    }

    @Test
    fun `combined ordered claim persists frozen plans and completes through the normal ledger`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "combined-source", 60))).owner
        val targetOwner = store.activate(store.beginConnect(sessionRequest(ignite, "combined-target", 60))).owner
        val target = PublicationDeliveryTarget(targetOwner.clientId, targetOwner.sessionId, 2, false)
        val receipt = store.receiveInboundQos2(source, 21,
            JsonPublishMessage(21, 2, false, false, "combined/topic", byteArrayOf(1)), PublicationExtensions.EMPTY)
        val released = requireNotNull(store.releaseInboundQos2(source, 21, receipt.exchangeId))

        val claimed = store.openMaintenance().use { maintenance ->
            maintenance.hintPublisher(source.clientId)
            maintenance.claimAndPreparePublicationsOrdered(clock.millis(), 1_000, 8, 1_000, 4, "combined-node") { _ ->
                listOf(target)
            }
        }
        val work = claimed.items.single()
        assertEquals(released.publicationId, work.publicationId)
        assertEquals(listOf(target), claimed.plans[work.publicationId])
        assertEquals(listOf(target), store.preparePublicationDeliveries(work, emptyList()))
        val outbound = deliveryOutbound(work, target, 31)
        assertEquals(PublicationDeliveryResult.ACCEPTED, store.acceptPublicationDelivery(work, target, targetOwner, outbound))
        assertTrue(store.completePublication(work, clock.millis()))
        assertEquals(listOf(31), store.snapshot(targetOwner).outbound.map { it.messageId })
    }

    @Test
    fun `transient target accepts durable delivery progress without persisting outbound state`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val source = store.activate(store.beginConnect(sessionRequest(ignite, "transient-source", 60))).owner
        val targetOwner = store.activate(store.beginConnect(
            sessionRequest(ignite, "transient-target", 0, 4).copy(cleanStart = true))).owner
        val target = PublicationDeliveryTarget(targetOwner.clientId, targetOwner.sessionId, 2, false)
        val receipt = store.receiveInboundQos2(source, 22,
            JsonPublishMessage(22, 2, false, false, "transient/topic", byteArrayOf(2)), PublicationExtensions.EMPTY)
        requireNotNull(store.releaseInboundQos2(source, 22, receipt.exchangeId))
        val work = store.openMaintenance().use { maintenance ->
            maintenance.hintPublisher(source.clientId)
            maintenance.claimAndPreparePublicationsOrdered(clock.millis(), 1_000, 8, 1_000, 4, "transient-node") { listOf(target) }
                .items.single()
        }
        val outbound = deliveryOutbound(work, target, 32)
        assertEquals(PublicationDeliveryResult.ACCEPTED, store.acceptPublicationDelivery(work, target, targetOwner, outbound))
        assertTrue(store.snapshot(targetOwner).outbound.isEmpty())
        assertTrue(store.completePublication(work, clock.millis()))
        assertEquals(PublicationDeliveryResult.STALE,
            store.acceptPublicationDelivery(work, target, targetOwner, outbound))
    }

    @ParameterizedTest(name = "{0}.{1}")
    @CsvSource("publications, backups", "publications, cacheMode", "receipts, backups", "receipts, cacheMode", "inflight, backups", "inflight, cacheMode")
    fun `publication receipt and outbound cache durability must match the header before creating caches`(
        cache: String,
        setting: String
    ): Unit = withIgnite { ignite ->
        val header = cacheConfig(IgniteOwnedSessionStorage.HEADER_CACHE_NAME)
        fun configured(name: String, field: String): CacheConfig {
            val base = cacheConfig(name)
            return if (cache != field) base else when (setting) {
                "backups" -> base.copy(backups = 1)
                "cacheMode" -> base.copy(cacheMode = "REPLICATED")
                else -> error("Unknown cache setting")
            }
        }
        val names = ignite.cacheNames().toSet()
        val before = rawImportVerificationState(ignite)
        val expectedName = when (cache) {
            "publications" -> IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME
            "inflight" -> IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME
            else -> IgniteOwnedSessionStorage.RECEIPT_CACHE_NAME
        }

        val failure = assertThrows(IllegalArgumentException::class.java) {
            IgniteOwnedSessionStorage(ignite, header,
                cacheConfig(IgniteOwnedSessionStorage.SUBSCRIPTION_CACHE_NAME),
                configured(IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME, "inflight"),
                cacheConfig(IgniteOwnedSessionStorage.CLEANUP_CACHE_NAME),
                configured(IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME, "publications"),
                receiptConfig = configured(IgniteOwnedSessionStorage.RECEIPT_CACHE_NAME, "receipts"))
        }

        assertTrue(failure.message.orEmpty().contains(expectedName))
        assertTrue(failure.message.orEmpty().contains(setting))
        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals(before, rawImportVerificationState(ignite))
    }

    @Test
    fun `reopening cannot change durable publication quota configuration or existing data`(): Unit = withIgnite { ignite ->
        val capacity = PublicationCapacityConfig(maxPendingPublications = 64)
        val store = storage(ignite, publicationCapacity = capacity)
        val owner = store.activate(store.beginConnect(sessionRequest(ignite, "immutable-quota-owner", 60))).owner
        val receipt = store.receiveInboundQos2(owner, 10,
            JsonPublishMessage(10, 2, false, false, "quota/immutable", byteArrayOf(1)), PublicationExtensions.EMPTY)
        val before = rawImportVerificationState(ignite)

        assertThrows(IllegalStateException::class.java) {
            storage(ignite, publicationCapacity = capacity.copy(maxPendingPublications = 128))
        }

        assertEquals(before, rawImportVerificationState(ignite))
        val reopened = storage(ignite, publicationCapacity = capacity)
        assertEquals(receipt, reopened.getInboundQos2Receipt(owner, 10))
        assertEquals(before, rawImportVerificationState(ignite))
    }

    @Test
    fun `configured publication capacity reaches owned storage through the real storage manager`(): Unit = withIgnite { ignite ->
        val owned = JsonObject().put("publicationCapacity", JsonObject().put("maxPendingPublications", 64L))
        listOf("headers", "subscriptions", "inflight", "cleanup", "publications", "receipts").forEach {
            owned.put(it, JsonObject().put("backups", 0))
        }
        val caches = CacheConfigurations.fromJson(JsonObject().put("ownedSessions", owned)
            .put("retainedMessages", JsonObject().put("backups", 0)))
        val store = IgniteStorageManager(ignite, caches).ownedSessionStorage
        val firstClient = "configured-capacity-first"
        val secondClient = generateSequence(1) { it + 1 }.map { "configured-capacity-$it" }
            .first { Math.floorMod(it.hashCode(), 64) == Math.floorMod(firstClient.hashCode(), 64) }
        val first = store.activate(store.beginConnect(sessionRequest(ignite, firstClient, 60))).owner
        val second = store.activate(store.beginConnect(sessionRequest(ignite, secondClient, 60))).owner
        val publication = JsonPublishMessage(10, 2, false, false, "quota/configured", byteArrayOf(1))
        store.receiveInboundQos2(first, 10, publication, PublicationExtensions.EMPTY)

        assertThrows(PublicationCapacityExceededException::class.java) {
            store.receiveInboundQos2(second, 10, publication, PublicationExtensions.EMPTY)
        }
        assertNull(store.getInboundQos2Receipt(second, 10))
        assertEquals(64L, caches.ownedSessions.publicationCapacity.maxPendingPublications)
    }

    @Test
    fun `full completed will marker quota still acknowledges work releases pending capacity and detaches its header`(): Unit = withIgnite { ignite ->
        val capacity = PublicationCapacityConfig(maxPendingPublications = 64, maxCompletedWillMarkers = 64)
        val clock = AdjustableSessionClock()
        val firstClient = "will-marker-first"
        val sameBucketClients = generateSequence(1) { it + 1 }.map { "will-marker-$it" }
            .filter { Math.floorMod(it.hashCode(), 64) == Math.floorMod(firstClient.hashCode(), 64) }.take(2).toList()
        val store = storage(ignite, clock, capacity)
        val will = SessionWillSpec(JsonPublishMessage(0, 1, false, false, "quota/will-marker", byteArrayOf(1)))
        fun connect(clientId: String) = store.activate(store.beginConnect(sessionRequest(ignite, clientId, 60).copy(will = will)))
        fun closeAndComplete(session: com.wind.taiyi.storage.ConnectedSession): com.wind.taiyi.storage.DurablePublication {
            store.disconnect(session.owner)
            store.completeDisconnection(session.owner, clock.millis())
            return store.openMaintenance().use { maintenance ->
                var work: com.wind.taiyi.storage.DurablePublication? = null
                repeat(8) {
                    if (work == null) work = maintenance.claimDuePublications(clock.millis(), 64, 1, 1_000).items.singleOrNull()
                }
                requireNotNull(work).also {
                    store.preparePublicationDeliveries(it, emptyList())
                    assertTrue(store.completePublication(it, clock.millis()))
                }
            }
        }
        val first = connect(firstClient)
        closeAndComplete(first)
        val firstMarker = requireNotNull(store.getWill(first.owner, requireNotNull(first.snapshot.willId)))
        assertEquals(WillPublicationState.COMPLETED, firstMarker.publicationState)

        val second = connect(sameBucketClients[0])
        val completedWork = closeAndComplete(second)
        assertNull(store.getWill(second.owner, requireNotNull(second.snapshot.willId)),
            "A full lightweight marker budget must remove completed work rather than retain another marker")
        assertFalse(store.completePublication(completedWork, clock.millis()))
        assertEquals(firstMarker, store.getWill(first.owner, requireNotNull(first.snapshot.willId)))
        assertDoesNotThrow { store.beginConnect(sessionRequest(ignite, sameBucketClients[1], 60).copy(will = will)) }
        val restored = store.activate(store.beginConnect(sessionRequest(ignite, second.owner.clientId, 60)))
        assertTrue(restored.sessionPresent)
        assertNull(restored.snapshot.willId, "Deleting a completed work row must detach only its matching header reference")
    }

    @Test
    fun `a rejected replacement will cannot cancel or mutate the current owners will`(): Unit = withIgnite { ignite ->
        val capacity = PublicationCapacityConfig(maxPendingPublications = 64)
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock, capacity)
        val request = sessionRequest(ignite, "will-quota-owner", 60).copy(
            will = SessionWillSpec(JsonPublishMessage(0, 1, false, false, "quota/old-will", byteArrayOf(1))))
        val original = store.activate(store.beginConnect(request))
        val oldWill = requireNotNull(store.getWill(original.owner, requireNotNull(original.snapshot.willId)))
        val before = rawImportVerificationState(ignite)

        assertThrows(PublicationCapacityExceededException::class.java) {
            store.beginConnect(request.copy(connectionId = "rejected-replacement", cleanStart = true,
                will = SessionWillSpec(JsonPublishMessage(0, 1, false, false, "quota/new-will", byteArrayOf(9)))))
        }

        assertEquals(before, rawImportVerificationState(ignite))
        assertEquals(oldWill, store.getWill(original.owner, requireNotNull(original.snapshot.willId)))
        assertEquals(original.owner, store.getClient(original.owner.clientId)?.sessionOwner)
        assertTrue(store.snapshot(original.owner).online)
    }

    @ParameterizedTest(name = "pending Will reservation release={0}")
    @EnumSource(PendingRelease::class)
    fun `pending will reserves shared capacity and abandoned or expired claims return it exactly once`(
        release: PendingRelease
    ): Unit = withIgnite { ignite ->
        val capacity = PublicationCapacityConfig(maxPendingPublications = 64)
        val clock = AdjustableSessionClock()
        val firstClient = "will-quota-first"
        val secondClient = generateSequence(1) { it + 1 }.map { "will-quota-$it" }
            .first { Math.floorMod(it.hashCode(), 64) == Math.floorMod(firstClient.hashCode(), 64) }
        val will = SessionWillSpec(JsonPublishMessage(0, 1, false, false, "quota/will", byteArrayOf(1, 2)))
        val firstRequest = sessionRequest(ignite, firstClient, 60).copy(will = will)
        val secondRequest = sessionRequest(ignite, secondClient, 60).copy(will = will)
        val initial = storage(ignite, clock, capacity)
        val claim = initial.beginConnect(firstRequest)
        assertEquals(claim, initial.beginConnect(firstRequest), "A retried pending claim must not reserve twice")
        val reopened = storage(ignite, clock, capacity)
        assertThrows(PublicationCapacityExceededException::class.java) { reopened.beginConnect(secondRequest) }

        when (release) {
            PendingRelease.ABANDON -> {
                reopened.abandon(claim)
                reopened.abandon(claim)
            }
            PendingRelease.EXPIRE -> {
                clock.setMillis(claim.deadlineAtMillis)
                reopened.openMaintenance().use { maintenance -> repeat(8) { maintenance.step(1, 1, 1) } }
                reopened.abandon(claim)
            }
        }
        val next = reopened.beginConnect(secondRequest)
        val active = reopened.activate(next)
        assertThrows(PublicationCapacityExceededException::class.java) { reopened.beginConnect(firstRequest) }
        reopened.abandon(claim)
        assertThrows(PublicationCapacityExceededException::class.java) { reopened.beginConnect(firstRequest) }

        reopened.disconnect(active.owner, cause = SessionTerminationCause.NORMAL_DISCONNECT)
        reopened.completeDisconnection(active.owner, clock.millis())
        assertNotEquals(claim.claimId, reopened.beginConnect(firstRequest).claimId)
    }

    @Test
    fun `completed qos2 receipt keeps its separate slot until bounded maintenance reclaims it after one day`(): Unit = withIgnite { ignite ->
        // Arrange: completing work releases pending content but must retain one separately bounded receipt slot.
        val capacity = PublicationCapacityConfig(maxReceiptSlots = 64)
        val clock = AdjustableSessionClock()
        val firstClient = "receipt-slot-first"
        val secondClient = generateSequence(1) { it + 1 }.map { "receipt-slot-$it" }
            .first { Math.floorMod(it.hashCode(), 64) == Math.floorMod(firstClient.hashCode(), 64) }
        val store = storage(ignite, clock, capacity)
        val firstOwner = store.activate(store.beginConnect(sessionRequest(ignite, firstClient, 0xFFFFFFFFL))).owner
        val secondOwner = store.activate(store.beginConnect(sessionRequest(ignite, secondClient, 0xFFFFFFFFL))).owner
        val publication = JsonPublishMessage(9, 2, false, false, "quota/receipt-slot", byteArrayOf(1))
        val receipt = store.receiveInboundQos2(firstOwner, 9, publication, PublicationExtensions.EMPTY)
        val releasedAt = clock.millis()
        store.releaseInboundQos2(firstOwner, 9, receipt.exchangeId)
        store.openMaintenance().use { maintenance ->
            var work: com.wind.taiyi.storage.DurablePublication? = null
            repeat(8) {
                if (work == null) work = maintenance.claimDuePublications(clock.millis(), 64, 1, 1_000).items.singleOrNull()
            }
            store.preparePublicationDeliveries(requireNotNull(work), emptyList())
            assertTrue(store.completePublication(requireNotNull(work), clock.millis()))
        }
        val reopened = storage(ignite, clock, capacity)
        assertThrows(PublicationCapacityExceededException::class.java) {
            reopened.receiveInboundQos2(secondOwner, 9, publication, PublicationExtensions.EMPTY)
        }

        // Act: no maintenance pass may reclaim the released receipt before the exact retention deadline.
        reopened.openMaintenance().use { maintenance ->
            clock.setMillis(releasedAt + 24 * 60 * 60_000L - 1)
            repeat(64) { assertTrue(maintenance.claimDuePublications(clock.millis(), 1, 1, 1_000).items.isEmpty()) }
            assertEquals(receipt.exchangeId, requireNotNull(reopened.getInboundQos2Receipt(firstOwner, 9)).exchangeId)
            assertThrows(PublicationCapacityExceededException::class.java) {
                reopened.receiveInboundQos2(secondOwner, 9, publication, PublicationExtensions.EMPTY)
            }

            // Assert: one-row steps eventually free the marker and slot, while the live sessions remain intact.
            clock.setMillis(releasedAt + 24 * 60 * 60_000L)
            repeat(64) { assertTrue(maintenance.claimDuePublications(clock.millis(), 1, 1, 1_000).items.isEmpty()) }
        }
        assertNull(reopened.getInboundQos2Receipt(firstOwner, 9))
        val next = reopened.receiveInboundQos2(secondOwner, 9, publication, PublicationExtensions.EMPTY)
        assertNotEquals(receipt.exchangeId, next.exchangeId)
        assertTrue(reopened.snapshot(firstOwner).receipts.isEmpty())
    }

    @Test
    fun `frozen qos2 content reserves shared bytes until its released work completes`(): Unit = withIgnite { ignite ->
        // Arrange: each bucket has 4096 encoded content bytes; two complete publications exceed that budget.
        val capacity = PublicationCapacityConfig(maxPendingBytes = 64L * 4096)
        val clock = AdjustableSessionClock()
        val firstClient = "byte-transfer-first"
        val secondClient = generateSequence(1) { it + 1 }.map { "byte-transfer-$it" }
            .first { Math.floorMod(it.hashCode(), 64) == Math.floorMod(firstClient.hashCode(), 64) }
        val store = storage(ignite, clock, capacity)
        val firstOwner = store.activate(store.beginConnect(sessionRequest(ignite, firstClient, 60))).owner
        val secondOwner = store.activate(store.beginConnect(sessionRequest(ignite, secondClient, 60))).owner
        val publication = JsonPublishMessage(8, 2, false, false, "quota/frozen-content", ByteArray(2048) { 7 },
            JsonArray().add(JsonObject().put("id", 3).put("val", "content-type-" + "a".repeat(80))))
        val extensions = PublicationExtensions.freeze(JsonObject().put("tenant", "tenant-" + "b".repeat(200)),
            listOf(DurablePublishHandlerRef("quota-audit-" + "c".repeat(80), 1)))
        val receipt = store.receiveInboundQos2(firstOwner, 8, publication, extensions)

        // Act: both WAITING receipts and released work retain their charge across wrapper replacement.
        val reopened = storage(ignite, clock, capacity)
        assertThrows(PublicationCapacityExceededException::class.java) {
            reopened.receiveInboundQos2(secondOwner, 8, publication, extensions)
        }
        reopened.releaseInboundQos2(firstOwner, 8, receipt.exchangeId)
        assertThrows(PublicationCapacityExceededException::class.java) {
            reopened.receiveInboundQos2(secondOwner, 8, publication, extensions)
        }

        // Assert: only exact successful dispatch completion releases the frozen content budget.
        reopened.openMaintenance().use { maintenance ->
            var work: com.wind.taiyi.storage.DurablePublication? = null
            repeat(8) {
                if (work == null) work = maintenance.claimDuePublications(clock.millis(), 64, 1, 1_000).items.singleOrNull()
            }
            reopened.preparePublicationDeliveries(requireNotNull(work), emptyList())
            assertTrue(reopened.completePublication(requireNotNull(work), clock.millis()))
        }
        val next = reopened.receiveInboundQos2(secondOwner, 8, publication, extensions)
        assertArrayEquals(publication.payload, requireNotNull(next.publication).payload)
        assertEquals(extensions, next.extensions)
    }

    @Test
    fun `qos2 quota survives reopening and transfers from waiting receipt to publication until completion`(): Unit = withIgnite { ignite ->
        // Arrange: both publishers share one of the fixed 64 quota buckets, with one pending slot in that bucket.
        val capacity = PublicationCapacityConfig(maxPendingPublications = 64)
        val clock = AdjustableSessionClock()
        val firstClient = "quota-transfer-first"
        val secondClient = generateSequence(1) { it + 1 }.map { "quota-transfer-$it" }
            .first { Math.floorMod(it.hashCode(), 64) == Math.floorMod(firstClient.hashCode(), 64) }
        val initialStore = storage(ignite, clock, capacity)
        val firstOwner = initialStore.activate(initialStore.beginConnect(sessionRequest(ignite, firstClient, 60))).owner
        val secondOwner = initialStore.activate(initialStore.beginConnect(sessionRequest(ignite, secondClient, 60))).owner
        val original = JsonPublishMessage(7, 2, false, false, "quota/transfer", byteArrayOf(1, 2, 3))
        val receipt = initialStore.receiveInboundQos2(firstOwner, 7, original, PublicationExtensions.EMPTY)

        // Act: a new wrapper must observe the same reservation; duplicate PUBLISH does not reserve twice.
        val reopened = storage(ignite, clock, capacity)
        val duplicate = reopened.receiveInboundQos2(firstOwner, 7,
            original.copy(isDup = true, payload = byteArrayOf(9)), PublicationExtensions.EMPTY)
        assertEquals(receipt.exchangeId, duplicate.exchangeId)
        assertThrows(PublicationCapacityExceededException::class.java) {
            reopened.receiveInboundQos2(secondOwner, 7, original, PublicationExtensions.EMPTY)
        }
        val released = requireNotNull(reopened.releaseInboundQos2(firstOwner, 7, receipt.exchangeId))
        assertThrows(PublicationCapacityExceededException::class.java) {
            reopened.receiveInboundQos2(secondOwner, 7, original, PublicationExtensions.EMPTY)
        }

        // Assert: dispatch completion returns the pending slot, while the protocol receipt remains lightweight.
        reopened.openMaintenance().use { maintenance ->
            var work: com.wind.taiyi.storage.DurablePublication? = null
            repeat(8) {
                if (work == null) work = maintenance.claimDuePublications(clock.millis(), 64, 1, 1_000).items.singleOrNull()
            }
            assertEquals(released.publicationId, requireNotNull(work).publicationId)
            reopened.preparePublicationDeliveries(requireNotNull(work), emptyList())
            assertTrue(reopened.completePublication(requireNotNull(work), clock.millis()))
        }
        val accepted = reopened.receiveInboundQos2(secondOwner, 7, original, PublicationExtensions.EMPTY)
        assertNotEquals(receipt.exchangeId, accepted.exchangeId)
        val completed = requireNotNull(reopened.getInboundQos2Receipt(firstOwner, 7))
        assertEquals(InboundQos2State.RELEASED, completed.state)
        assertNull(completed.publication)
        assertEquals(released, reopened.releaseInboundQos2(firstOwner, 7, receipt.exchangeId))
    }

    @Test
    fun `qos2 release atomically retains a lightweight receipt and exactly one durable publication`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val owner = store.activate(store.beginConnect(sessionRequest(ignite, "qos2-release", 60))).owner
        val receivedAt = clock.millis()
        val receipt = store.receiveInboundQos2(owner, 51,
            JsonPublishMessage(51, 2, false, false, "qos2/release", byteArrayOf(4, 5), null),
            PublicationExtensions.EMPTY)
        assertTrue(store.openMaintenance().use { it.claimDuePublications(clock.millis(), 64, 1, 1_000).items }.isEmpty(),
            "An accepted PUBLISH must wait for PUBREL before entering dispatch")
        clock.setMillis(receivedAt + 2_000)

        val released = requireNotNull(store.releaseInboundQos2(owner, 51, receipt.exchangeId))
        assertEquals(released, store.releaseInboundQos2(owner, 51, receipt.exchangeId))
        assertEquals("qos2:${receipt.exchangeId}", released.publicationId)
        val marker = requireNotNull(store.getInboundQos2Receipt(owner, 51))
        assertEquals(InboundQos2State.RELEASED, marker.state)
        assertEquals(receipt.exchangeId, marker.exchangeId)
        assertEquals(receivedAt, marker.receivedAtMillis)
        assertNull(marker.publication)
        assertNull(marker.extensions)

        store.openMaintenance().use { maintenance ->
            val work = maintenance.claimDuePublications(clock.millis(), 64, 8, 1_000).items.single()
            assertEquals(released.publicationId, work.publicationId)
            assertEquals(PublicationSource.Qos2(receipt.exchangeId), work.source)
            assertEquals(owner, work.sourceOwner)
            assertEquals(receivedAt, work.expiryStartedAtMillis)
            assertEquals("qos2/release", work.publication.topicName)
            assertArrayEquals(byteArrayOf(4, 5), work.publication.payload)
            assertTrue(maintenance.claimDuePublications(clock.millis(), 64, 8, 1_000).items.isEmpty())
            store.preparePublicationDeliveries(work, emptyList())
            assertTrue(store.completePublication(work, clock.millis()))
            assertEquals(released, store.releaseInboundQos2(owner, 51, receipt.exchangeId))
            assertTrue(maintenance.claimDuePublications(clock.millis(), 64, 8, 1_000).items.isEmpty(),
                "A duplicate PUBREL must never recreate completed work")
        }
    }

    @Test
    fun `first qos2 receive freezes the exchange and duplicate publish preserves its original content`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val owner = store.activate(store.beginConnect(sessionRequest(ignite, "qos2-receive", 60))).owner
        val receivedAt = clock.millis()
        val publication = JsonPublishMessage(42, 2, false, true, "qos2/original", byteArrayOf(1, 2, 3),
            JsonArray().add(JsonObject().put("id", 3).put("val", "original-type")))

        val first = store.receiveInboundQos2(owner, 42, publication, PublicationExtensions.EMPTY)
        publication.payload[0] = 99
        publication.properties?.getJsonObject(0)?.put("val", "mutated-type")
        clock.setMillis(receivedAt + 5000)
        val duplicate = store.receiveInboundQos2(owner, 42,
            JsonPublishMessage(42, 2, true, false, "qos2/replacement", byteArrayOf(9), null),
            PublicationExtensions.EMPTY)
        val restored = requireNotNull(store.getInboundQos2Receipt(owner, 42))

        assertEquals(first.exchangeId, duplicate.exchangeId)
        assertEquals(first.exchangeId, restored.exchangeId)
        assertEquals(42, restored.packetId)
        assertEquals(owner, restored.sourceOwner)
        assertEquals(receivedAt, restored.receivedAtMillis)
        assertEquals(InboundQos2State.WAITING, restored.state)
        val frozen = requireNotNull(restored.publication)
        assertEquals("qos2/original", frozen.topicName)
        assertTrue(frozen.isRetain)
        assertArrayEquals(byteArrayOf(1, 2, 3), frozen.payload)
        assertEquals("original-type", frozen.properties?.getJsonObject(0)?.getString("val"))
        assertEquals("{}", restored.extensions?.metadataJson)
        assertEquals(emptyList<Any>(), restored.extensions?.handlers)
        assertEquals(receivedAt, duplicate.receivedAtMillis)
        assertEquals(frozen, duplicate.publication)
        frozen.payload[0] = 88
        assertArrayEquals(byteArrayOf(1, 2, 3),
            requireNotNull(store.getInboundQos2Receipt(owner, 42)?.publication).payload)
    }

    @Test
    fun `legacy inbound inflight API cannot bypass receipt identity or create session children`(): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val owner = store.activate(store.beginConnect(sessionRequest(ignite, "legacy-inbound-api", 60))).owner
        assertThrows(IllegalArgumentException::class.java) {
            store.saveInflight(owner, InflightDirection.INBOUND, inflightFixture(InflightDirection.INBOUND))
        }
        assertThrows(IllegalArgumentException::class.java) { store.getInflight(owner, InflightDirection.INBOUND, 7) }
        assertThrows(IllegalArgumentException::class.java) { store.removeInflight(owner, InflightDirection.INBOUND, 7) }
        assertTrue(store.snapshot(owner).receipts.isEmpty())
        assertNull(store.getInboundQos2Receipt(owner, 7))
    }

    @Test
    fun `offline import inventory counts physical children without changing stored data`(): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val clientId = "inventory-device"
        val request = OfflineSessionImport("inventory-import", "ab".repeat(32),
            ClientRecord(clientId, false, lastLoginAt = 1000), "inventory-session", 5, 0xFFFFFFFFL, 2000, true,
            subscriptions = listOf(
                SubscriptionRecord("old-a", clientId, "inventory/a", 1, "old-node", "inventory"),
                SubscriptionRecord("old-b", clientId, "inventory/b", 2, "old-node", "inventory")),
            outbound = listOf(inflightFixture(InflightDirection.OUTBOUND)))
        val receipt = store.importOfflineSession(request)
        assertEquals(receipt, store.verifyOfflineSessionImport(request))
        val names = ignite.cacheNames().toSet()
        val before = rawImportVerificationState(ignite)
        val topology = ignite.cluster().topologyVersion()

        val inventory = IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite, mapOf(clientId to receipt))

        assertEquals(OfflineSessionImportInventory(1, 2, 0, 1, topology), inventory)
        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals(before, rawImportVerificationState(ignite))
    }

    @Test
    fun `offline inventory accepts immutable quota configuration and zero counters without changing them`(): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val request = inventoryRequest()
        val receipt = store.importOfflineSession(request)
        val temporaryClient = "inventory-abandoned-will"
        val claim = store.beginConnect(sessionRequest(ignite, temporaryClient, 60).copy(
            will = SessionWillSpec(JsonPublishMessage(0, 1, false, false, "inventory/temporary-will", byteArrayOf(1)))))
        store.abandon(claim)
        assertNull(store.getClient(temporaryClient))
        val controls = ignite.cache<Any, Any>(IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME)
            .withKeepBinary<BinaryObject, BinaryObject>().map { it.value }
        assertEquals(2, controls.size)
        val quota = controls.single { it.type().typeName() == "com.wind.taiyi.storage.ignite.PublicationQuotaBucket" }
        for (field in listOf("pendingPublications", "pendingBytes", "receiptSlots", "completedWillMarkers")) {
            assertEquals(0L, quota.field<Long>(field), field)
        }
        val before = rawImportVerificationState(ignite)
        val names = ignite.cacheNames().toSet()
        val topology = ignite.cluster().topologyVersion()

        val inventory = IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite, mapOf(request.client.id to receipt))

        assertEquals(OfflineSessionImportInventory(1, 2, 0, 1, topology), inventory)
        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals(before, rawImportVerificationState(ignite))
    }

    @Test
    fun `offline inventory covers every imported client across scan pages`(): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val receipts = (1..6).associate { index ->
            val clientId = "inventory-device-$index"
            val base = inventoryRequest()
            val request = base.copy(client = base.client.copy(id = clientId), sessionId = "inventory-session-$index",
                subscriptions = base.subscriptions.map { it.copy(clientId = clientId) })
            val receipt = store.importOfflineSession(request)
            assertEquals(receipt, store.verifyOfflineSessionImport(request))
            clientId to receipt
        }
        val names = ignite.cacheNames().toSet()
        val before = rawImportVerificationState(ignite)

        val result = IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite, receipts)

        assertEquals(OfflineSessionImportInventory(6, 12, 0, 6, ignite.cluster().topologyVersion()), result)
        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals(before, rawImportVerificationState(ignite))
    }

    @Test
    fun `offline inventory accepts absent empty caches and never creates a missing expected header`(): Unit = withIgnite { ignite ->
        val names = ignite.cacheNames().toSet()
        val topology = ignite.cluster().topologyVersion()

        assertEquals(OfflineSessionImportInventory(0, 0, 0, 0, topology),
            IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite, emptyMap()))
        assertThrows(IllegalStateException::class.java) {
            IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite,
                mapOf("missing-device" to OfflineSessionImportReceipt("inventory-import", "ab".repeat(32), "cd".repeat(32))))
        }

        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals(emptyMap<String, Map<Any, Any>>(), rawImportVerificationState(ignite))
    }

    @ParameterizedTest
    @ValueSource(strings = [IgniteOwnedSessionStorage.HEADER_CACHE_NAME,
        IgniteOwnedSessionStorage.SUBSCRIPTION_CACHE_NAME, IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME])
    fun `offline inventory rejects missing required caches without recreating them`(cacheName: String): Unit = withIgnite { ignite ->
        val request = inventoryRequest()
        val receipt = storage(ignite).importOfflineSession(request)
        ignite.destroyCache(cacheName)
        val names = ignite.cacheNames().toSet()
        val before = rawImportVerificationState(ignite)

        assertThrows(IllegalStateException::class.java) {
            IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite, mapOf(request.client.id to receipt))
        }

        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals(before, rawImportVerificationState(ignite))
    }

    @Test
    fun `offline inventory accepts absent cleanup publication and receipt caches without creating them`(): Unit = withIgnite { ignite ->
        val request = inventoryRequest()
        val store = storage(ignite)
        val receipt = store.importOfflineSession(request)
        assertEquals(receipt, store.verifyOfflineSessionImport(request))
        ignite.destroyCache(IgniteOwnedSessionStorage.CLEANUP_CACHE_NAME)
        ignite.destroyCache(IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME)
        ignite.destroyCache(IgniteOwnedSessionStorage.RECEIPT_CACHE_NAME)
        val names = ignite.cacheNames().toSet()
        val before = rawImportVerificationState(ignite)

        val result = IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite, mapOf(request.client.id to receipt))

        assertEquals(OfflineSessionImportInventory(1, 2, 0, 1, ignite.cluster().topologyVersion()), result)
        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals(before, rawImportVerificationState(ignite))
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `offline inventory preserves expired imports and metadata only headers`(metadataOnly: Boolean): Unit = withIgnite { ignite ->
        val request = if (metadataOnly) inventoryRequest().copy(sessionId = null, expiryIntervalSeconds = 0,
            subscriptions = emptyList(), inbound = emptyList(), outbound = emptyList())
        else inventoryRequest().copy(expiryIntervalSeconds = 1)
        val store = storage(ignite)
        val receipt = store.importOfflineSession(request)
        assertEquals(receipt, store.verifyOfflineSessionImport(request))
        val before = rawImportVerificationState(ignite)

        val result = IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite, mapOf(request.client.id to receipt))

        assertEquals(OfflineSessionImportInventory(1, if (metadataOnly) 0 else 2,
            0, if (metadataOnly) 0 else 1, ignite.cluster().topologyVersion()), result)
        assertEquals(before, rawImportVerificationState(ignite))
    }

    @ParameterizedTest(name = "child={0}, damage={1}")
    @CsvSource("SUBSCRIPTION,MISSING", "OUTBOUND,MISSING",
        "SUBSCRIPTION,UNINDEXED", "OUTBOUND,UNINDEXED",
        "SUBSCRIPTION,RETIRED", "OUTBOUND,RETIRED",
        "SUBSCRIPTION,ORPHAN", "OUTBOUND,ORPHAN",
        "SUBSCRIPTION,SHADOW_KEY", "OUTBOUND,SHADOW_KEY")
    fun `offline inventory refuses physical child damage including shadow binary keys without repair`(
        child: InventoryChild, damage: InventoryChildDamage
    ): Unit = withIgnite { ignite ->
        val request = inventoryRequest()
        val receipt = storage(ignite).importOfflineSession(request)
        val subscription = child == InventoryChild.SUBSCRIPTION
        val cacheName = if (subscription) IgniteOwnedSessionStorage.SUBSCRIPTION_CACHE_NAME
            else IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME
        val cache = ignite.cache<Any, Any>(cacheName).withKeepBinary<BinaryObject, BinaryObject>()
        val entry = cache.first { if (subscription) it.key.field<String>("topicFilter") == "inventory/a"
            else it.value.field<String>("actualTopic") == "resolved/${child.name.lowercase()}" }
        when (damage) {
            InventoryChildDamage.MISSING -> assertTrue(cache.remove(entry.key))
            else -> {
                val changed = entry.key.toBuilder().apply {
                    when (damage) {
                        InventoryChildDamage.UNINDEXED -> if (subscription) setField("topicFilter", "inventory/unindexed")
                            else setField("packetId", 99)
                        InventoryChildDamage.RETIRED -> setField("sessionId", "retired-session")
                        InventoryChildDamage.ORPHAN -> setField("clientId", "unmentioned-device")
                        InventoryChildDamage.SHADOW_KEY -> setField("unexpectedField", "shadow")
                        InventoryChildDamage.MISSING -> error("Missing records are removed above")
                    }
                }.build()
                if (damage == InventoryChildDamage.SHADOW_KEY) {
                    // Replace one canonical key with a distinct physical key decoding to the same fields.
                    assertTrue(cache.remove(entry.key))
                }
                cache.put(changed, entry.value)
            }
        }
        val before = rawImportVerificationState(ignite)
        val names = ignite.cacheNames().toSet()

        assertThrows(IllegalStateException::class.java) {
            IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite, mapOf(request.client.id to receipt))
        }

        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals(before, rawImportVerificationState(ignite))
    }

    @ParameterizedTest
    @EnumSource(InventoryHeaderDamage::class)
    fun `offline inventory requires the exact header set receipts and complete indexes`(
        damage: InventoryHeaderDamage
    ): Unit = withIgnite { ignite ->
        val request = inventoryRequest()
        val receipt = storage(ignite).importOfflineSession(request)
        val cache = ignite.cache<String, Any>(IgniteOwnedSessionStorage.HEADER_CACHE_NAME)
            .withKeepBinary<String, BinaryObject>()
        val original = checkNotNull(cache.get(request.client.id))
        if (damage == InventoryHeaderDamage.EXTRA_HEADER) cache.put("unmentioned-device", original)
        else cache.put(request.client.id, original.toBuilder().apply {
            when (damage) {
                InventoryHeaderDamage.IMPORT_ID -> setField("importReceipt", receipt.copy(importId = "other-import"))
                InventoryHeaderDamage.SOURCE_DIGEST -> setField("importReceipt", receipt.copy(sourceDigest = "cd".repeat(32)))
                InventoryHeaderDamage.DATA_DIGEST -> setField("importReceipt", receipt.copy(dataDigest = "ef".repeat(32)))
                InventoryHeaderDamage.INDEX_MISSING_CHILD -> setField("outboundPacketIds", setOf(7, 8))
                InventoryHeaderDamage.INDEX_REMOVED -> setField("subscriptionFilters", emptySet<String>())
                InventoryHeaderDamage.EXTRA_HEADER -> error("Extra headers are inserted above")
            }
        }.build())
        val before = rawImportVerificationState(ignite)

        assertThrows(IllegalStateException::class.java) {
            IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite, mapOf(request.client.id to receipt))
        }

        assertEquals(before, rawImportVerificationState(ignite))
    }

    @ParameterizedTest
    @EnumSource(ImportVerifyLifecycleCase::class)
    fun `offline inventory refuses owners and pending claims without advancing their lifecycle`(
        case: ImportVerifyLifecycleCase
    ): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val request = inventoryRequest()
        val receipt = store.importOfflineSession(request)
        val claim = store.beginConnect(sessionRequest(ignite, request.client.id, 0xFFFFFFFFL))
        when (case) {
            ImportVerifyLifecycleCase.ACTIVE -> store.activate(claim)
            ImportVerifyLifecycleCase.DRAINING -> store.disconnect(store.activate(claim).owner)
            ImportVerifyLifecycleCase.PENDING -> Unit
            ImportVerifyLifecycleCase.EXPIRED_PENDING -> clock.setMillis(claim.deadlineAtMillis)
        }
        val before = rawImportVerificationState(ignite)

        assertThrows(IllegalStateException::class.java) {
            IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite, mapOf(request.client.id to receipt))
        }

        assertEquals(before, rawImportVerificationState(ignite))
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `offline inventory refuses existing retired metadata or independent will records`(will: Boolean): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val request = inventoryRequest()
        val receipt = store.importOfflineSession(request)
        val headers = ignite.cache<String, Any>(IgniteOwnedSessionStorage.HEADER_CACHE_NAME)
            .withKeepBinary<String, BinaryObject>()
        if (will) {
            store.activate(store.beginConnect(sessionRequest(ignite, "will-source", 0xFFFFFFFFL).copy(
                will = SessionWillSpec(JsonPublishMessage(0, 1, false, false, "status/offline", byteArrayOf(1))))))
            assertTrue(headers.remove("will-source"))
            val work = ignite.cache<Any, Any>(IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME)
                .withKeepBinary<Any, BinaryObject>().filter {
                    it.value.type().typeName() == "com.wind.taiyi.storage.ignite.StoredPublication"
                }
            assertEquals(1, work.size, "Only the independent Will work remains in addition to quota controls")
        } else {
            val original = checkNotNull(headers.get(request.client.id))
            store.activate(store.beginConnect(sessionRequest(ignite, request.client.id, 0xFFFFFFFFL).copy(cleanStart = true)))
            headers.put(request.client.id, original)
            assertEquals(1, ignite.cache<Any, Any>(IgniteOwnedSessionStorage.CLEANUP_CACHE_NAME).size())
        }
        val before = rawImportVerificationState(ignite)

        val failure = assertThrows(IllegalStateException::class.java) {
            IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite, mapOf(request.client.id to receipt))
        }

        assertTrue(failure.message.orEmpty().contains(if (will) IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME
            else IgniteOwnedSessionStorage.CLEANUP_CACHE_NAME))
        assertEquals(before, rawImportVerificationState(ignite))
    }

    @Test
    fun `offline inventory rejects invalid expected identities and digests without creating caches`(): Unit = withIgnite { ignite ->
        val receipt = OfflineSessionImportReceipt("inventory-import", "ab".repeat(32), "cd".repeat(32))
        val names = ignite.cacheNames().toSet()
        val invalid = listOf(mapOf(" " to receipt), mapOf("device" to receipt.copy(importId = " ")),
            mapOf("device" to receipt.copy(sourceDigest = "AB".repeat(32))),
            mapOf("device" to receipt.copy(dataDigest = "cd".repeat(31))))

        invalid.forEach { expected ->
            assertThrows(IllegalArgumentException::class.java) {
                IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite, expected)
            }
        }

        assertEquals(names, ignite.cacheNames().toSet())
    }

    @Test
    fun `offline inventory rejects incompatible existing cache schemas without replacing them`(): Unit = withIgnite { ignite ->
        ignite.createCache(CacheConfiguration<String, String>(IgniteOwnedSessionStorage.HEADER_CACHE_NAME)
            .setTypes(String::class.java, String::class.java))
        val names = ignite.cacheNames().toSet()
        val before = rawImportVerificationState(ignite)

        assertThrows(IllegalArgumentException::class.java) {
            IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite, emptyMap())
        }

        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals(before, rawImportVerificationState(ignite))
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `offline inventory validates expiry and eviction policies before scanning any cache`(eviction: Boolean): Unit = withIgnite { ignite ->
        val request = inventoryRequest()
        val receipt = storage(ignite).importOfflineSession(request)
        val headers = ignite.cache<String, Any>(IgniteOwnedSessionStorage.HEADER_CACHE_NAME)
            .withKeepBinary<String, BinaryObject>()
        val original = checkNotNull(headers.get(request.client.id))
        headers.put(request.client.id, original.toBuilder()
            .setField("importReceipt", receipt.copy(importId = "unexpected-import")).build())
        @Suppress("UNCHECKED_CAST")
        val configurationClass = CacheConfiguration::class.java as Class<CacheConfiguration<Any, Any>>
        val cacheName = IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME
        val replacement = CacheConfiguration(ignite.cache<Any, Any>(cacheName).getConfiguration(configurationClass))
        if (eviction) replacement.setOnheapCacheEnabled(true).setEvictionPolicyFactory(LruEvictionPolicyFactory<Any, Any>(1))
        else replacement.setExpiryPolicyFactory(AccessedExpiryPolicy.factoryOf(Duration(TimeUnit.DAYS, 1)))
        ignite.destroyCache(cacheName)
        ignite.createCache(replacement)
        val names = ignite.cacheNames().toSet()
        val before = rawImportVerificationState(ignite)

        // A header scan would report the corrupt receipt first; the later cache policy must win.
        val failure = assertThrows(IllegalArgumentException::class.java) {
            IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite, mapOf(request.client.id to receipt))
        }

        assertTrue(failure.message.orEmpty().contains(cacheName))
        assertTrue(failure.message.orEmpty().contains(if (eviction) "evict" else "expire"))
        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals(before, rawImportVerificationState(ignite))
    }

    private fun inventoryRequest() = OfflineSessionImport("inventory-import", "ab".repeat(32),
        ClientRecord("inventory-device", false, lastLoginAt = 1000), "inventory-session", 5, 0xFFFFFFFFL, 2000, true,
        subscriptions = listOf(
            SubscriptionRecord("old-a", "inventory-device", "inventory/a", 1, "old-node", "inventory"),
            SubscriptionRecord("old-b", "inventory-device", "inventory/b", 2, "old-node", "inventory")),
        outbound = listOf(inflightFixture(InflightDirection.OUTBOUND)))

    enum class InventoryChild { SUBSCRIPTION, OUTBOUND }
    enum class InventoryChildDamage { MISSING, UNINDEXED, RETIRED, ORPHAN, SHADOW_KEY }
    enum class InventoryHeaderDamage { IMPORT_ID, SOURCE_DIGEST, DATA_DIGEST, INDEX_MISSING_CHILD, INDEX_REMOVED, EXTRA_HEADER }

    @Test
    fun `offline import verification checks stored data without opening a connection`(): Unit = withIgnite { ignite ->
        val importer = storage(ignite)
        val clientId = "verified-import-device"
        val request = OfflineSessionImport("verified-import", "ab".repeat(32),
            ClientRecord(clientId, false, "old-node", "sensor", "model-a", "1.2", 1000, 2000, 900),
            "verified-session", 5, 0xFFFFFFFFL, 2000, true,
            listOf(SubscriptionRecord("old", clientId, "verify/+", 2, "old-node", "verify",
                noLocal = true, retainAsPublished = true, retainHandling = 1, createdAt = 1500,
                subscriptionIdentifier = 23)),
            emptyList(),
            listOf(inflightFixture(InflightDirection.OUTBOUND)))
        val receipt = importer.importOfflineSession(request)
        val names = ignite.cacheNames().toSet()
        val before = names.associateWith { name ->
            ignite.cache<Any, Any>(name).associate { it.key to it.value }
        }

        val reader = storage(ignite)
        assertEquals(receipt, reader.verifyOfflineSessionImport(request))
        assertEquals(receipt, reader.verifyOfflineSessionImport(request))

        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals(before, names.associateWith { name ->
            ignite.cache<Any, Any>(name).associate { it.key to it.value }
        })
        val header = requireNotNull(ignite.cache<String, SessionRoutingHeader>(
            IgniteOwnedSessionStorage.HEADER_CACHE_NAME).get(clientId))
        assertNull(header.owner)
        assertFalse(header.online)
    }

    @Test
    fun `offline import retry reestablishes durability after a barrier failure`(): Unit = withIgnite { ignite ->
        val barrierCalls = AtomicInteger()
        val store = storage(ignite, durabilityBarrier = {
            if (barrierCalls.getAndIncrement() == 0) error("simulated WAL barrier failure")
        })
        val request = inventoryRequest()

        assertThrows(IllegalStateException::class.java) { store.importOfflineSession(request) }
        assertEquals(1, barrierCalls.get())

        val receipt = store.importOfflineSession(request)
        assertEquals(request.importId, receipt.importId)
        assertEquals(2, barrierCalls.get(), "A retry after a failed barrier must flush again")
    }

    @Test
    fun `offline import verification rejects numeric property type changes with the original receipt`(): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val clientId = "typed-import-device"
        val publication = JsonPublishMessage(71, 2, true, false, "source/outbound", byteArrayOf(2, 0, -2),
            JsonArray().add(JsonObject().put("id", 0x01).put("val", 1)))
        val message = inflightFixture(InflightDirection.OUTBOUND).copy(message = publication.toMqttPublishMessage())
        val request = OfflineSessionImport("typed-import", "ab".repeat(32),
            ClientRecord(clientId, false, lastLoginAt = 1000), "typed-session", 5, 0xFFFFFFFFL, 2000, true,
            outbound = listOf(message))
        val receipt = store.importOfflineSession(request)
        val cache = ignite.cache<Any, SerializableInflightMessage>(IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME)
        val entry = cache.single()
        val properties = requireNotNull(entry.value.message.properties).copy()
        properties.getJsonObject(0).put("val", 1L)
        val changed = entry.value.copy(message = entry.value.message.copy(properties = properties))
        // Vert.x JSON equality treats these values as equal, unlike the typed import digest.
        assertEquals(entry.value, changed)
        cache.put(entry.key, changed)
        assertEquals(receipt, store.importOfflineSession(request))

        assertThrows(IllegalStateException::class.java) { store.verifyOfflineSessionImport(request) }

        assertTrue(cache.get(entry.key).message.properties?.getJsonObject(0)?.getValue("val") is Long)
        assertEquals(receipt, store.importOfflineSession(request))
    }

    @Test
    fun `offline verification rejects a missing target without creating data`(): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val request = OfflineSessionImport("missing-import", "ab".repeat(32),
            ClientRecord("missing-import-device", false, lastLoginAt = 1000),
            "missing-import-session", 5, 0xFFFFFFFFL, 2000, true)
        val before = rawImportVerificationState(ignite)

        assertThrows(IllegalStateException::class.java) { store.verifyOfflineSessionImport(request) }

        assertNull(store.getClient(request.client.id))
        assertEquals(before, rawImportVerificationState(ignite))
    }

    @ParameterizedTest(name = "closed import={0}")
    @EnumSource(ImportVerifyClosedCase::class)
    fun `offline verification accepts unchanged empty metadata and expired imports`(
        case: ImportVerifyClosedCase
    ): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val importer = storage(ignite, clock)
        val clientId = "closed-verification-device"
        val metadataOnly = case == ImportVerifyClosedCase.METADATA_ONLY
        val expired = case == ImportVerifyClosedCase.EXPIRED_FINITE || case == ImportVerifyClosedCase.EXPIRED_ZERO
        val expiry = when (case) {
            ImportVerifyClosedCase.EMPTY_PERSISTENT -> 0xFFFFFFFFL
            ImportVerifyClosedCase.EXPIRED_FINITE -> 1L
            ImportVerifyClosedCase.METADATA_ONLY, ImportVerifyClosedCase.EXPIRED_ZERO -> 0L
        }
        val request = OfflineSessionImport("closed-verification", "ab".repeat(32),
            ClientRecord(clientId, false, deviceType = "sensor", lastLoginAt = 1000, createdAt = 900),
            "closed-verification-session".takeUnless { metadataOnly }, 5, expiry, clock.millis(), true,
            subscriptions = if (expired) listOf(SubscriptionRecord("old", clientId,
                "expired/+", 2, "old-node", "expired", createdAt = 1500)) else emptyList(),
            outbound = if (expired) listOf(inflightFixture(InflightDirection.OUTBOUND)) else emptyList())
        val receipt = importer.importOfflineSession(request)
        if (expired) clock.setMillis(request.closedAtMillis + expiry * 1000 + 1)
        val reader = storage(ignite, clock)
        val before = rawImportVerificationState(ignite)

        // Verification checks physical fidelity even when a future CONNECT would not restore it.
        assertEquals(receipt, reader.verifyOfflineSessionImport(request))
        assertEquals(receipt, reader.verifyOfflineSessionImport(request))

        assertEquals(before, rawImportVerificationState(ignite))
        val header = checkNotNull(ignite.cache<String, SessionRoutingHeader>(
            IgniteOwnedSessionStorage.HEADER_CACHE_NAME).get(clientId))
        assertNull(header.owner)
        assertFalse(header.online)
        assertEquals(receipt, reader.importOfflineSession(request))
        assertEquals(before, rawImportVerificationState(ignite))
    }

    @ParameterizedTest(name = "current lifecycle={0}")
    @EnumSource(ImportVerifyLifecycleCase::class)
    fun `offline verification refuses active draining pending and expired pending without mutation`(
        case: ImportVerifyLifecycleCase
    ): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val clientId = "lifecycle-verification-device"
        val request = OfflineSessionImport("lifecycle-verification", "ab".repeat(32),
            ClientRecord(clientId, false, lastLoginAt = 1000), "lifecycle-verification-session",
            5, 0xFFFFFFFFL, clock.millis(), true,
            outbound = listOf(inflightFixture(InflightDirection.OUTBOUND)))
        val receipt = store.importOfflineSession(request)
        val claim = store.beginConnect(sessionRequest(ignite, clientId, 0xFFFFFFFFL))
        when (case) {
            ImportVerifyLifecycleCase.ACTIVE -> store.activate(claim)
            ImportVerifyLifecycleCase.DRAINING -> store.disconnect(store.activate(claim).owner)
            ImportVerifyLifecycleCase.PENDING -> Unit
            ImportVerifyLifecycleCase.EXPIRED_PENDING -> clock.setMillis(claim.deadlineAtMillis)
        }
        val before = rawImportVerificationState(ignite)

        // Import retry confirms provenance only; it cannot stand in for inspecting current data.
        assertEquals(receipt, store.importOfflineSession(request))
        assertThrows(IllegalStateException::class.java) { store.verifyOfflineSessionImport(request) }

        // Includes owner, state and the complete pending claim. Expiry must not trigger abandon.
        assertEquals(before, rawImportVerificationState(ignite))
        assertEquals(receipt, store.importOfflineSession(request))
        assertEquals(before, rawImportVerificationState(ignite))
    }

    @ParameterizedTest(name = "raw header damage={0}")
    @EnumSource(ImportVerifyHeaderDamage::class)
    fun `offline verification rejects raw header metadata receipt and index changes without repair`(
        damage: ImportVerifyHeaderDamage
    ): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val clientId = "header-verification-device"
        val request = OfflineSessionImport("header-verification", "ab".repeat(32),
            ClientRecord(clientId, false, deviceType = "sensor", lastLoginAt = 1000),
            "header-verification-session", 5, 0xFFFFFFFFL, 2000, true,
            subscriptions = listOf(SubscriptionRecord("old", clientId, "header/+", 2, "old-node", "header")),
            outbound = listOf(inflightFixture(InflightDirection.OUTBOUND)))
        val receipt = store.importOfflineSession(request)
        val headers = ignite.cache<String, Any>(IgniteOwnedSessionStorage.HEADER_CACHE_NAME)
            .withKeepBinary<String, BinaryObject>()
        val original = checkNotNull(headers.get(clientId))
        val changed = original.toBuilder().apply {
            when (damage) {
                ImportVerifyHeaderDamage.CLOSE_TIME -> setField("closedAtMillis", request.closedAtMillis + 1)
                ImportVerifyHeaderDamage.RAW_CLIENT_CONNECTION_FLAG -> {
                    // getClient projects this flag back to false; raw verification must see it.
                    val client = checkNotNull(original.field<BinaryObject>("clientRecord"))
                    setField("clientRecord", client.toBuilder().setField("isConnected", true).build())
                }
                ImportVerifyHeaderDamage.RECEIPT_IMPORT_ID ->
                    setField("importReceipt", receipt.copy(importId = "different-import"))
                ImportVerifyHeaderDamage.RECEIPT_SOURCE_DIGEST ->
                    setField("importReceipt", receipt.copy(sourceDigest = "cd".repeat(32)))
                ImportVerifyHeaderDamage.RECEIPT_DATA_DIGEST ->
                    setField("importReceipt", receipt.copy(dataDigest = "ef".repeat(32)))
                ImportVerifyHeaderDamage.OUTBOUND_INDEX -> {
                    // The physical child remains; only its indexed view and charge are omitted.
                    setField("outboundPacketIds", emptySet<Int>())
                    setField("outboundBytes", 0L)
                }
            }
        }.build()
        headers.put(clientId, changed)
        val before = rawImportVerificationState(ignite)

        assertThrows(IllegalStateException::class.java) { store.verifyOfflineSessionImport(request) }

        assertEquals(changed, headers.get(clientId))
        assertEquals(before, rawImportVerificationState(ignite))
        if (damage == ImportVerifyHeaderDamage.RECEIPT_IMPORT_ID ||
            damage == ImportVerifyHeaderDamage.RECEIPT_SOURCE_DIGEST ||
            damage == ImportVerifyHeaderDamage.RECEIPT_DATA_DIGEST) {
            assertThrows(IllegalStateException::class.java) { store.importOfflineSession(request) }
        } else {
            assertEquals(receipt, store.importOfflineSession(request))
        }
        assertEquals(before, rawImportVerificationState(ignite))
    }

    @Test
    fun `offline verification rejects reordered outbound header without repairing it`(): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val clientId = "ordered-header-verification-device"
        val outgoing = inflightFixture(InflightDirection.OUTBOUND).copy(createdAt = 1_700_000_000_000L)
        val request = OfflineSessionImport("ordered-header-verification", "ab".repeat(32),
            ClientRecord(clientId, false, lastLoginAt = 1000), "ordered-header-verification-session",
            5, 0xFFFFFFFFL, 2000, true,
            outbound = listOf(outgoing.copy(messageId = 1), outgoing.copy(messageId = 2)))
        val receipt = store.importOfflineSession(request)
        assertEquals(receipt, store.verifyOfflineSessionImport(request))
        val headers = ignite.cache<String, Any>(IgniteOwnedSessionStorage.HEADER_CACHE_NAME)
            .withKeepBinary<String, BinaryObject>()
        val original = checkNotNull(headers.get(clientId))
        assertEquals(listOf(1, 2), checkNotNull(original.field<Set<Int>>("outboundPacketIds")).toList())
        // Membership and every child stay intact; only the persisted replay sequence is damaged.
        val changed = original.toBuilder().setField("outboundPacketIds", linkedSetOf(2, 1)).build()
        headers.put(clientId, changed)
        assertEquals(listOf(2, 1), checkNotNull(headers.get(clientId).field<Set<Int>>("outboundPacketIds")).toList())
        val before = rawImportVerificationState(ignite)

        assertThrows(IllegalStateException::class.java) { store.verifyOfflineSessionImport(request) }

        assertEquals(before, rawImportVerificationState(ignite))
        assertEquals(changed, headers.get(clientId))
        assertEquals(listOf(2, 1), checkNotNull(headers.get(clientId).field<Set<Int>>("outboundPacketIds")).toList())
        assertEquals(receipt, store.importOfflineSession(request))
        assertEquals(before, rawImportVerificationState(ignite))
        assertEquals(listOf(2, 1), checkNotNull(headers.get(clientId).field<Set<Int>>("outboundPacketIds")).toList())
    }

    @ParameterizedTest(name = "raw subscription damage={0}")
    @EnumSource(ImportVerifySubscriptionDamage::class)
    fun `offline verification rejects missing or changed indexed subscriptions without repair`(
        damage: ImportVerifySubscriptionDamage
    ): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val clientId = "subscription-verification-device"
        val request = OfflineSessionImport("subscription-verification", "ab".repeat(32),
            ClientRecord(clientId, false, lastLoginAt = 1000), "subscription-verification-session",
            5, 0xFFFFFFFFL, 2000, true,
            subscriptions = listOf(SubscriptionRecord("old", clientId, "verify/+", 2, "old-node", "verify",
                noLocal = true, retainAsPublished = true, retainHandling = 1, createdAt = 1500,
                subscriptionIdentifier = 23)))
        val receipt = store.importOfflineSession(request)
        val cache = ignite.cache<Any, SubscriptionRecord>(IgniteOwnedSessionStorage.SUBSCRIPTION_CACHE_NAME)
        val entry = cache.single()
        val keyOpaque = entry.key
        when (damage) {
            ImportVerifySubscriptionDamage.MISSING -> assertTrue(cache.remove(keyOpaque))
            ImportVerifySubscriptionDamage.RAW_ROUTING_NODE -> {
                // Preparing stored values again would erase this alteration by normalizing nodeId.
                cache.put(keyOpaque, entry.value.copy(nodeId = "unexpected-node"))
            }
        }
        val before = rawImportVerificationState(ignite)

        assertEquals(receipt, store.importOfflineSession(request))
        assertThrows(IllegalStateException::class.java) { store.verifyOfflineSessionImport(request) }

        assertEquals(before, rawImportVerificationState(ignite))
        if (damage == ImportVerifySubscriptionDamage.MISSING) assertNull(cache.get(keyOpaque))
        else assertEquals("unexpected-node", cache.get(keyOpaque).nodeId)
        assertEquals(receipt, store.importOfflineSession(request))
        assertEquals(before, rawImportVerificationState(ignite))
    }

    @ParameterizedTest(name = "direction={0}, raw inflight damage={1}")
    @CsvSource("OUTBOUND,MISSING", "OUTBOUND,PAYLOAD", "OUTBOUND,STATUS", "OUTBOUND,RETRY_COUNT", "OUTBOUND,ACTUAL_TOPIC")
    fun `offline verification checks durable outbound state without repair`(
        direction: InflightDirection, damage: ImportVerifyInflightDamage
    ): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val clientId = "inflight-verification-device"
        val request = OfflineSessionImport("inflight-verification", "ab".repeat(32),
            ClientRecord(clientId, false, lastLoginAt = 1000), "inflight-verification-session",
            5, 0xFFFFFFFFL, 2000, true,
            outbound = listOf(inflightFixture(InflightDirection.OUTBOUND)))
        val receipt = store.importOfflineSession(request)
        val cache = ignite.cache<Any, SerializableInflightMessage>(IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME)
        // Select by the known fixture data; keep the storage key opaque.
        val entry = cache.single { it.value.actualTopic == inflightFixture(direction).actualTopic }
        val keyOpaque = entry.key
        val original = entry.value
        val changed = when (damage) {
            ImportVerifyInflightDamage.MISSING -> null
            ImportVerifyInflightDamage.PAYLOAD -> original.copy(message = original.message.copy(
                payload = original.message.payload.copyOf().also { it[0] = (it[0].toInt() xor 1).toByte() }))
            ImportVerifyInflightDamage.STATUS -> original.copy(status = InflightStatus.PENDING)
            ImportVerifyInflightDamage.RETRY_COUNT -> original.copy(retryCount = original.retryCount + 1)
            ImportVerifyInflightDamage.ACTUAL_TOPIC -> original.copy(actualTopic = "different/resolved/topic")
        }
        if (changed == null) assertTrue(cache.remove(keyOpaque)) else cache.put(keyOpaque, changed)
        val before = rawImportVerificationState(ignite)

        assertEquals(receipt, store.importOfflineSession(request))
        assertThrows(IllegalStateException::class.java) { store.verifyOfflineSessionImport(request) }

        assertEquals(before, rawImportVerificationState(ignite))
        assertEquals(changed, cache.get(keyOpaque))
        assertEquals(receipt, store.importOfflineSession(request))
        assertEquals(before, rawImportVerificationState(ignite))
    }

    private fun rawImportVerificationState(ignite: Ignite): Map<String, Map<Any, Any>> =
        ignite.cacheNames().associateWith { name ->
            ignite.cache<Any, Any>(name).withKeepBinary<Any, Any>().associate { it.key to it.value }
        }

    enum class ImportVerifyClosedCase { EMPTY_PERSISTENT, METADATA_ONLY, EXPIRED_FINITE, EXPIRED_ZERO }
    enum class ImportVerifyLifecycleCase { ACTIVE, DRAINING, PENDING, EXPIRED_PENDING }
    enum class ImportVerifyHeaderDamage {
        CLOSE_TIME, RAW_CLIENT_CONNECTION_FLAG, RECEIPT_IMPORT_ID, RECEIPT_SOURCE_DIGEST,
        RECEIPT_DATA_DIGEST, OUTBOUND_INDEX
    }
    enum class ImportVerifySubscriptionDamage { MISSING, RAW_ROUTING_NODE }
    enum class ImportVerifyInflightDamage { MISSING, PAYLOAD, STATUS, RETRY_COUNT, ACTUAL_TOPIC }

    @Test
    fun `offline import restores its full child budget through first connect`(): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val clientId = "full-budget-import"
        val outgoing = inflightFixture(InflightDirection.OUTBOUND)
        val request = OfflineSessionImport("full-budget", "ab".repeat(32),
            ClientRecord(clientId, false, lastLoginAt = 1000), "full-budget-session", 5,
            0xFFFFFFFFL, 2000, true,
            subscriptions = (1..500).map { SubscriptionRecord("old-$it", clientId,
                "budget/$it", 1, "retired-node", "budget", createdAt = 1500) },
            outbound = (1..500).map { outgoing.copy(messageId = it) })

        val receipt = store.importOfflineSession(request)
        val reader = storage(ignite)
        assertEquals(receipt, reader.importOfflineSession(request))
        assertEquals(receipt, reader.verifyOfflineSessionImport(request))
        val connected = reader.activate(reader.beginConnect(sessionRequest(ignite, clientId, 0xFFFFFFFFL)))
        assertTrue(connected.sessionPresent)
        assertEquals("full-budget-session", connected.owner.sessionId)
        val snapshot = reader.snapshot(connected.owner)
        assertEquals(500, snapshot.subscriptions.size)
        assertTrue(snapshot.receipts.isEmpty())
        assertEquals((1..500).toSet(), snapshot.outbound.map { it.messageId }.toSet())
        assertTrue(snapshot.subscriptions.all { it.sessionOwner == connected.owner })
    }

    @ParameterizedTest(name = "persistent={0}, pending={1}")
    @CsvSource("true,ABANDON", "true,EXPIRE", "false,ABANDON", "false,EXPIRE")
    fun `offline empty session and metadata survive abandoned or expired first claims`(
        persistent: Boolean, release: PendingRelease
    ): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val importer = storage(ignite, clock)
        val clientId = "empty-import-device"
        val importedSessionId = "empty-import-session".takeIf { persistent }
        val input = OfflineSessionImport("empty-import", "ab".repeat(32),
            ClientRecord(clientId, false, deviceType = "sensor", lastLoginAt = 1000, createdAt = 900),
            importedSessionId, 5, if (persistent) 0xFFFFFFFFL else 0L, clock.millis(), true)
        val receipt = importer.importOfflineSession(input)
        val abandoned = importer.beginConnect(sessionRequest(ignite, clientId, 0xFFFFFFFFL))
        if (release == PendingRelease.ABANDON) importer.abandon(abandoned)
        else clock.setMillis(abandoned.deadlineAtMillis)

        val reader = storage(ignite, clock)
        val offline = requireNotNull(reader.getClient(clientId))
        assertFalse(offline.isConnected)
        assertNull(offline.sessionOwner)
        assertEquals("sensor", offline.deviceType)
        assertEquals(receipt, reader.importOfflineSession(input))
        val replacementClaim = reader.beginConnect(sessionRequest(ignite, clientId, 0xFFFFFFFFL))
        importer.abandon(abandoned) // A late cancellation cannot erase metadata or the replacement claim.
        val connected = reader.activate(replacementClaim)

        assertEquals(persistent, connected.sessionPresent)
        if (persistent) assertEquals(importedSessionId, connected.owner.sessionId)
        assertEquals(1L, connected.owner.epoch)
        val snapshot = reader.snapshot(connected.owner)
        assertTrue(snapshot.online)
        assertTrue(snapshot.subscriptions.isEmpty())
        assertTrue(snapshot.receipts.isEmpty())
        assertTrue(snapshot.outbound.isEmpty())
        assertEquals(900L, requireNotNull(reader.getClient(clientId)).createdAt)
    }

    @Test
    fun `offline import retries never overwrite current session data or a native session`(): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val clientId = "retry-import-device"
        val a = SubscriptionRecord("old-a", clientId, "a/+", 1, "old-node", "a")
        val z = SubscriptionRecord("old-z", clientId, "z/+", 2, "old-node", "z")
        val outbound = inflightFixture(InflightDirection.OUTBOUND)
        val input = OfflineSessionImport("retry-import", "ab".repeat(32),
            ClientRecord(clientId, false, deviceModel = "source", lastLoginAt = 1000),
            "retry-import-session", 5, 0xFFFFFFFFL, 2000, true,
            subscriptions = listOf(z, a), outbound = listOf(outbound))
        val receipt = store.importOfflineSession(input)
        assertEquals(receipt, storage(ignite).importOfflineSession(input.copy(subscriptions = listOf(a, z))))
        listOf(input.copy(importId = "other-import"), input.copy(sourceDigest = "cd".repeat(32)),
            input.copy(client = input.client.copy(deviceModel = "changed")),
            input.copy(outbound = listOf(outbound.copy(retryCount = 8)))).forEach { conflicting ->
            assertThrows(IllegalStateException::class.java) { store.importOfflineSession(conflicting) }
        }

        val connected = store.activate(store.beginConnect(sessionRequest(ignite, clientId, 0xFFFFFFFFL)))
        assertTrue(connected.sessionPresent)
        store.unsubscribe(connected.owner, "a/+")
        store.removeInflight(connected.owner, InflightDirection.OUTBOUND, 7)
        store.updateClient(connected.owner, requireNotNull(store.getClient(clientId)).copy(deviceModel = "current"))
        assertEquals(receipt, store.importOfflineSession(input))
        val snapshot = store.snapshot(connected.owner)
        assertTrue(snapshot.online)
        assertEquals(connected.owner, snapshot.owner)
        assertEquals(listOf("z/+"), snapshot.subscriptions.map { it.topicFilter })
        assertTrue(snapshot.outbound.isEmpty())
        assertEquals("current", requireNotNull(store.getClient(clientId)).deviceModel)

        val native = store.activate(store.beginConnect(sessionRequest(ignite, "native-device", 0xFFFFFFFFL)))
        assertThrows(IllegalStateException::class.java) {
            store.importOfflineSession(input.copy(client = input.client.copy(id = native.owner.clientId),
                subscriptions = emptyList()))
        }
        assertEquals(native.owner, store.snapshot(native.owner).owner)
    }

    @ParameterizedTest(name = "cleanStart={0}")
    @ValueSource(booleans = [true, false])
    fun `clean start or expiry retires imported children with bounded cleanup`(cleanStart: Boolean): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val clientId = "retired-import-device"
        val oldSessionId = "retired-import-session"
        val subscription = SubscriptionRecord("old", clientId, "cleanup/+", 1, "old-node", "cleanup")
        val input = OfflineSessionImport("retired-import", "ab".repeat(32),
            ClientRecord(clientId, false, lastLoginAt = 1000), oldSessionId,
            5, 1, clock.millis(), true, listOf(subscription),
            emptyList(), listOf(inflightFixture(InflightDirection.OUTBOUND)))
        store.importOfflineSession(input)
        assertThrows(IllegalStateException::class.java) { store.cleanupRetiredSession(clientId, oldSessionId, 1) }
        if (!cleanStart) clock.setMillis(clock.millis() + 999)
        val request = sessionRequest(ignite, clientId, 0xFFFFFFFFL).copy(cleanStart = cleanStart)
        val claim = store.beginConnect(request)
        if (!cleanStart) clock.setMillis(clock.millis() + 1)
        val replacement = store.activate(claim)
        assertFalse(replacement.sessionPresent)
        assertNotEquals(oldSessionId, replacement.owner.sessionId)
        val empty = store.snapshot(replacement.owner)
        assertTrue(empty.subscriptions.isEmpty())
        assertTrue(empty.receipts.isEmpty())
        assertTrue(empty.outbound.isEmpty())

        // Reuse every old topic / identifier to verify cleanup addresses the retired sid only.
        store.subscribe(replacement.owner, listOf(subscription.copy(qos = 2)))
        store.saveSessionMessage(replacement.owner, InflightDirection.INBOUND,
            inflightFixture(InflightDirection.INBOUND).copy(actualTopic = "new/inbound"))
        store.saveSessionMessage(replacement.owner, InflightDirection.OUTBOUND,
            inflightFixture(InflightDirection.OUTBOUND).copy(actualTopic = "new/outbound"))
        repeat(2) { page ->
            val reader = storage(ignite, clock)
            val result = reader.cleanupRetiredSession(clientId, oldSessionId, 1)
            assertEquals(1, result.processedRecords)
            assertEquals(1, result.removedRecords)
            assertEquals(page == 1, result.complete)
            val current = reader.snapshot(replacement.owner)
            assertEquals(2, current.subscriptions.single().qos)
            assertEquals("new/inbound", requireNotNull(current.receipts.single().publication).topicName)
            assertEquals("new/outbound", current.outbound.single().actualTopic)
        }
        val retry = store.cleanupRetiredSession(clientId, oldSessionId, 1)
        assertEquals(0, retry.processedRecords)
        assertEquals(0, retry.removedRecords)
        assertTrue(retry.complete)
        assertThrows(IllegalStateException::class.java) { store.importOfflineSession(input) }
        assertThrows(IllegalStateException::class.java) {
            store.cleanupRetiredSession(clientId, replacement.owner.sessionId, 1)
        }
        assertEquals(replacement.owner, store.snapshot(replacement.owner).owner)
    }

    @Test
    fun `offline import snapshots external metadata publication and child containers`(): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val clientId = "detached-import-device"
        val client = ClientRecord(clientId, false, "old-node", "sensor", "model-a", "1.2", 1000, 2000, 900)
        val properties = MqttProperties().apply {
            add(MqttProperties.StringProperty(MqttProperties.MqttPropertyType.CONTENT_TYPE.value(), "application/json"))
        }
        val payload = Buffer.buffer(byteArrayOf(2, 0, -2))
        val source = inflightFixture(InflightDirection.OUTBOUND)
        val message = source.copy(message = MqttPublishMessage.create(71, MqttQoS.EXACTLY_ONCE,
            true, false, "source/outbound", payload, properties))
        val subscriptions = mutableListOf(SubscriptionRecord("old", clientId, "detached/+", 1, "old-node", "detached", createdAt = 1500))
        val outbound = mutableListOf(message)
        val input = OfflineSessionImport("detached-import", "ab".repeat(32), client,
            "detached-import-session", 5, 0xFFFFFFFFL, 2000, true,
            subscriptions = subscriptions, outbound = outbound)
        val receipt = store.importOfflineSession(input)
        client.deviceModel = "mutated"
        client.nodeId = "wrong-node"
        payload.setByte(0, 99)
        properties.add(MqttProperties.StringProperty(MqttProperties.MqttPropertyType.RESPONSE_TOPIC.value(), "mutated/topic"))
        message.retryCount = 99
        message.status = InflightStatus.FAILED
        subscriptions.clear()
        outbound.clear()

        val reader = storage(ignite)
        assertEquals("model-a", requireNotNull(reader.getClient(clientId)).deviceModel)
        val restored = reader.activate(reader.beginConnect(sessionRequest(ignite, clientId, 0xFFFFFFFFL)))
        assertTrue(restored.sessionPresent)
        val snapshot = reader.snapshot(restored.owner)
        assertEquals("detached/+", snapshot.subscriptions.single().topicFilter)
        assertInflightFields(inflightFixture(InflightDirection.OUTBOUND), snapshot.outbound.single())
        val pristine = input.copy(client = ClientRecord(clientId, false, "old-node", "sensor", "model-a", "1.2", 1000, 2000, 900),
            subscriptions = listOf(SubscriptionRecord("old", clientId, "detached/+", 1, "old-node", "detached", createdAt = 1500)),
            outbound = listOf(inflightFixture(InflightDirection.OUTBOUND)))
        assertEquals(receipt, reader.importOfflineSession(pristine))
    }


    @Test
    fun `malformed duplicate and oversized offline imports leave no target data and permit corrected retry`(): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val clientId = "invalid-import-device"
        val subscription = SubscriptionRecord("old", clientId, "invalid/+", 1, "old-node", "invalid", createdAt = 1500)
        val inbound = inflightFixture(InflightDirection.INBOUND)
        val outbound = inflightFixture(InflightDirection.OUTBOUND)
        val valid = OfflineSessionImport("invalid-import", "ab".repeat(32),
            ClientRecord(clientId, false, deviceType = "sensor", lastLoginAt = 1000),
            "invalid-import-session", 5, 0xFFFFFFFFL, 2000, true,
            listOf(subscription), emptyList(), listOf(outbound))

        // Native Buffer has a real 16 MiB payload. Its canonical record exceeds the limit once
        // metadata is included; the public wrapper detects a payload copy attempted before rejection.
        val largePayload = Buffer.buffer(ByteArray(16 * 1024 * 1024))
        val noCopyPayload = object : Buffer by largePayload {
            override fun getBytes(): ByteArray = throw AssertionError("Oversized payload must be rejected before copying")
        }
        val oversizedPublication = object : MqttPublishMessage by outbound.message {
            override fun payload(): Buffer = noCopyPayload
        }
        val cases = listOf(
            "unsupported protocol" to valid.copy(protocolVersion = 3),
            "negative expiry" to valid.copy(expiryIntervalSeconds = -1),
            "overflowing unsigned expiry" to valid.copy(expiryIntervalSeconds = 0x100000000L),
            "negative close time" to valid.copy(closedAtMillis = -1),
            "unsettled Will" to valid.copy(willSettled = false),
            "metadata with children" to valid.copy(sessionId = null, expiryIntervalSeconds = 0),
            "duplicate filter" to valid.copy(subscriptions = listOf(subscription, subscription.copy(id = "other-old-id"))),
            "legacy inbound without exchange identity" to valid.copy(inbound = listOf(inbound)),
            "duplicate legacy inbound packet" to valid.copy(inbound = listOf(inbound, inbound.copy(retryCount = 9))),
            "duplicate outbound packet" to valid.copy(outbound = listOf(outbound, outbound.copy(retryCount = 9))),
            "oversized canonical record" to valid.copy(outbound = listOf(outbound.copy(message = oversizedPublication)))
        )
        val before = rawImportVerificationState(ignite)
        cases.forEach { (scenario, invalid) ->
            val failure = assertThrows(IllegalArgumentException::class.java, { store.importOfflineSession(invalid) }, scenario)
            if (scenario.contains("legacy inbound")) assertTrue(failure.message.orEmpty().contains("exchange identity"), scenario)
            assertEquals(before, rawImportVerificationState(ignite), scenario)
            assertNull(store.getClient(clientId), scenario)
        }

        // Every failed request used this exact client/import/session identity; none reserves it.
        val receipt = store.importOfflineSession(valid)
        assertEquals(receipt, storage(ignite).importOfflineSession(valid))
        val restored = store.activate(store.beginConnect(sessionRequest(ignite, clientId, 0xFFFFFFFFL)))
        assertTrue(restored.sessionPresent)
        assertEquals("invalid-import-session", restored.owner.sessionId)
        val snapshot = store.snapshot(restored.owner)
        assertEquals("invalid/+", snapshot.subscriptions.single().topicFilter)
        assertTrue(snapshot.receipts.isEmpty(), "Offline import cannot invent a QoS2 exchange identity")
        assertInflightFields(outbound, snapshot.outbound.single())
    }

    @Test
    fun `offline import child budget uses a coherent snapshot during external list growth`(): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val clientId = "growing-import-device"
        val original = inflightFixture(InflightDirection.OUTBOUND)
        val entries = (1..1000).map { original.copy(messageId = it) }
        val extra = original.copy(messageId = 1001, message = object : MqttPublishMessage by original.message {
            override fun payload(): Buffer = throw AssertionError("An entry beyond the child budget was read")
        })
        val backing = CopyOnWriteArrayList(entries)
        val readObserved = CountDownLatch(1)
        val mutationDone = CountDownLatch(1)
        val gated = AtomicBoolean(false)
        fun awaitMutationOnce() {
            if (gated.compareAndSet(false, true)) {
                readObserved.countDown()
                check(mutationDone.await(5, TimeUnit.SECONDS)) { "External list mutation did not complete" }
            }
        }
        // Gate public collection reads while another thread grows an ordinary COW list.
        val input = object : AbstractList<InflightMessage>() {
            override val size: Int get() = backing.size.also { awaitMutationOnce() }
            override fun get(index: Int): InflightMessage = backing[index]
            override fun iterator(): Iterator<InflightMessage> {
                awaitMutationOnce()
                return backing.iterator()
            }
        }
        Executors.newSingleThreadExecutor().use { executor ->
            val mutator = executor.submit {
                try {
                    check(readObserved.await(5, TimeUnit.SECONDS)) { "Import never read the input list" }
                    backing.add(extra)
                } finally { mutationDone.countDown() }
            }
            try {
                val request = OfflineSessionImport("growing-import", "ab".repeat(32),
                    ClientRecord(clientId, false, lastLoginAt = 1000), "growing-session", 5,
                    0xFFFFFFFFL, 2000, true, outbound = input)
                runCatching { store.importOfflineSession(request) }.fold(onSuccess = {
                    assertEquals(1000, ignite.cache<Any, Any>(IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME).size(),
                        "Accepted snapshots must obey the child budget")
                }, onFailure = { failure ->
                    assertTrue(failure is IllegalArgumentException, failure.toString())
                    assertTrue(failure.message.orEmpty().contains("child limit"), failure.message)
                    assertNull(store.getClient(clientId))
                    assertEquals(0, ignite.cache<Any, Any>(IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME).size())
                })
            } finally {
                readObserved.countDown()
                mutationDone.countDown()
                mutator.get(5, TimeUnit.SECONDS)
            }
        }
    }

    @Test
    fun `offline import child collision rolls back its earlier write and permits retry after repair`(): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val clientId = "offline-import-orphan"
        val seedOwner = store.activate(store.beginConnect(SessionConnectRequest(
            clientId, "seed-node", UUID.randomUUID(), "seed-connection", 5, false, 0xFFFFFFFFL
        ))).owner
        val collision = SubscriptionRecord(
            "seed-sub", clientId, "z/collision", 1, seedOwner.nodeId, "z", createdAt = 1000
        )
        store.subscribe(seedOwner, listOf(collision))

        // Public cache operations simulate damage left by an external/old writer.
        // Keys remain opaque Any values: no reflection or constructing private key classes.
        val headers = ignite.cache<String, SessionRoutingHeader>(IgniteOwnedSessionStorage.HEADER_CACHE_NAME)
        val rawSubscriptions = ignite.cache<Any, SubscriptionRecord>(IgniteOwnedSessionStorage.SUBSCRIPTION_CACHE_NAME)
        val oldChildren = rawSubscriptions.associate { it.key to it.value }
        val oldKey = oldChildren.keys.single()
        assertTrue(headers.remove(clientId))
        assertNull(store.getClient(clientId))
        assertEquals(1, rawSubscriptions.size())

        val request = OfflineSessionImport(
            "orphan-import", "cd".repeat(32),
            ClientRecord(clientId, false, lastLoginAt = 1000, lastLeavedAt = 2000, createdAt = 900),
            seedOwner.sessionId, 5, 0xFFFFFFFFL, 2000, true,
            // Deliberately reverse the input. Normalization sorts a/new before z/collision.
            listOf(collision.copy(qos = 2), collision.copy(id = "new-sub", topicFilter = "a/new", shardKey = "a"))
        )
        val cacheNames = ignite.cacheNames().toSet()
        val untouchedCaches = listOf(
            IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME,
            IgniteOwnedSessionStorage.CLEANUP_CACHE_NAME,
            IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME
        )
        val untouchedCounts = untouchedCaches.associateWith { ignite.cache<Any, Any>(it).size() }

        assertThrows(IllegalStateException::class.java) { store.importOfflineSession(request) }

        // Physical data, not only the public header projection: no unindexed a/new remains.
        assertNull(headers.get(clientId))
        assertEquals(0, headers.size())
        assertEquals(oldChildren, rawSubscriptions.associate { it.key to it.value })
        assertEquals(untouchedCounts, untouchedCaches.associateWith { ignite.cache<Any, Any>(it).size() })
        assertEquals(cacheNames, ignite.cacheNames().toSet())
        assertNull(storage(ignite).getClient(clientId))

        // Repair only the simulated orphan. The identical normalized input can now commit.
        assertTrue(rawSubscriptions.remove(oldKey))
        val receipt = store.importOfflineSession(request)
        assertEquals(receipt, storage(ignite).importOfflineSession(request))
        assertEquals(2, rawSubscriptions.size())
        val imported = storage(ignite).currentSubscriptions(clientId = clientId, onlineOnly = false)
        assertEquals(listOf("a/new", "z/collision"), imported.map { it.topicFilter }.sorted())
        assertTrue(imported.all { it.sessionOwner == null && it.nodeId.isEmpty() })
        assertEquals(2, imported.single { it.topicFilter == "z/collision" }.qos)
        val importedHeader = requireNotNull(headers.get(clientId))
        assertNull(importedHeader.owner)
        assertFalse(importedHeader.online)
    }

    @Test
    fun `offline import rejects inconsistent outbound publication qos before writing`(): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val original = inflightFixture(InflightDirection.OUTBOUND)
        val source = original.message
        val invalid = original.copy(
            effectiveQos = MqttQoS.EXACTLY_ONCE, status = InflightStatus.WAITING_FOR_PUBREC,
            message = MqttPublishMessage.create(source.messageId(), MqttQoS.AT_LEAST_ONCE,
                source.isDup, source.isRetain, source.topicName(), source.payload(), source.properties()))
        val input = OfflineSessionImport("invalid-publication", "ab".repeat(32),
            ClientRecord("invalid-device", false, lastLoginAt = 1000), "invalid-session", 5,
            0xFFFFFFFFL, 2000, true)
        fun withMessage(message: InflightMessage) = input.copy(outbound = listOf(message))
        val before = rawImportVerificationState(ignite)

        assertThrows(IllegalArgumentException::class.java) { store.importOfflineSession(withMessage(invalid)) }
        assertEquals(before, rawImportVerificationState(ignite))
        store.importOfflineSession(withMessage(original))
        val reader = storage(ignite)
        val restored = reader.activate(reader.beginConnect(sessionRequest(ignite, input.client.id, 0xFFFFFFFFL)))
        assertTrue(restored.sessionPresent)
        val snapshot = reader.snapshot(restored.owner)
        assertInflightFields(original, snapshot.outbound.single())
        assertTrue(snapshot.receipts.isEmpty())
    }

    @Test
    fun `old header without independent session identity is rejected without changing stored data`(): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val request = sessionRequest(ignite, "old-header-device", 0xFFFFFFFFL)
        val connected = store.activate(store.beginConnect(request))
        store.subscribe(connected.owner, listOf(SubscriptionRecord("old", request.clientId,
            "old/+", 1, request.nodeId, "old")))
        store.disconnect(connected.owner)
        store.completeDisconnection(connected.owner)
        val headers = ignite.cache<String, Any>(IgniteOwnedSessionStorage.HEADER_CACHE_NAME)
            .withKeepBinary<String, BinaryObject>()
        val oldHeader = headers.get(request.clientId).toBuilder().removeField("sessionId").build()
        headers.put(request.clientId, oldHeader)

        val failure = assertThrows(IllegalStateException::class.java) { store.beginConnect(request) }
        assertTrue(failure.message.orEmpty().contains("incompatible session header"))
        assertThrows(IllegalStateException::class.java) { store.currentSubscriptions(onlineOnly = false) }
        assertThrows(IllegalStateException::class.java) { storage(ignite) }
        assertEquals(oldHeader, headers.get(request.clientId))
    }

    @Test
    fun `offline import remains ownerless until first real connection restores outbound state`(): Unit = withIgnite { ignite ->
        val importer = storage(ignite)
        val clientId = "imported-device"
        val oldNode = "retired-node"
        val outgoing = inflightFixture(InflightDirection.OUTBOUND)
        val request = OfflineSessionImport(
            "archive-import-1", "ab".repeat(32),
            ClientRecord(clientId, false, oldNode, "sensor", "model-a", "1.2", 1000, 2000, 900),
            "imported-session", 5, 0xFFFFFFFFL, 2000, true,
            listOf(SubscriptionRecord("old-sub", clientId, "measurements/+", 2, oldNode, "measurements",
                noLocal = true, retainAsPublished = true, retainHandling = 1, createdAt = 1500)),
            emptyList(), listOf(outgoing)
        )
        val legacy = ignite.getOrCreateCache(CacheConfiguration<String, String>(CacheName.SESSIONS))
        legacy.put(clientId, "immutable source retained for separate archive verification")
        val cacheNames = ignite.cacheNames().toSet()

        importer.importOfflineSession(request)
        assertEquals(cacheNames, ignite.cacheNames().toSet())
        assertEquals("immutable source retained for separate archive verification", legacy.get(clientId))
        assertThrows(IllegalStateException::class.java) { LegacySessionMigrationGuard.requireReady(ignite) }

        // Opening another repository must observe durable offline data, without a synthetic CONNECT.
        val reader = storage(ignite)
        val offline = requireNotNull(reader.getClient(clientId))
        assertFalse(offline.isConnected)
        assertNull(offline.sessionOwner)
        assertNull(offline.nodeId)
        assertEquals("sensor", offline.deviceType)
        assertEquals(1000L, offline.lastLoginAt)
        assertEquals(2000L, offline.lastLeavedAt)
        assertEquals(900L, offline.createdAt)
        assertEquals(listOf(clientId), reader.getAllClients().map { it.id })
        assertTrue(reader.currentSubscriptions().isEmpty())
        val importedSubscription = reader.currentSubscriptions(onlineOnly = false).single()
        assertNull(importedSubscription.sessionOwner)
        assertEquals("", importedSubscription.nodeId)
        assertTrue(reader.currentSubscriptions(nodeId = oldNode, onlineOnly = false).isEmpty())
        val header = ignite.cache<String, SessionRoutingHeader>(IgniteOwnedSessionStorage.HEADER_CACHE_NAME).get(clientId)
        assertNull(header.owner)
        assertFalse(header.online)

        val connection = SessionConnectRequest(clientId, "actual-node", UUID.randomUUID(),
            "actual-connection", 5, false, 0xFFFFFFFFL)
        val claim = reader.beginConnect(connection)
        assertNull(claim.predecessor)
        val connected = reader.activate(claim)
        assertTrue(connected.sessionPresent)
        assertEquals("imported-session", connected.owner.sessionId)
        assertEquals(1L, connected.owner.epoch)
        assertEquals(connection.nodeBootId, connected.owner.nodeBootId)
        assertEquals(connection.connectionId, connected.owner.connectionId)
        val snapshot = reader.snapshot(connected.owner)
        val subscription = snapshot.subscriptions.single()
        assertEquals("measurements/+", subscription.topicFilter)
        assertEquals(connected.owner, subscription.sessionOwner)
        assertEquals("actual-node", subscription.nodeId)
        assertTrue(subscription.noLocal)
        assertTrue(subscription.retainAsPublished)
        assertEquals(1, subscription.retainHandling)
        assertTrue(snapshot.receipts.isEmpty(), "An offline import must not synthesize a QoS2 exchange identity")
        assertInflightFields(outgoing, snapshot.outbound.single())
    }

    @Test
    fun `late unsubscription by a previous connection cannot change a restored session`(): Unit = withIgnite { ignite ->
        // Arrange: independent repositories share actual Ignite caches, not local maps or locks.
        val firstStore = storage(ignite)
        val secondStore = storage(ignite)
        val nodeId = ignite.cluster().localNode().consistentId().toString()
        val nodeBootId = ignite.cluster().localNode().id()
        fun request() = SessionConnectRequest(
            clientId = "persistent-device",
            nodeId = nodeId,
            nodeBootId = nodeBootId,
            connectionId = UUID.randomUUID().toString(),
            protocolVersion = 4,
            cleanStart = false,
            expiryIntervalSeconds = 0xFFFFFFFFL
        )

        val first = firstStore.activate(firstStore.beginConnect(request()))
        assertFalse(first.sessionPresent)
        firstStore.subscribe(first.owner, listOf(SubscriptionRecord(
            id = "persistent-device:sensors/+",
            clientId = "persistent-device",
            topicFilter = "sensors/+",
            qos = 1,
            nodeId = nodeId,
            shardKey = "sensors",
            noLocal = true,
            subscriptionIdentifier = 7
        )))
        firstStore.disconnect(first.owner)
        firstStore.completeDisconnection(first.owner)

        // Act: restore the same session through a different repository, then deliver a stale write.
        val replacement = secondStore.activate(secondStore.beginConnect(request()))
        assertTrue(replacement.sessionPresent)
        assertEquals(first.owner.sessionId, replacement.owner.sessionId)
        assertTrue(replacement.owner.epoch > first.owner.epoch)
        assertNotEquals(first.owner.connectionId, replacement.owner.connectionId)
        assertThrows(StaleSessionOwnerException::class.java) {
            firstStore.unsubscribe(first.owner, "sensors/+")
        }

        // Assert through the public session snapshot: replacement ownership and state both survive.
        val snapshot = secondStore.snapshot(replacement.owner)
        assertTrue(snapshot.online)
        assertEquals(replacement.owner, snapshot.owner)
        val subscription = snapshot.subscriptions.single()
        assertEquals("sensors/+", subscription.topicFilter)
        assertEquals(1, subscription.qos)
        assertTrue(subscription.noLocal)
        assertEquals(7, subscription.subscriptionIdentifier)
        assertEquals(replacement.owner, subscription.sessionOwner)
        assertEquals(nodeId, subscription.nodeId)
    }

    @Test
    fun `abandoning a pending connection cannot release a newer connection claim`(): Unit = withIgnite { ignite ->
        // Arrange: an unsuccessful contender must not acquire or revoke the active owner's write rights.
        val firstStore = storage(ignite)
        val secondStore = storage(ignite)
        val thirdStore = storage(ignite)
        val nodeId = ignite.cluster().localNode().consistentId().toString()
        fun request() = SessionConnectRequest(
            clientId = "pending-device",
            nodeId = nodeId,
            nodeBootId = ignite.cluster().localNode().id(),
            connectionId = UUID.randomUUID().toString(),
            protocolVersion = 4,
            cleanStart = false,
            expiryIntervalSeconds = 0xFFFFFFFFL
        )
        val first = firstStore.activate(firstStore.beginConnect(request()))
        val abandoned = secondStore.beginConnect(request())
        assertEquals(first.owner, abandoned.predecessor)
        assertThrows(IllegalStateException::class.java) { secondStore.activate(abandoned) }
        firstStore.subscribe(first.owner, listOf(SubscriptionRecord(
            id = "pending-device:readings/+",
            clientId = "pending-device",
            topicFilter = "readings/+",
            qos = 1,
            nodeId = nodeId,
            shardKey = "readings"
        )))
        assertEquals(first.owner, firstStore.snapshot(first.owner).owner)

        // Act: cancel B, then deliver B's duplicate cancellation while C owns a new pending claim.
        secondStore.abandon(abandoned)
        firstStore.disconnect(first.owner)
        firstStore.completeDisconnection(first.owner)
        val next = thirdStore.beginConnect(request())
        secondStore.abandon(abandoned)
        val restored = thirdStore.activate(next)

        // Assert: C can finish immediately and the original session state survives cancellation.
        assertTrue(restored.sessionPresent)
        assertEquals(first.owner.sessionId, restored.owner.sessionId)
        val snapshot = thirdStore.snapshot(restored.owner)
        assertTrue(snapshot.online)
        assertEquals(restored.owner, snapshot.owner)
        assertEquals("readings/+", snapshot.subscriptions.single().topicFilter)
        assertEquals(restored.owner, snapshot.subscriptions.single().sessionOwner)
    }

    @Test
    fun `abandoning a first connection releases its header without deleting a newer claim`(): Unit = withIgnite { ignite ->
        // Arrange: an initial connection has reserved storage but has never created a persistent session.
        val firstStore = storage(ignite)
        val secondStore = storage(ignite)
        fun request() = SessionConnectRequest(
            clientId = "abandoned-first-device",
            nodeId = ignite.cluster().localNode().consistentId().toString(),
            nodeBootId = ignite.cluster().localNode().id(),
            connectionId = UUID.randomUUID().toString(),
            protocolVersion = 4,
            cleanStart = false,
            expiryIntervalSeconds = 0xFFFFFFFFL
        )
        val headers = requireNotNull(ignite.cache<String, Any>(IgniteOwnedSessionStorage.HEADER_CACHE_NAME))
        val abandoned = firstStore.beginConnect(request())
        assertTrue(headers.containsKey(abandoned.request.clientId))

        // Act: cancellation must release the physical resource, not retain an empty header forever.
        firstStore.abandon(abandoned)
        assertFalse(headers.containsKey(abandoned.request.clientId))
        firstStore.abandon(abandoned)
        val next = secondStore.beginConnect(request())
        firstStore.abandon(abandoned)

        // Assert: the old cancellation neither creates a Session nor revokes the replacement's claim.
        assertTrue(headers.containsKey(next.request.clientId))
        val connected = secondStore.activate(next)
        assertFalse(connected.sessionPresent)
        assertTrue(secondStore.snapshot(connected.owner).subscriptions.isEmpty())
    }

    @Test
    fun `live handoff needs an exact close acknowledgement before ownership activation`(): Unit = withIgnite { ignite ->
        // Arrange: B's pending claim leaves A fully writable until A finishes its final drain.
        val firstStore = storage(ignite)
        val secondStore = storage(ignite)
        val nodeId = ignite.cluster().localNode().consistentId().toString()
        fun request() = SessionConnectRequest(
            clientId = "handoff-device",
            nodeId = nodeId,
            nodeBootId = ignite.cluster().localNode().id(),
            connectionId = UUID.randomUUID().toString(),
            protocolVersion = 4,
            cleanStart = false,
            expiryIntervalSeconds = 0xFFFFFFFFL
        )
        val first = firstStore.activate(firstStore.beginConnect(request()))
        val claim = secondStore.beginConnect(request())
        assertEquals(first.owner, claim.predecessor)
        assertThrows(IllegalStateException::class.java) { secondStore.activate(claim) }
        assertThrows(IllegalStateException::class.java) { secondStore.confirmHandoff(claim, first.owner) }
        firstStore.subscribe(first.owner, listOf(SubscriptionRecord(
            id = "handoff-device:handoff/+",
            clientId = "handoff-device",
            topicFilter = "handoff/+",
            qos = 2,
            nodeId = nodeId,
            shardKey = "handoff"
        )))
        assertEquals(first.owner, firstStore.snapshot(first.owner).owner)

        // Act: an offline commit alone cannot replace the coordinator's exact runtime-close acknowledgement.
        firstStore.disconnect(first.owner)
        assertThrows(IllegalStateException::class.java) { secondStore.activate(claim) }
        firstStore.completeDisconnection(first.owner)
        assertThrows(IllegalStateException::class.java) { secondStore.activate(claim) }
        secondStore.confirmHandoff(claim, first.owner)
        val replacement = secondStore.activate(claim)

        // Assert: ownership and routing state transfer once; late confirmation cannot alter the new owner.
        assertTrue(replacement.sessionPresent)
        assertEquals(first.owner.sessionId, replacement.owner.sessionId)
        assertTrue(replacement.owner.epoch > first.owner.epoch)
        assertThrows(StaleSessionOwnerException::class.java) { secondStore.confirmHandoff(claim, first.owner) }
        assertThrows(StaleSessionOwnerException::class.java) { firstStore.unsubscribe(first.owner, "handoff/+") }
        val snapshot = secondStore.snapshot(replacement.owner)
        assertTrue(snapshot.online)
        assertEquals(replacement.owner, snapshot.owner)
        assertEquals("handoff/+", snapshot.subscriptions.single().topicFilter)
        assertEquals(2, snapshot.subscriptions.single().qos)
        assertEquals(replacement.owner, snapshot.subscriptions.single().sessionOwner)
    }

    @Test
    fun `failure compensation rejects a predecessor that is still a cluster member`(): Unit = withIgnite { ignite ->
        // A transport timeout is not a failure proof while Ignite still observes the predecessor node.
        val firstStore = storage(ignite)
        val secondStore = storage(ignite)
        val nodeId = ignite.cluster().localNode().consistentId().toString()
        fun request() = SessionConnectRequest(
            clientId = "live-failure-proof-device",
            nodeId = nodeId,
            nodeBootId = ignite.cluster().localNode().id(),
            connectionId = UUID.randomUUID().toString(),
            protocolVersion = 4,
            cleanStart = false,
            expiryIntervalSeconds = 0xFFFFFFFFL
        )
        val first = firstStore.activate(firstStore.beginConnect(request()))
        val claim = secondStore.beginConnect(request())
        assertEquals(first.owner, claim.predecessor)

        assertFalse(secondStore.confirmOwnerFailure(claim, first.owner))
        assertThrows(IllegalStateException::class.java) { secondStore.activate(claim) }
        secondStore.abandon(claim)
    }

    @Test
    fun `failure compensation accepts only an absent predecessor incarnation`(): Unit = withIgnite { ignite ->
        // Arrange: keep the node's consistent id but use a different boot id to model a
        // predecessor incarnation that has left while a replacement process is present.
        val firstStore = storage(ignite)
        val secondStore = storage(ignite)
        val nodeId = ignite.cluster().localNode().consistentId().toString()
        val failedIncarnation = UUID.randomUUID()
        fun request() = SessionConnectRequest(
            clientId = "incarnation-failure-proof-device",
            nodeId = nodeId,
            nodeBootId = failedIncarnation,
            connectionId = UUID.randomUUID().toString(),
            protocolVersion = 4,
            cleanStart = false,
            expiryIntervalSeconds = 0xFFFFFFFFL
        )
        val first = firstStore.activate(firstStore.beginConnect(request()))
        val claim = secondStore.beginConnect(request())
        assertEquals(first.owner, claim.predecessor)
        assertEquals(nodeId, ignite.cluster().localNode().consistentId().toString())
        assertNotEquals(failedIncarnation, ignite.cluster().localNode().id())

        // Act: a same-address, newer incarnation must not block the failed predecessor proof.
        assertTrue(secondStore.confirmOwnerFailure(claim, first.owner))
        val replacement = secondStore.activate(claim)

        // Assert: the exact failed incarnation can be replaced and the claim is consumed once.
        assertTrue(replacement.sessionPresent)
        assertEquals(first.owner.sessionId, replacement.owner.sessionId)
        assertNotEquals(first.owner.epoch, replacement.owner.epoch)
        assertThrows(StaleSessionOwnerException::class.java) {
            secondStore.confirmOwnerFailure(claim, first.owner)
        }
    }

    @Test
    fun `maintenance retries node-left evidence through the durable owner fence`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val nodeId = ignite.cluster().localNode().consistentId().toString()
        val failedBootId = UUID.randomUUID()
        val request = SessionConnectRequest(
            clientId = "maintenance-owner-failure",
            nodeId = nodeId,
            nodeBootId = failedBootId,
            connectionId = UUID.randomUUID().toString(),
            protocolVersion = 4,
            cleanStart = false,
            expiryIntervalSeconds = 0xFFFFFFFFL
        )
        val connected = store.activate(store.beginConnect(request))
        val maintenance = store.openMaintenance()
        try {
            maintenance.observeNodeFailure(nodeId, failedBootId, clock.millis())
            val result = maintenance.step(64, 32, 128)
            assertEquals(1, result.compensatedOwners)
            assertTrue(store.hasCompletedDisconnection(connected.owner))
            assertFalse(requireNotNull(store.getClient(connected.owner.clientId)).isConnected)
        } finally {
            maintenance.close()
        }
    }

    @ParameterizedTest(name = "{0}: {1}")
    @MethodSource("cacheReopenCases")
    fun `reopening validates required existing session cache semantics`(
        cacheName: String,
        scenario: CacheReopenCase
    ): Unit = withIgnite { ignite ->
        // Arrange: retain the real V2 type contract and change only the external cache configuration.
        storage(ignite)
        @Suppress("UNCHECKED_CAST")
        val configurationClass = CacheConfiguration::class.java as Class<CacheConfiguration<Any, Any>>
        val existing = requireNotNull(ignite.cache<Any, Any>(cacheName))
        val replacement = CacheConfiguration(existing.getConfiguration(configurationClass))
        ignite.destroyCache(cacheName)
        when (scenario) {
            CacheReopenCase.DIFFERENT_DATA_REGION -> replacement.setDataRegionName("non-session-region")
            CacheReopenCase.READ_THROUGH -> {
                replacement.setCacheStoreFactory(FactoryBuilder.factoryOf(EmptySessionStore()))
                replacement.setReadThrough(true)
            }
            CacheReopenCase.WRITE_THROUGH -> {
                replacement.setCacheStoreFactory(FactoryBuilder.factoryOf(EmptySessionStore()))
                replacement.setWriteThrough(true)
            }
            CacheReopenCase.CACHE_STORE -> replacement.setCacheStoreFactory(FactoryBuilder.factoryOf(EmptySessionStore()))
            CacheReopenCase.WRITE_BEHIND -> {
                replacement.setCacheStoreFactory(FactoryBuilder.factoryOf(EmptySessionStore()))
                replacement.setWriteThrough(true)
                replacement.setWriteBehindEnabled(true)
            }
            CacheReopenCase.REBALANCE_DISABLED -> replacement.setRebalanceMode(CacheRebalanceMode.NONE)
            CacheReopenCase.IGNORE_PARTITION_LOSS -> replacement.setPartitionLossPolicy(PartitionLossPolicy.IGNORE)
            CacheReopenCase.INTERCEPTOR -> replacement.setInterceptor(IdentitySessionInterceptor())
            CacheReopenCase.EXPLICIT_DEFAULT_REGION -> replacement.setDataRegionName(
                ignite.configuration().dataStorageConfiguration.defaultDataRegionConfiguration.name
            )
        }
        // Setup must itself succeed; an Ignite configuration rejection is not a product failure.
        ignite.createCache(replacement)

        // Act / Assert: the repository either accepts equivalent defaults or names the unsafe cache.
        if (scenario == CacheReopenCase.EXPLICIT_DEFAULT_REGION) {
            assertDoesNotThrow { storage(ignite) }
        } else {
            val failure = assertThrows(IllegalArgumentException::class.java) { storage(ignite) }
            assertTrue(failure.message.orEmpty().contains(cacheName), "Diagnostic must identify $cacheName")
        }
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = [
        IgniteOwnedSessionStorage.HEADER_CACHE_NAME,
        IgniteOwnedSessionStorage.SUBSCRIPTION_CACHE_NAME,
        IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME,
        IgniteOwnedSessionStorage.CLEANUP_CACHE_NAME,
        IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME,
        IgniteOwnedSessionStorage.RECEIPT_CACHE_NAME
    ])
    fun `reopening rejects a cache that requires manual partition rebalancing`(cacheName: String): Unit = withIgnite { ignite ->
        // Arrange: keep the supported cache contract, but require an operator to start every rebalance.
        storage(ignite)
        @Suppress("UNCHECKED_CAST")
        val configurationClass = CacheConfiguration::class.java as Class<CacheConfiguration<Any, Any>>
        val existing = requireNotNull(ignite.cache<Any, Any>(cacheName))
        val replacement = CacheConfiguration(existing.getConfiguration(configurationClass))
            .setRebalanceDelay(-1)
        ignite.destroyCache(cacheName)
        ignite.createCache(replacement)

        // Act / Assert: broker startup must reject the unsupported mode with an actionable diagnostic.
        val failure = assertThrows(IllegalArgumentException::class.java) { storage(ignite) }
        assertTrue(failure.message.orEmpty().contains(cacheName), "Diagnostic must identify $cacheName")
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(PendingRelease::class)
    fun `releasing a pending claim cannot bypass an unfinished predecessor close`(
        release: PendingRelease
    ): Unit = withIgnite { ignite ->
        // Arrange: A has committed its final session state but has not acknowledged physical close and drain.
        val clock = AdjustableSessionClock()
        val firstStore = storage(ignite, clock)
        val secondStore = storage(ignite, clock)
        val thirdStore = storage(ignite, clock)
        val nodeId = ignite.cluster().localNode().consistentId().toString()
        fun request() = SessionConnectRequest(
            clientId = "closing-device", nodeId = nodeId,
            nodeBootId = ignite.cluster().localNode().id(), connectionId = UUID.randomUUID().toString(),
            protocolVersion = 4, cleanStart = false, expiryIntervalSeconds = 0xFFFFFFFFL
        )
        val first = firstStore.activate(firstStore.beginConnect(request()))
        firstStore.subscribe(first.owner, listOf(SubscriptionRecord(
            id = "closing-device:close-gate/+", clientId = "closing-device", topicFilter = "close-gate/+",
            qos = 1, nodeId = nodeId, shardKey = "close-gate"
        )))
        val abandoned = secondStore.beginConnect(request())
        firstStore.disconnect(first.owner)

        // Act: B leaves or expires, and C must inherit A's unfinished close obligation.
        when (release) {
            PendingRelease.ABANDON -> secondStore.abandon(abandoned)
            PendingRelease.EXPIRE -> clock.setMillis(abandoned.deadlineAtMillis)
        }
        val next = thirdStore.beginConnect(request())
        assertEquals(first.owner, next.predecessor)
        assertThrows(IllegalStateException::class.java) { thirdStore.activate(next) }
        assertThrows(IllegalStateException::class.java) { thirdStore.confirmHandoff(next, first.owner) }
        firstStore.completeDisconnection(first.owner)
        assertThrows(IllegalStateException::class.java) { thirdStore.activate(next) }
        thirdStore.confirmHandoff(next, first.owner)
        val restored = thirdStore.activate(next)

        // Assert: C receives the same session only after its own exact acknowledgement; late A is fenced.
        assertTrue(restored.sessionPresent)
        assertEquals(first.owner.sessionId, restored.owner.sessionId)
        assertThrows(StaleSessionOwnerException::class.java) { firstStore.completeDisconnection(first.owner) }
        val snapshot = thirdStore.snapshot(restored.owner)
        assertTrue(snapshot.online)
        assertEquals(restored.owner, snapshot.owner)
        assertEquals("close-gate/+", snapshot.subscriptions.single().topicFilter)
        assertEquals(restored.owner, snapshot.subscriptions.single().sessionOwner)
    }

    @Test
    fun `disconnect retries preserve the exact owner and never reopen a completed close`(): Unit = withIgnite { ignite ->
        // Arrange: a live contender must wait for the current owner's final commit and physical drain.
        val firstStore = storage(ignite)
        val secondStore = storage(ignite)
        fun request() = SessionConnectRequest(
            clientId = "disconnect-retry-device",
            nodeId = ignite.cluster().localNode().consistentId().toString(),
            nodeBootId = ignite.cluster().localNode().id(),
            connectionId = UUID.randomUUID().toString(),
            protocolVersion = 4,
            cleanStart = false,
            expiryIntervalSeconds = 0xFFFFFFFFL
        )
        val first = firstStore.activate(firstStore.beginConnect(request()))
        firstStore.subscribe(first.owner, listOf(SubscriptionRecord(
            id = "disconnect-retry-device:retry/+", clientId = "disconnect-retry-device", topicFilter = "retry/+",
            qos = 1, nodeId = first.owner.nodeId, shardKey = "retry"
        )))
        val next = secondStore.beginConnect(request())

        // Act: retry final commit both before and after physical close; CLOSED must never become DRAINING.
        firstStore.disconnect(first.owner)
        assertDoesNotThrow { firstStore.disconnect(first.owner) }
        assertThrows(StaleSessionOwnerException::class.java) { firstStore.unsubscribe(first.owner, "retry/+") }
        assertThrows(IllegalStateException::class.java) { secondStore.activate(next) }
        firstStore.completeDisconnection(first.owner)
        assertDoesNotThrow { firstStore.disconnect(first.owner) }
        secondStore.confirmHandoff(next, first.owner)
        val restored = secondStore.activate(next)

        // Assert: idempotence applies only to the exact current token; replacement state remains fenced.
        assertTrue(restored.sessionPresent)
        assertThrows(StaleSessionOwnerException::class.java) { firstStore.disconnect(first.owner) }
        assertThrows(StaleSessionOwnerException::class.java) { firstStore.completeDisconnection(first.owner) }
        val snapshot = secondStore.snapshot(restored.owner)
        assertTrue(snapshot.online)
        assertEquals("retry/+", snapshot.subscriptions.single().topicFilter)
        assertEquals(restored.owner, snapshot.subscriptions.single().sessionOwner)
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(InflightDirection::class)
    fun `a previous connection cannot remove either direction of restored inflight state`(
        lateDirection: InflightDirection
    ): Unit = withIgnite { ignite ->
        // Arrange: both directions use packet 7, and the outbound publication keeps its source packet 71.
        val firstStore = storage(ignite)
        val secondStore = storage(ignite)
        fun request() = SessionConnectRequest(
            clientId = "duplex-inflight-device",
            nodeId = ignite.cluster().localNode().consistentId().toString(),
            nodeBootId = ignite.cluster().localNode().id(),
            connectionId = UUID.randomUUID().toString(),
            protocolVersion = 5,
            cleanStart = false,
            expiryIntervalSeconds = 0xFFFFFFFFL
        )
        val first = firstStore.activate(firstStore.beginConnect(request()))
        val inbound = inflightFixture(InflightDirection.INBOUND)
        val outbound = inflightFixture(InflightDirection.OUTBOUND)
        firstStore.saveSessionMessage(first.owner, InflightDirection.INBOUND, inbound)
        firstStore.saveSessionMessage(first.owner, InflightDirection.OUTBOUND, outbound)
        firstStore.disconnect(first.owner)
        firstStore.completeDisconnection(first.owner)

        // Act: restore through another repository, then deliver the old owner's delayed removal.
        val restored = secondStore.activate(secondStore.beginConnect(request()))
        assertTrue(restored.sessionPresent)
        assertEquals(first.owner.sessionId, restored.owner.sessionId)
        assertThrows(StaleSessionOwnerException::class.java) {
            if (lateDirection == InflightDirection.INBOUND) firstStore.releaseInboundQos2(first.owner, 7)
            else firstStore.removeInflight(first.owner, lateDirection, 7)
        }

        // Assert via the public snapshot; equality on InflightMessage omits important durable fields.
        val snapshot = secondStore.snapshot(restored.owner)
        assertTrue(snapshot.online)
        assertEquals(restored.owner, snapshot.owner)
        assertReceiptFields(inbound, snapshot.receipts.single())
        assertInflightFields(outbound, snapshot.outbound.single())
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(InflightDirection::class)
    fun `current owner settles only one packet direction and repeats preserve the opposite exchange`(
        direction: InflightDirection
    ): Unit = withIgnite { ignite ->
        // Arrange: equal packet identifiers in opposite directions are independent exchanges.
        val firstStore = storage(ignite)
        val secondStore = storage(ignite)
        fun request() = SessionConnectRequest(
            clientId = "inflight-removal-device",
            nodeId = ignite.cluster().localNode().consistentId().toString(),
            nodeBootId = ignite.cluster().localNode().id(),
            connectionId = UUID.randomUUID().toString(),
            protocolVersion = 5, cleanStart = false, expiryIntervalSeconds = 0xFFFFFFFFL
        )
        val connected = firstStore.activate(firstStore.beginConnect(request()))
        firstStore.saveSessionMessage(connected.owner, InflightDirection.INBOUND, inflightFixture(InflightDirection.INBOUND))
        firstStore.saveSessionMessage(connected.owner, InflightDirection.OUTBOUND, inflightFixture(InflightDirection.OUTBOUND))
        val originalReceipt = requireNotNull(firstStore.getInboundQos2Receipt(connected.owner, 7))
        assertReceiptFields(inflightFixture(InflightDirection.INBOUND), originalReceipt)
        assertInflightFields(inflightFixture(InflightDirection.OUTBOUND),
            requireNotNull(firstStore.getInflight(connected.owner, InflightDirection.OUTBOUND, 7)))

        // Release retains a lightweight receipt; outbound acknowledgement removes only its delivery.
        if (direction == InflightDirection.INBOUND) {
            val accepted = requireNotNull(firstStore.releaseInboundQos2(connected.owner, 7, originalReceipt.exchangeId))
            assertEquals(accepted, firstStore.releaseInboundQos2(connected.owner, 7, originalReceipt.exchangeId))
            assertInflightFields(inflightFixture(InflightDirection.OUTBOUND),
                requireNotNull(firstStore.getInflight(connected.owner, InflightDirection.OUTBOUND, 7)))
        } else {
            assertTrue(firstStore.removeInflight(connected.owner, direction, 7))
            assertNull(firstStore.getInflight(connected.owner, direction, 7))
            assertFalse(firstStore.removeInflight(connected.owner, direction, 7))
            assertReceiptFields(inflightFixture(InflightDirection.INBOUND),
                requireNotNull(firstStore.getInboundQos2Receipt(connected.owner, 7)))
        }
        firstStore.disconnect(connected.owner)
        firstStore.completeDisconnection(connected.owner)

        // Assert: reconnect neither resurrects the acknowledged exchange nor loses its opposite direction.
        val restored = secondStore.activate(secondStore.beginConnect(request()))
        assertTrue(restored.sessionPresent)
        assertEquals(connected.owner.sessionId, restored.owner.sessionId)
        val snapshot = secondStore.snapshot(restored.owner)
        assertEquals(originalReceipt.exchangeId, snapshot.receipts.single().exchangeId)
        if (direction == InflightDirection.INBOUND) {
            assertEquals(InboundQos2State.RELEASED, snapshot.receipts.single().state)
            assertNull(snapshot.receipts.single().publication)
            assertInflightFields(inflightFixture(InflightDirection.OUTBOUND), snapshot.outbound.single())
        } else {
            assertNull(secondStore.getInflight(restored.owner, direction, 7))
            assertTrue(snapshot.outbound.isEmpty())
            assertReceiptFields(inflightFixture(InflightDirection.INBOUND), snapshot.receipts.single())
        }
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(InflightDirection::class)
    fun `a previous connection cannot read or overwrite restored inflight state`(
        direction: InflightDirection
    ): Unit = withIgnite { ignite ->
        // Arrange: a completed disconnect transfers the same persistent exchange to a new owner.
        val firstStore = storage(ignite)
        val secondStore = storage(ignite)
        fun request() = SessionConnectRequest(
            clientId = "stale-inflight-write-device",
            nodeId = ignite.cluster().localNode().consistentId().toString(),
            nodeBootId = ignite.cluster().localNode().id(),
            connectionId = UUID.randomUUID().toString(),
            protocolVersion = 5, cleanStart = false, expiryIntervalSeconds = 0xFFFFFFFFL
        )
        val first = firstStore.activate(firstStore.beginConnect(request()))
        firstStore.saveSessionMessage(first.owner, direction, inflightFixture(direction))
        firstStore.disconnect(first.owner)
        firstStore.completeDisconnection(first.owner)
        val restored = secondStore.activate(secondStore.beginConnect(request()))

        // Act: even a read or late status update must validate the complete connection token.
        assertThrows(StaleSessionOwnerException::class.java) {
            if (direction == InflightDirection.INBOUND) firstStore.getInboundQos2Receipt(first.owner, 7)
            else firstStore.getInflight(first.owner, direction, 7)
        }
        assertThrows(StaleSessionOwnerException::class.java) {
            firstStore.saveSessionMessage(first.owner, direction, inflightFixture(direction).copy(
                actualTopic = "late/overwrite", retryCount = 99, status = InflightStatus.FAILED
            ))
        }

        // Assert: the replacement still owns the original complete exchange.
        assertTrue(restored.sessionPresent)
        assertEquals(first.owner.sessionId, restored.owner.sessionId)
        val snapshot = secondStore.snapshot(restored.owner)
        assertEquals(restored.owner, snapshot.owner)
        if (direction == InflightDirection.INBOUND) {
            assertReceiptFields(inflightFixture(direction), requireNotNull(secondStore.getInboundQos2Receipt(restored.owner, 7)))
            assertReceiptFields(inflightFixture(direction), snapshot.receipts.single())
        } else {
            assertInflightFields(inflightFixture(direction), requireNotNull(secondStore.getInflight(restored.owner, direction, 7)))
            assertInflightFields(inflightFixture(direction), snapshot.outbound.single())
        }
    }

    @Test
    fun `final disconnect replaces outbound state while preserving inbound and subscriptions`(): Unit = withIgnite { ignite ->
        // Arrange: the final runtime snapshot updates one exchange, removes one, and adds another.
        val firstStore = storage(ignite)
        val secondStore = storage(ignite)
        fun request() = SessionConnectRequest(
            clientId = "final-snapshot-device",
            nodeId = ignite.cluster().localNode().consistentId().toString(),
            nodeBootId = ignite.cluster().localNode().id(), connectionId = UUID.randomUUID().toString(),
            protocolVersion = 5, cleanStart = false, expiryIntervalSeconds = 0xFFFFFFFFL
        )
        val first = firstStore.activate(firstStore.beginConnect(request()))
        val inbound = inflightFixture(InflightDirection.INBOUND)
        val original = inflightFixture(InflightDirection.OUTBOUND)
        firstStore.saveSessionMessage(first.owner, InflightDirection.INBOUND, inbound)
        firstStore.saveSessionMessage(first.owner, InflightDirection.OUTBOUND, original)
        firstStore.saveSessionMessage(first.owner, InflightDirection.OUTBOUND, original.copy(messageId = 8))
        firstStore.subscribe(first.owner, listOf(SubscriptionRecord(
            id = "final-snapshot-device:final/+", clientId = "final-snapshot-device", topicFilter = "final/+",
            qos = 2, nodeId = first.owner.nodeId, shardKey = "final", subscriptionIdentifier = 17
        )))
        val updated = original.copy(retryCount = 5, status = InflightStatus.WAITING_FOR_PUBCOMP)
        val added = original.copy(messageId = 9, actualTopic = "final/added", retryCount = 1)
        val claim = secondStore.beginConnect(request())

        // Act: one owned operation saves the complete final outbound state and fences further writes.
        firstStore.disconnect(first.owner, listOf(updated, added))
        assertThrows(StaleSessionOwnerException::class.java) {
            firstStore.saveSessionMessage(first.owner, InflightDirection.OUTBOUND, original)
        }
        assertThrows(IllegalStateException::class.java) { secondStore.activate(claim) }
        firstStore.completeDisconnection(first.owner)
        secondStore.confirmHandoff(claim, first.owner)
        val restored = secondStore.activate(claim)

        // Assert: restore sees exactly the final outbound set, plus the independent session state.
        assertTrue(restored.sessionPresent)
        assertEquals(first.owner.sessionId, restored.owner.sessionId)
        val snapshot = secondStore.snapshot(restored.owner)
        assertTrue(snapshot.online)
        val outbound = snapshot.outbound.associateBy { it.messageId }
        assertEquals(setOf(7, 9), outbound.keys)
        assertInflightFields(updated, requireNotNull(outbound[7]))
        assertInflightFields(added, requireNotNull(outbound[9]))
        assertReceiptFields(inbound, snapshot.receipts.single())
        val subscription = snapshot.subscriptions.single()
        assertEquals("final/+", subscription.topicFilter)
        assertEquals(17, subscription.subscriptionIdentifier)
        assertEquals(restored.owner, subscription.sessionOwner)
    }

    @Test
    fun `failed final snapshot preserves active ownership and all committed session state`(): Unit = withIgnite { ignite ->
        // Arrange: one obsolete exchange will be removed before a later payload conversion fails.
        val store = storage(ignite)
        val owner = store.activate(store.beginConnect(SessionConnectRequest(
            clientId = "failed-final-snapshot-device",
            nodeId = ignite.cluster().localNode().consistentId().toString(),
            nodeBootId = ignite.cluster().localNode().id(), connectionId = UUID.randomUUID().toString(),
            protocolVersion = 5, cleanStart = false, expiryIntervalSeconds = 0xFFFFFFFFL
        ))).owner
        val inbound = inflightFixture(InflightDirection.INBOUND)
        val original = inflightFixture(InflightDirection.OUTBOUND)
        store.saveSessionMessage(owner, InflightDirection.INBOUND, inbound)
        store.saveSessionMessage(owner, InflightDirection.OUTBOUND, original)
        store.saveSessionMessage(owner, InflightDirection.OUTBOUND, original.copy(messageId = 8))
        store.subscribe(owner, listOf(SubscriptionRecord(
            id = "failed-final-snapshot-device:rollback/+", clientId = owner.clientId, topicFilter = "rollback/+",
            qos = 1, nodeId = owner.nodeId, shardKey = "rollback"
        )))
        val before = store.snapshot(owner)
        val physicalInflight = requireNotNull(ignite.cache<Any, Any>(IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME))
        assertEquals(2, physicalInflight.size())
        assertEquals(1, ignite.cache<Any, Any>(IgniteOwnedSessionStorage.RECEIPT_CACHE_NAME).size())
        val expectedFailure = IllegalStateException("Final snapshot payload cannot be read")
        val invalidPublication = object : MqttPublishMessage by original.message {
            override fun payload(): Buffer = throw expectedFailure
        }
        val added = original.copy(messageId = 9)
        val failing = original.copy(messageId = 10, message = invalidPublication)

        // Act: fail through a public input, without replacing Ignite or using a product test hook.
        val failure = assertThrows(IllegalStateException::class.java) {
            store.disconnect(owner, listOf(added, failing))
        }
        assertSame(expectedFailure, failure)

        // Assert: all committed state remains observable, including physical absence of orphan records.
        val after = store.snapshot(owner)
        assertTrue(after.online)
        assertEquals(owner, after.owner)
        assertEquals(before.subscriptions, after.subscriptions)
        assertReceiptFields(inbound, after.receipts.single())
        val outbound = after.outbound.associateBy { it.messageId }
        assertEquals(setOf(7, 8), outbound.keys)
        assertInflightFields(original, requireNotNull(outbound[7]))
        assertInflightFields(original.copy(messageId = 8), requireNotNull(outbound[8]))
        assertNull(store.getInflight(owner, InflightDirection.OUTBOUND, 9))
        assertNull(store.getInflight(owner, InflightDirection.OUTBOUND, 10))
        assertEquals(2, physicalInflight.size())
        assertEquals(1, ignite.cache<Any, Any>(IgniteOwnedSessionStorage.RECEIPT_CACHE_NAME).size())
    }

    @ParameterizedTest(name = "invalid or duplicate final packetId={0}")
    @ValueSource(ints = [0, 65536, 9])
    fun `invalid final outbound identifiers cannot change an active session`(invalidPacketId: Int): Unit = withIgnite { ignite ->
        // Arrange: packet 9 is repeated only in the duplicate case; 0 and 65536 exceed protocol bounds.
        val store = storage(ignite)
        val owner = store.activate(store.beginConnect(SessionConnectRequest(
            clientId = "invalid-final-snapshot-device",
            nodeId = ignite.cluster().localNode().consistentId().toString(),
            nodeBootId = ignite.cluster().localNode().id(), connectionId = UUID.randomUUID().toString(),
            protocolVersion = 5, cleanStart = false, expiryIntervalSeconds = 0xFFFFFFFFL
        ))).owner
        val original = inflightFixture(InflightDirection.OUTBOUND)
        val inbound = inflightFixture(InflightDirection.INBOUND)
        store.saveSessionMessage(owner, InflightDirection.OUTBOUND, original)
        store.saveSessionMessage(owner, InflightDirection.INBOUND, inbound)

        // Act: reject the invalid complete snapshot without starting a final state transition.
        assertThrows(IllegalArgumentException::class.java) {
            store.disconnect(owner, listOf(original.copy(messageId = 9), original.copy(messageId = invalidPacketId)))
        }

        // Assert: both logical and physical state remain unchanged and the owner can still write.
        val snapshot = store.snapshot(owner)
        assertTrue(snapshot.online)
        assertEquals(owner, snapshot.owner)
        assertInflightFields(original, snapshot.outbound.single())
        assertReceiptFields(inbound, snapshot.receipts.single())
        assertNull(store.getInflight(owner, InflightDirection.OUTBOUND, 9))
        assertEquals(1, requireNotNull(ignite.cache<Any, Any>(IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME)).size())
        assertEquals(1, ignite.cache<Any, Any>(IgniteOwnedSessionStorage.RECEIPT_CACHE_NAME).size())
        store.saveSessionMessage(owner, InflightDirection.OUTBOUND, original.copy(retryCount = 4))
        assertEquals(4, requireNotNull(store.getInflight(owner, InflightDirection.OUTBOUND, 7)).retryCount)
    }

    @ParameterizedTest(name = "clear final outbound={0}")
    @ValueSource(booleans = [false, true])
    fun `first final commit distinguishes retention from clearing and ignores later snapshots`(
        clearOutbound: Boolean
    ): Unit = withIgnite { ignite ->
        // Arrange: null retains committed outbound state, whereas an explicit empty snapshot clears it.
        val firstStore = storage(ignite)
        val secondStore = storage(ignite)
        fun request() = SessionConnectRequest(
            clientId = "final-retry-device",
            nodeId = ignite.cluster().localNode().consistentId().toString(),
            nodeBootId = ignite.cluster().localNode().id(), connectionId = UUID.randomUUID().toString(),
            protocolVersion = 5, cleanStart = false, expiryIntervalSeconds = 0xFFFFFFFFL
        )
        val first = firstStore.activate(firstStore.beginConnect(request()))
        val original = inflightFixture(InflightDirection.OUTBOUND)
        val inbound = inflightFixture(InflightDirection.INBOUND)
        firstStore.saveSessionMessage(first.owner, InflightDirection.OUTBOUND, original)
        firstStore.saveSessionMessage(first.owner, InflightDirection.INBOUND, inbound)
        firstStore.disconnect(first.owner, if (clearOutbound) emptyList() else null)
        val claim = secondStore.beginConnect(request())
        assertEquals(first.owner, claim.predecessor)
        val differentSnapshot = listOf(original.copy(messageId = 0))

        // Act: retries neither validate a different snapshot nor regress a completed physical close.
        assertDoesNotThrow { firstStore.disconnect(first.owner, differentSnapshot) }
        assertThrows(IllegalStateException::class.java) { secondStore.activate(claim) }
        firstStore.completeDisconnection(first.owner)
        assertDoesNotThrow { firstStore.disconnect(first.owner, differentSnapshot) }
        secondStore.confirmHandoff(claim, first.owner)
        val restored = secondStore.activate(claim)

        // Assert: a stale owner is rejected before even validating the supplied packet identifier.
        assertThrows(StaleSessionOwnerException::class.java) { firstStore.disconnect(first.owner, differentSnapshot) }
        assertTrue(restored.sessionPresent)
        assertEquals(first.owner.sessionId, restored.owner.sessionId)
        val snapshot = secondStore.snapshot(restored.owner)
        assertTrue(snapshot.online)
        assertReceiptFields(inbound, snapshot.receipts.single())
        if (clearOutbound) assertTrue(snapshot.outbound.isEmpty())
        else assertInflightFields(original, snapshot.outbound.single())
        val expectedRecords = if (clearOutbound) 0 else 1
        assertEquals(expectedRecords,
            requireNotNull(ignite.cache<Any, Any>(IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME)).size())
        assertEquals(1, ignite.cache<Any, Any>(IgniteOwnedSessionStorage.RECEIPT_CACHE_NAME).size())
    }

    @ParameterizedTest(name = "after close={0}ms, present={1}")
    @CsvSource("1999, true", "2000, false")
    fun `finite session expiry starts at actual network close and ends exactly at its deadline`(
        afterCloseMillis: Long, expectedPresent: Boolean
    ): Unit = withIgnite { ignite ->
        // Arrange: final state commits before physical close, and its acknowledgement arrives later.
        val clock = AdjustableSessionClock()
        val startedAt = clock.millis()
        val firstStore = storage(ignite, clock)
        val secondStore = storage(ignite, clock)
        fun request() = SessionConnectRequest(
            clientId = "finite-expiry-device",
            nodeId = ignite.cluster().localNode().consistentId().toString(),
            nodeBootId = ignite.cluster().localNode().id(), connectionId = UUID.randomUUID().toString(),
            protocolVersion = 5, cleanStart = false, expiryIntervalSeconds = 2
        )
        val first = firstStore.activate(firstStore.beginConnect(request()))
        firstStore.subscribe(first.owner, listOf(SubscriptionRecord(
            id = "finite-expiry-device:expiry/+", clientId = first.owner.clientId, topicFilter = "expiry/+",
            qos = 1, nodeId = first.owner.nodeId, shardKey = "expiry", subscriptionIdentifier = 23
        )))
        firstStore.saveSessionMessage(first.owner, InflightDirection.INBOUND, inflightFixture(InflightDirection.INBOUND))
        firstStore.saveSessionMessage(first.owner, InflightDirection.OUTBOUND, inflightFixture(InflightDirection.OUTBOUND))
        clock.setMillis(startedAt + 10_000)
        assertTrue(firstStore.snapshot(first.owner).online)
        firstStore.disconnect(first.owner)
        val closedAt = startedAt + 19_000
        clock.setMillis(startedAt + 20_000)
        firstStore.completeDisconnection(first.owner, closedAt)

        // Act: elapsed time is measured from the observed close, not final commit or acknowledgement.
        clock.setMillis(closedAt + afterCloseMillis)
        val next = secondStore.activate(secondStore.beginConnect(request()))

        // Assert: an expired session cannot be resurrected by its subscription or inflight children.
        assertEquals(expectedPresent, next.sessionPresent)
        assertTrue(next.owner.epoch > first.owner.epoch)
        val snapshot = secondStore.snapshot(next.owner)
        if (expectedPresent) {
            assertEquals(first.owner.sessionId, next.owner.sessionId)
            assertEquals("expiry/+", snapshot.subscriptions.single().topicFilter)
            assertEquals(23, snapshot.subscriptions.single().subscriptionIdentifier)
            assertEquals(next.owner, snapshot.subscriptions.single().sessionOwner)
            assertReceiptFields(inflightFixture(InflightDirection.INBOUND), snapshot.receipts.single())
            assertInflightFields(inflightFixture(InflightDirection.OUTBOUND), snapshot.outbound.single())
        } else {
            assertNotEquals(first.owner.sessionId, next.owner.sessionId)
            assertTrue(snapshot.subscriptions.isEmpty())
            assertTrue(snapshot.receipts.isEmpty())
            assertTrue(snapshot.outbound.isEmpty())
        }
        assertThrows(StaleSessionOwnerException::class.java) { firstStore.unsubscribe(first.owner, "expiry/+") }
    }

    @Test
    fun `bounded retired session cleanup cannot delete a replacement with the same topics and packet identifiers`(): Unit = withIgnite { ignite ->
        // Arrange: expiry retires a subscription and two directions of packet 7.
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        fun request() = SessionConnectRequest(
            clientId = "retired-cleanup-device",
            nodeId = ignite.cluster().localNode().consistentId().toString(),
            nodeBootId = ignite.cluster().localNode().id(), connectionId = UUID.randomUUID().toString(),
            protocolVersion = 5, cleanStart = false, expiryIntervalSeconds = 1
        )
        val first = store.activate(store.beginConnect(request()))
        fun subscription(qos: Int) = SubscriptionRecord(
            id = "retired-cleanup-device:cleanup/+", clientId = first.owner.clientId, topicFilter = "cleanup/+",
            qos = qos, nodeId = first.owner.nodeId, shardKey = "cleanup"
        )
        store.subscribe(first.owner, listOf(subscription(1)))
        store.saveSessionMessage(first.owner, InflightDirection.INBOUND, inflightFixture(InflightDirection.INBOUND))
        store.saveSessionMessage(first.owner, InflightDirection.OUTBOUND, inflightFixture(InflightDirection.OUTBOUND))
        store.disconnect(first.owner)
        store.completeDisconnection(first.owner, clock.millis())
        clock.setMillis(clock.millis() + 1000)
        val replacement = store.activate(store.beginConnect(request()))
        assertFalse(replacement.sessionPresent)
        assertNotEquals(first.owner.sessionId, replacement.owner.sessionId)
        val inbound = inflightFixture(InflightDirection.INBOUND).copy(actualTopic = "new/inbound")
        val outbound = inflightFixture(InflightDirection.OUTBOUND).copy(actualTopic = "new/outbound")
        store.subscribe(replacement.owner, listOf(subscription(2)))
        store.saveSessionMessage(replacement.owner, InflightDirection.INBOUND, inbound)
        store.saveSessionMessage(replacement.owner, InflightDirection.OUTBOUND, outbound)
        val retired = requireNotNull(ignite.cache<Any, Any>(IgniteOwnedSessionStorage.CLEANUP_CACHE_NAME))
        assertEquals(1, retired.size())

        // Act: resume cleanup in three bounded transactions, including across repository instances.
        repeat(3) { page ->
            val repository = storage(ignite, clock)
            val result = repository.cleanupRetiredSession(first.owner.clientId, first.owner.sessionId, 1)
            assertEquals(1, result.processedRecords)
            assertEquals(1, result.removedRecords)
            assertEquals(page == 2, result.complete)
            val snapshot = repository.snapshot(replacement.owner)
            assertTrue(snapshot.online)
            assertEquals(replacement.owner, snapshot.owner)
            assertEquals(2, snapshot.subscriptions.single().qos)
            assertEquals(replacement.owner, snapshot.subscriptions.single().sessionOwner)
            assertReceiptFields(inbound, snapshot.receipts.single())
            assertInflightFields(outbound, snapshot.outbound.single())
        }

        // Assert: completion is idempotent and the current session can never be a cleanup target.
        val retry = store.cleanupRetiredSession(first.owner.clientId, first.owner.sessionId, 1)
        assertEquals(0, retry.processedRecords)
        assertEquals(0, retry.removedRecords)
        assertTrue(retry.complete)
        assertThrows(IllegalStateException::class.java) {
            store.cleanupRetiredSession(replacement.owner.clientId, replacement.owner.sessionId, 1)
        }
        assertEquals(0, retired.size())
        assertEquals(1, requireNotNull(ignite.cache<Any, Any>(IgniteOwnedSessionStorage.SUBSCRIPTION_CACHE_NAME)).size())
        assertEquals(1, requireNotNull(ignite.cache<Any, Any>(IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME)).size())
        assertEquals(1, ignite.cache<Any, Any>(IgniteOwnedSessionStorage.RECEIPT_CACHE_NAME).size())
    }

    @ParameterizedTest(name = "expiry={0}s, after close={1}ms, present={2}")
    @CsvSource("0, 0, false", "4294967294, 4294967293999, true",
        "4294967294, 4294967294000, false", "4294967295, 4294967295000, true")
    fun `unsigned expiry boundaries distinguish finite deadlines from permanent sessions`(
        expirySeconds: Long, elapsedMillis: Long, expectedPresent: Boolean
    ): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val first = store.activate(store.beginConnect(sessionRequest(ignite, "expiry-boundary-device", expirySeconds)))
        val closedAt = clock.millis()
        store.disconnect(first.owner)
        store.completeDisconnection(first.owner, closedAt)

        clock.setMillis(closedAt + elapsedMillis)
        val next = store.activate(store.beginConnect(sessionRequest(ignite, first.owner.clientId, expirySeconds)))

        assertEquals(expectedPresent, next.sessionPresent)
        if (expectedPresent) assertEquals(first.owner.sessionId, next.owner.sessionId)
        else assertNotEquals(first.owner.sessionId, next.owner.sessionId)
        assertTrue(store.snapshot(next.owner).subscriptions.isEmpty())
    }

    @Test
    fun `activation rechecks expiry when a claim crosses the old session deadline`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val first = store.activate(store.beginConnect(sessionRequest(ignite, "claim-expiry-device", 1)))
        store.subscribe(first.owner, listOf(SubscriptionRecord(
            id = "claim-expiry-device:old/+", clientId = first.owner.clientId, topicFilter = "old/+",
            qos = 1, nodeId = first.owner.nodeId, shardKey = "old"
        )))
        val closedAt = clock.millis()
        store.disconnect(first.owner)
        store.completeDisconnection(first.owner, closedAt)
        clock.setMillis(closedAt + 999)
        val claim = store.beginConnect(sessionRequest(ignite, first.owner.clientId, 1))

        clock.setMillis(closedAt + 1000)
        val next = store.activate(claim)

        assertFalse(next.sessionPresent)
        assertNotEquals(first.owner.sessionId, next.owner.sessionId)
        assertTrue(store.snapshot(next.owner).subscriptions.isEmpty())
        val cleaned = store.cleanupRetiredSession(first.owner.clientId, first.owner.sessionId, 1)
        assertEquals(1, cleaned.removedRecords)
        assertTrue(cleaned.complete)
    }

    @Test
    fun `new zero expiry restores an unexpired session and applies only after its next close`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val first = store.activate(store.beginConnect(sessionRequest(ignite, "changed-expiry-device", 2)))
        val closedAt = clock.millis()
        store.disconnect(first.owner)
        store.completeDisconnection(first.owner, closedAt)
        clock.setMillis(closedAt + 1000)

        val restored = store.activate(store.beginConnect(sessionRequest(ignite, first.owner.clientId, 0)))
        assertTrue(restored.sessionPresent)
        assertEquals(first.owner.sessionId, restored.owner.sessionId)
        clock.setMillis(closedAt + 10_000)
        assertTrue(store.snapshot(restored.owner).online)
        store.disconnect(restored.owner)
        store.completeDisconnection(restored.owner, clock.millis())
        val fresh = store.activate(store.beginConnect(sessionRequest(ignite, first.owner.clientId, 0xFFFFFFFFL)))

        assertFalse(fresh.sessionPresent)
        assertNotEquals(restored.owner.sessionId, fresh.owner.sessionId)
    }

    @Test
    fun `finite close requires an observed time and retries cannot extend expiry or bypass handoff`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val first = store.activate(store.beginConnect(sessionRequest(ignite, "close-expiry-device", 1)))
        val closedAt = clock.millis()
        store.disconnect(first.owner)
        assertThrows(IllegalArgumentException::class.java) { store.completeDisconnection(first.owner) }
        val claim = store.beginConnect(sessionRequest(ignite, first.owner.clientId, 1))
        assertEquals(first.owner, claim.predecessor)
        clock.setMillis(closedAt + 2000)
        assertThrows(IllegalStateException::class.java) { store.activate(claim) }

        store.completeDisconnection(first.owner, closedAt)
        assertDoesNotThrow { store.completeDisconnection(first.owner, clock.millis()) }
        assertDoesNotThrow { store.completeDisconnection(first.owner, -1) }
        assertThrows(IllegalStateException::class.java) { store.activate(claim) }
        store.confirmHandoff(claim, first.owner)
        val next = store.activate(claim)

        assertFalse(next.sessionPresent)
        assertNotEquals(first.owner.sessionId, next.owner.sessionId)
        assertThrows(StaleSessionOwnerException::class.java) { store.completeDisconnection(first.owner, clock.millis()) }
    }

    @ParameterizedTest(name = "protocol={0}, invalid expiry={1}")
    @CsvSource("4, 1", "5, -1", "5, 4294967296")
    fun `invalid expiry inputs cannot reserve a connection`(protocol: Int, expirySeconds: Long): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val request = sessionRequest(ignite, "invalid-expiry-device", expirySeconds, protocol)
        assertThrows(IllegalArgumentException::class.java) { store.beginConnect(request) }
        assertFalse(requireNotNull(ignite.cache<String, Any>(IgniteOwnedSessionStorage.HEADER_CACHE_NAME)).containsKey(request.clientId))
        val connected = store.activate(store.beginConnect(sessionRequest(ignite, request.clientId, 0xFFFFFFFFL)))
        assertFalse(connected.sessionPresent)
    }

    @Test
    fun `clean start retires old state without erasing its delayed will`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val firstStore = storage(ignite, clock)
        val nextStore = storage(ignite, clock)
        val closedAt = clock.millis()
        val first = firstStore.activate(firstStore.beginConnect(
            sessionRequest(ignite, "clean-start-will", 60).copy(will = SessionWillSpec(
                JsonPublishMessage(0, 1, false, true, "status/offline", byteArrayOf(0, -1, 2)), 30
            ))
        ))
        val willId = requireNotNull(first.snapshot.willId)
        firstStore.subscribe(first.owner, listOf(SubscriptionRecord(
            id = "old:readings/+", clientId = first.owner.clientId, topicFilter = "readings/+",
            qos = 1, nodeId = first.owner.nodeId, shardKey = "readings"
        )))
        firstStore.saveSessionMessage(first.owner, InflightDirection.INBOUND, inflightFixture(InflightDirection.INBOUND))
        firstStore.saveSessionMessage(first.owner, InflightDirection.OUTBOUND, inflightFixture(InflightDirection.OUTBOUND))
        firstStore.disconnect(first.owner)
        firstStore.completeDisconnection(first.owner, closedAt)
        clock.setMillis(closedAt + 5000)

        val replacement = nextStore.activate(nextStore.beginConnect(
            sessionRequest(ignite, first.owner.clientId, 60).copy(cleanStart = true, will = SessionWillSpec(
                JsonPublishMessage(0, 2, false, false, "status/replacement", byteArrayOf(3)), 10
            ))
        ))

        assertFalse(replacement.sessionPresent)
        assertNotEquals(first.owner.sessionId, replacement.owner.sessionId)
        assertTrue(replacement.snapshot.subscriptions.isEmpty())
        assertTrue(replacement.snapshot.receipts.isEmpty())
        assertTrue(replacement.snapshot.outbound.isEmpty())
        val replacementWillId = requireNotNull(replacement.snapshot.willId)
        assertNotEquals(willId, replacementWillId)
        val replacementWill = requireNotNull(nextStore.getWill(replacement.owner, replacementWillId))
        assertNull(replacementWill.publishAtMillis)
        assertEquals("status/replacement", requireNotNull(replacementWill.spec).publication.topicName)
        val pending = requireNotNull(nextStore.getWill(first.owner, willId))
        assertEquals(first.owner, pending.sourceOwner)
        assertEquals(closedAt, pending.closedAtMillis)
        assertEquals(closedAt + 5000, pending.publishAtMillis)
        assertEquals("status/offline", requireNotNull(pending.spec).publication.topicName)
        assertArrayEquals(byteArrayOf(0, -1, 2), requireNotNull(pending.spec).publication.payload)
        assertTrue(requireNotNull(pending.spec).publication.isRetain)
        assertEquals(1, requireNotNull(pending.spec).publication.qosLevel)
        assertTrue(nextStore.cleanupRetiredSession(first.owner.clientId, first.owner.sessionId, 100).complete)
        assertEquals(pending, nextStore.getWill(first.owner, willId))
        assertEquals(replacementWill, nextStore.getWill(replacement.owner, replacementWillId))
        assertThrows(StaleSessionOwnerException::class.java) { firstStore.unsubscribe(first.owner, "readings/+") }
    }

    @Test
    fun `mqtt311 clean session discards state on close and can be replaced by a persistent session`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val request = sessionRequest(ignite, "mqtt311-clean", 0, 4).copy(cleanStart = true)
        val first = store.activate(store.beginConnect(request))
        assertFalse(first.sessionPresent)
        store.disconnect(first.owner)
        store.completeDisconnection(first.owner, clock.millis())
        val next = store.activate(store.beginConnect(sessionRequest(ignite, first.owner.clientId, 0xFFFFFFFFL, 4)))
        assertFalse(next.sessionPresent)
        assertNotEquals(first.owner.sessionId, next.owner.sessionId)
    }

    @ParameterizedTest
    @EnumSource(SessionTerminationCause::class)
    fun `first committed termination cause controls the will despite duplicate close notifications`(
        cause: SessionTerminationCause
    ): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val closedAt = clock.millis()
        val first = store.activate(store.beginConnect(sessionRequest(ignite, "will-cause", 0xFFFFFFFFL).copy(
            will = SessionWillSpec(JsonPublishMessage(0, 0, false, false, "status/offline", byteArrayOf(7)), 30)
        )))
        val willId = requireNotNull(first.snapshot.willId)
        store.disconnect(first.owner, cause = cause)
        store.disconnect(first.owner, cause = if (cause == SessionTerminationCause.NORMAL_DISCONNECT)
            SessionTerminationCause.CONNECTION_LOST else SessionTerminationCause.NORMAL_DISCONNECT)
        assertThrows(IllegalArgumentException::class.java) { store.completeDisconnection(first.owner) }
        clock.setMillis(closedAt + 10_000)
        store.completeDisconnection(first.owner, closedAt)
        store.completeDisconnection(first.owner, closedAt + 10_000)

        val will = store.getWill(first.owner, willId)
        if (cause == SessionTerminationCause.NORMAL_DISCONNECT) assertNull(will) else {
            assertEquals(cause, requireNotNull(will).terminationCause)
            assertEquals(closedAt, will.closedAtMillis)
            assertEquals(closedAt + 30_000, will.publishAtMillis)
            assertNull(will.sessionExpiresAtMillis)
        }
    }

    @ParameterizedTest(name = "expiry={0}, delay={1}, reconnectAfter={2}, willRemains={3}")
    @CsvSource("60, 30, 29999, false", "60, 30, 30000, true", "60, 0, 0, true",
        "1, 30, 999, false", "1, 30, 1000, true", "4294967295, 4294967295, 10000, false")
    fun `only a successful timely same session restore suppresses the exact old will`(
        expiry: Long, delay: Long, elapsed: Long, remains: Boolean
    ): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val secondStore = storage(ignite, clock)
        val closedAt = clock.millis()
        val first = store.activate(store.beginConnect(sessionRequest(ignite, "will-delay", expiry).copy(
            will = SessionWillSpec(JsonPublishMessage(0, 1, false, false, "status/offline", byteArrayOf(1)), delay)
        )))
        val willId = requireNotNull(first.snapshot.willId)
        store.disconnect(first.owner)
        store.completeDisconnection(first.owner, closedAt)
        val pending = requireNotNull(store.getWill(first.owner, willId))
        assertEquals(closedAt + minOf(delay, expiry) * 1000L, pending.publishAtMillis)
        clock.setMillis(closedAt + elapsed)
        val abandoned = secondStore.beginConnect(sessionRequest(ignite, first.owner.clientId, expiry).copy(cleanStart = true))
        secondStore.abandon(abandoned)
        assertEquals(pending, secondStore.getWill(first.owner, willId), "An unsuccessful Clean Start must not end the old Session")
        val replacement = secondStore.activate(secondStore.beginConnect(sessionRequest(ignite, first.owner.clientId, expiry)))
        assertEquals(expiry == 0xFFFFFFFFL || elapsed < expiry * 1000L, replacement.sessionPresent)
        assertEquals(remains, secondStore.getWill(first.owner, willId) != null)
        assertNull(secondStore.getWill(first.owner.copy(connectionId = "another-connection"), willId))
        assertThrows(StaleSessionOwnerException::class.java) { store.disconnect(first.owner) }
    }

    @Test
    fun `same session restore registers a distinct will using a detached connect snapshot`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val first = store.activate(store.beginConnect(sessionRequest(ignite, "new-will", 60).copy(
            will = SessionWillSpec(JsonPublishMessage(0, 1, false, false, "status/old", byteArrayOf(1)), 30)
        )))
        val oldWillId = requireNotNull(first.snapshot.willId)
        store.disconnect(first.owner)
        store.completeDisconnection(first.owner, clock.millis())
        val input = SessionWillSpec(JsonPublishMessage(0, 2, false, true, "status/new", byteArrayOf(2)), 10)
        val claim = store.beginConnect(sessionRequest(ignite, first.owner.clientId, 60).copy(will = input))
        input.publication.payload[0] = 99
        val second = store.activate(claim)

        assertTrue(second.sessionPresent)
        val newWillId = requireNotNull(second.snapshot.willId)
        assertNotEquals(oldWillId, newWillId)
        assertNull(store.getWill(first.owner, oldWillId))
        val newWill = requireNotNull(store.getWill(second.owner, newWillId))
        assertArrayEquals(byteArrayOf(2), requireNotNull(newWill.spec).publication.payload)
        assertEquals(second.owner, newWill.sourceOwner)
        assertNull(newWill.publishAtMillis)
        requireNotNull(newWill.spec).publication.payload[0] = 88
        assertArrayEquals(byteArrayOf(2), requireNotNull(requireNotNull(store.getWill(second.owner, newWillId)).spec).publication.payload)
        assertThrows(StaleSessionOwnerException::class.java) { store.completeDisconnection(first.owner, clock.millis()) }
    }

    @Test
    fun `durable will publication claim retries after lease expiry and survives a new storage instance`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val closedAt = clock.millis()
        val first = store.activate(store.beginConnect(sessionRequest(ignite, "durable-will", 60).copy(
            will = SessionWillSpec(JsonPublishMessage(0, 1, false, false, "status/durable", byteArrayOf(9)), 0)
        )))
        val willId = requireNotNull(first.snapshot.willId)
        store.disconnect(first.owner)
        store.completeDisconnection(first.owner, closedAt)

        val claimed = store.openMaintenance().use { it.claimDuePublications(closedAt, 8, 8, 1_000).items }
        assertEquals(1, claimed.size)
        val publication = claimed.single()
        assertEquals("will:$willId", publication.publicationId)
        assertEquals(1, publication.attempt)
        assertTrue(store.openMaintenance().use { it.claimDuePublications(closedAt, 8, 8, 1_000).items }.isEmpty())

        val restarted = storage(ignite, clock)
        clock.setMillis(closedAt + 999)
        assertTrue(restarted.openMaintenance().use { it.claimDuePublications(clock.millis(), 8, 8, 1_000).items }.isEmpty())
        clock.setMillis(closedAt + 1_001)
        val recovered = restarted.openMaintenance().use { it.claimDuePublications(clock.millis(), 8, 8, 1_000).items }
        assertEquals(1, recovered.size)
        assertEquals(2, recovered.single().attempt)
        assertFalse(store.completeWillPublication(publication, clock.millis()),
            "An expired dispatcher must not acknowledge the newer claim")
        assertFalse(store.failWillPublication(publication, clock.millis() + 100, clock.millis()),
            "An expired dispatcher must not reschedule the newer claim")
        restarted.preparePublicationDeliveries(recovered.single(), emptyList())
        assertTrue(restarted.completeWillPublication(recovered.single(), clock.millis()))
        assertFalse(restarted.completeWillPublication(recovered.single(), clock.millis()))
        assertEquals(WillPublicationState.COMPLETED,
            requireNotNull(restarted.getWill(first.owner, willId)).publicationState)
    }

    @ParameterizedTest(name = "session expiry={0}")
    @ValueSource(longs = [0L, 60L])
    fun `failed durable will publication is rescheduled and stale owner cannot acknowledge it`(expirySeconds: Long): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val first = store.activate(store.beginConnect(sessionRequest(ignite, "durable-will-failure", expirySeconds).copy(
            will = SessionWillSpec(JsonPublishMessage(0, 0, false, false, "status/retry", byteArrayOf(1)), 0)
        )))
        val willId = requireNotNull(first.snapshot.willId)
        store.disconnect(first.owner)
        store.completeDisconnection(first.owner, clock.millis())
        val publication = store.openMaintenance().use { it.claimDuePublications(clock.millis(), 8, 8, 1_000).items }.single()
        val stale = first.owner.copy(connectionId = "stale")
        assertFalse(store.failWillPublication(publication.copy(sourceOwner = stale), clock.millis() + 100, clock.millis()))
        assertTrue(store.failWillPublication(publication, clock.millis() + 100, clock.millis()))
        assertEquals(WillPublicationState.PENDING, requireNotNull(store.getWill(first.owner, willId)).publicationState)
        clock.setMillis(clock.millis() + 100)
        assertEquals(2, store.openMaintenance().use { it.claimDuePublications(clock.millis(), 8, 8, 1_000).items }.single().attempt)
    }

    @Test
    fun `clean start preserves a claimed predecessor Will lease and its first publication time`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val first = store.activate(store.beginConnect(sessionRequest(ignite, "claimed-will-clean-start", 60).copy(
            will = SessionWillSpec(JsonPublishMessage(0, 1, false, false, "status/old", byteArrayOf(1)))
        )))
        val willId = requireNotNull(first.snapshot.willId)
        store.disconnect(first.owner)
        store.completeDisconnection(first.owner, clock.millis())
        val publication = store.openMaintenance().use { it.claimDuePublications(clock.millis(), 8, 1, 1_000).items }.single()

        val replacement = store.activate(store.beginConnect(sessionRequest(ignite, first.owner.clientId, 60).copy(
            cleanStart = true, will = SessionWillSpec(JsonPublishMessage(0, 1, false, false, "status/new", byteArrayOf(2)))
        )))

        val oldWill = requireNotNull(store.getWill(first.owner, willId))
        assertEquals(WillPublicationState.IN_FLIGHT, oldWill.publicationState,
            "Starting a new Session must not revoke an independent, already-publishing Will lease")
        assertEquals(publication.claimId, oldWill.publicationClaimId)
        assertEquals(publication.firstPublishedAtMillis, oldWill.firstPublishedAtMillis)
        store.preparePublicationDeliveries(publication, emptyList())
        assertTrue(store.completePublication(publication, clock.millis()))
        assertNotNull(store.getWill(replacement.owner, requireNotNull(replacement.snapshot.willId)))
    }

    @Test
    fun `clock rollback during same session restore cannot suppress an already claimed Will`(): Unit = withIgnite { ignite ->
        val clock = AdjustableSessionClock()
        val store = storage(ignite, clock)
        val closedAt = clock.millis()
        val first = store.activate(store.beginConnect(sessionRequest(ignite, "claimed-will-clock-rollback", 60).copy(
            will = SessionWillSpec(JsonPublishMessage(0, 1, false, false, "status/rollback", byteArrayOf(1)), 10)
        )))
        val willId = requireNotNull(first.snapshot.willId)
        store.disconnect(first.owner)
        store.completeDisconnection(first.owner, closedAt)
        clock.setMillis(closedAt + 10_000)
        val publication = store.openMaintenance().use { it.claimDuePublications(clock.millis(), 8, 1, 1_000).items }.single()

        clock.setMillis(closedAt + 5_000)
        val restored = store.activate(store.beginConnect(sessionRequest(ignite, first.owner.clientId, 60)))

        assertTrue(restored.sessionPresent)
        val will = store.getWill(first.owner, willId)
        assertNotNull(will, "Clock rollback must not undo publication start when the same Session reconnects")
        assertEquals(publication.claimId, requireNotNull(will).publicationClaimId)
        assertEquals(publication.firstPublishedAtMillis, will.firstPublishedAtMillis)
        store.preparePublicationDeliveries(publication, emptyList())
        assertTrue(store.completePublication(publication, clock.millis()))
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `mqtt311 cannot reserve a session with mqtt5 will semantics`(hasProperties: Boolean): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val will = SessionWillSpec(JsonPublishMessage(0, 1, false, false, "status/offline", byteArrayOf(),
            if (hasProperties) JsonArray().add(JsonObject().put("id", 0x03).put("val", "text/plain")) else null),
            if (hasProperties) 0 else 1)
        val request = sessionRequest(ignite, "mqtt311-invalid-will", 0xFFFFFFFFL, 4)
        assertThrows(IllegalArgumentException::class.java) { store.beginConnect(request.copy(will = will)) }
        assertFalse(requireNotNull(ignite.cache<String, Any>(IgniteOwnedSessionStorage.HEADER_CACHE_NAME)).containsKey(request.clientId))
        val valid = store.activate(store.beginConnect(request.copy(will = SessionWillSpec(will.publication.copy(properties = null), 0))))
        assertFalse(valid.sessionPresent)
        assertEquals(valid.owner, store.snapshot(valid.owner).owner)
    }

    @Test
    fun `late online metadata and offline completion cannot overwrite a replacement client owner`(): Unit = withIgnite { ignite ->
        val store = storage(ignite)
        val first = store.activate(store.beginConnect(sessionRequest(ignite, "owned-client-status", 0xFFFFFFFFL)))
        store.updateClient(first.owner, ClientRecord(first.owner.clientId, true, deviceType = "sensor"))
        assertEquals(first.owner, requireNotNull(store.getClient(first.owner.clientId)).sessionOwner)
        store.disconnect(first.owner)
        store.completeDisconnection(first.owner)
        val next = store.activate(store.beginConnect(sessionRequest(ignite, first.owner.clientId, 0xFFFFFFFFL)))
        assertThrows(StaleSessionOwnerException::class.java) {
            store.updateClient(first.owner, ClientRecord(first.owner.clientId, false, deviceType = "stale"))
        }
        assertThrows(StaleSessionOwnerException::class.java) { store.completeDisconnection(first.owner) }
        val current = requireNotNull(store.getClient(next.owner.clientId))
        assertEquals(next.owner, current.sessionOwner)
        assertTrue(current.isConnected)
        assertEquals("sensor", current.deviceType)
        assertEquals(listOf(current), store.getAllClients())
    }

    private fun sessionRequest(ignite: Ignite, clientId: String, expiryIntervalSeconds: Long, protocol: Int = 5) = SessionConnectRequest(
        clientId = clientId, nodeId = ignite.cluster().localNode().consistentId().toString(),
        nodeBootId = ignite.cluster().localNode().id(), connectionId = UUID.randomUUID().toString(),
        protocolVersion = protocol, cleanStart = false, expiryIntervalSeconds = expiryIntervalSeconds
    )

    private fun outboundByteFixture(
        packetId: Int,
        payload: ByteArray = byteArrayOf(0),
        topic: String = "a",
        actualTopic: String = topic,
        properties: MqttProperties = MqttProperties()
    ) = InflightMessage(packetId,
        MqttPublishMessage.create(packetId, MqttQoS.EXACTLY_ONCE, false, false, topic, Buffer.buffer(payload), properties),
        MqttQoS.EXACTLY_ONCE, actualTopic, createdAt = 1_700_000_000_000L, lastSendAt = 1_700_000_000_000L,
        status = InflightStatus.WAITING_FOR_PUBREC)

    private fun inflightFixture(direction: InflightDirection): InflightMessage {
        val inbound = direction == InflightDirection.INBOUND
        val properties = MqttProperties().apply {
            add(MqttProperties.StringProperty(MqttProperties.MqttPropertyType.CONTENT_TYPE.value(),
                if (inbound) "application/cbor" else "application/json"))
        }
        return InflightMessage(
            messageId = 7,
            message = MqttPublishMessage.create(
                if (inbound) 7 else 71, MqttQoS.EXACTLY_ONCE, !inbound, inbound,
                if (inbound) "source/inbound" else "source/outbound",
                Buffer.buffer(if (inbound) byteArrayOf(0, 1, -1) else byteArrayOf(2, 0, -2)), properties
            ),
            effectiveQos = if (inbound) MqttQoS.EXACTLY_ONCE else MqttQoS.AT_LEAST_ONCE,
            actualTopic = if (inbound) "resolved/inbound" else "resolved/outbound",
            expiryInterval = if (inbound) 901 else 902,
            retryCount = if (inbound) 2 else 3,
            lastSendAt = if (inbound) 1_700_000_000_100L else 1_700_000_000_200L,
            createdAt = if (inbound) 1_700_000_000_000L else 1_700_000_000_010L,
            status = if (inbound) InflightStatus.WAITING_FOR_PUBREL else InflightStatus.WAITING_FOR_PUBACK
        )
    }

    private fun IgniteOwnedSessionStorage.saveSessionMessage(owner: SessionOwner, direction: InflightDirection, message: InflightMessage) {
        if (direction == InflightDirection.INBOUND) receiveInboundQos2(owner, message.messageId,
            JsonPublishMessage.from(message.message).copy(topicName = message.actualTopic), PublicationExtensions.EMPTY)
        else saveInflight(owner, direction, message)
    }

    private fun assertReceiptFields(expected: InflightMessage, actual: InboundQos2Receipt) {
        assertEquals(expected.messageId, actual.packetId)
        assertEquals(InboundQos2State.WAITING, actual.state)
        assertEquals(JsonPublishMessage.from(expected.message).copy(topicName = expected.actualTopic), actual.publication)
        assertEquals(PublicationExtensions.EMPTY, actual.extensions)
    }

    private fun assertInflightFields(expected: InflightMessage, actual: InflightMessage) {
        assertEquals(expected.messageId, actual.messageId)
        assertEquals(expected.effectiveQos, actual.effectiveQos)
        assertEquals(expected.actualTopic, actual.actualTopic)
        assertEquals(expected.expiryInterval, actual.expiryInterval)
        assertEquals(expected.retryCount, actual.retryCount)
        assertEquals(expected.lastSendAt, actual.lastSendAt)
        assertEquals(expected.createdAt, actual.createdAt)
        assertEquals(expected.status, actual.status)
        assertEquals(expected.message.messageId(), actual.message.messageId())
        assertEquals(expected.message.qosLevel(), actual.message.qosLevel())
        assertEquals(expected.message.isDup, actual.message.isDup)
        assertEquals(expected.message.isRetain, actual.message.isRetain)
        assertEquals(expected.message.topicName(), actual.message.topicName())
        assertArrayEquals(expected.message.payload().bytes, actual.message.payload().bytes)
        val contentType = MqttProperties.MqttPropertyType.CONTENT_TYPE.value()
        assertEquals(expected.message.properties().getProperty(contentType).value(),
            actual.message.properties().getProperty(contentType).value())
        assertEquals(1, actual.message.properties().listAll().size)
    }

    private fun storage(
        ignite: Ignite,
        clock: Clock = Clock.systemUTC(),
        publicationCapacity: PublicationCapacityConfig = PublicationCapacityConfig(),
        durabilityBarrier: (Ignite) -> Unit = {},
        maxOutboundBytesPerSession: Long = DEFAULT_MAX_OUTBOUND_BYTES_PER_SESSION
    ) = IgniteOwnedSessionStorage(
        ignite,
        cacheConfig(IgniteOwnedSessionStorage.HEADER_CACHE_NAME),
        cacheConfig(IgniteOwnedSessionStorage.SUBSCRIPTION_CACHE_NAME),
        cacheConfig(IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME),
        cacheConfig(IgniteOwnedSessionStorage.CLEANUP_CACHE_NAME),
        cacheConfig(IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME),
        clock,
        publicationCapacity = publicationCapacity,
        durabilityBarrier = durabilityBarrier,
        maxOutboundBytesPerSession = maxOutboundBytesPerSession
    )

    private fun cacheConfig(name: String) = CacheConfig.fromJson(JsonObject()
        .put("name", name)
        .put("cacheMode", "PARTITIONED")
        .put("backups", 0)
        .put("atomicityMode", "TRANSACTIONAL")
        .put("writeSynchronizationMode", "FULL_SYNC"))

    private fun withIgnite(block: (Ignite) -> Unit) {
        val handler = ConsoleHandler().apply { level = Level.WARNING }
        val logger = Logger.getAnonymousLogger().apply {
            level = Level.WARNING
            useParentHandlers = false
            addHandler(handler)
        }
        val igniteLogger = object : JavaLogger(logger, false) {
            override fun getLogger(category: Any?): IgniteLogger = this
        }
        try {
            Ignition.start(igniteConfiguration(igniteLogger)).use(block)
        } finally {
            logger.removeHandler(handler)
            handler.close()
        }
    }

    private fun igniteConfiguration(logger: IgniteLogger): IgniteConfiguration = IgniteConfiguration().apply {
        setUserAttributes(mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION))
        setIgniteInstanceName("owned-session-${UUID.randomUUID()}")
        setConsistentId("owned-session-test")
        setGridLogger(logger)
        setFailureHandler(StopNodeFailureHandler())
        setWorkDirectory(workDir.toString())
        setLocalHost("127.0.0.1")
        setClusterStateOnStart(ClusterState.ACTIVE)
        setMetricsLogFrequency(0)
        setPublicThreadPoolSize(2)
        setSystemThreadPoolSize(2)
        setStripedPoolSize(2)
        setQueryThreadPoolSize(2)
        setDataStreamerThreadPoolSize(2)
        setServiceThreadPoolSize(2)
        setUtilityCachePoolSize(2)
        setManagementThreadPoolSize(2)
        setRebalanceThreadPoolSize(1)
        setDiscoverySpi(TcpDiscoverySpi().apply {
            setLocalAddress("127.0.0.1")
            setIpFinder(TcpDiscoveryVmIpFinder(true))
        })
        setDataStorageConfiguration(DataStorageConfiguration().apply {
            setDefaultDataRegionConfiguration(DataRegionConfiguration().apply {
                setInitialSize(32L * 1024 * 1024)
                setMaxSize(128L * 1024 * 1024)
                setPersistenceEnabled(false)
            })
            setDataRegionConfigurations(DataRegionConfiguration().apply {
                setName("non-session-region")
                setInitialSize(16L * 1024 * 1024)
                setMaxSize(64L * 1024 * 1024)
                setPersistenceEnabled(false)
            })
        })
    }

    enum class CacheReopenCase {
        DIFFERENT_DATA_REGION, READ_THROUGH, WRITE_THROUGH, CACHE_STORE, WRITE_BEHIND,
        REBALANCE_DISABLED, IGNORE_PARTITION_LOSS, INTERCEPTOR, EXPLICIT_DEFAULT_REGION
    }

    enum class PendingRelease { ABANDON, EXPIRE }

    companion object {
        @JvmStatic
        fun cacheReopenCases(): Stream<Arguments> = listOf(
            IgniteOwnedSessionStorage.HEADER_CACHE_NAME, IgniteOwnedSessionStorage.SUBSCRIPTION_CACHE_NAME,
            IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME, IgniteOwnedSessionStorage.CLEANUP_CACHE_NAME,
            IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME, IgniteOwnedSessionStorage.RECEIPT_CACHE_NAME
        ).flatMap { cacheName -> CacheReopenCase.entries.map { Arguments.of(cacheName, it) } }.stream()
    }
}

private class EmptySessionStore : CacheStoreAdapter<Any, Any>(), Serializable {
    override fun load(key: Any): Any? = null
    override fun write(entry: Cache.Entry<out Any, out Any>): Unit = Unit
    override fun delete(key: Any): Unit = Unit
}

private class IdentitySessionInterceptor : CacheInterceptorAdapter<Any, Any>()

private class AdjustableSessionClock(
    private val currentMillis: AtomicLong = AtomicLong(Instant.parse("2026-11-04T00:00:00Z").toEpochMilli()),
    private val zone: ZoneId = ZoneOffset.UTC
) : Clock() {
    override fun getZone(): ZoneId = zone
    override fun withZone(zone: ZoneId): Clock = AdjustableSessionClock(currentMillis, zone)
    override fun instant(): Instant = Instant.ofEpochMilli(currentMillis.get())
    override fun millis(): Long = currentMillis.get()
    fun setMillis(value: Long) { currentMillis.set(value) }
}
