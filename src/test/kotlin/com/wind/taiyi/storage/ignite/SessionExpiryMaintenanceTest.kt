package com.wind.taiyi.storage.ignite

import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.PublicationExtensions
import com.wind.taiyi.common.InflightStatus
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.ClientRecord
import com.wind.taiyi.storage.ConnectedSession
import com.wind.taiyi.storage.InflightDirection
import com.wind.taiyi.storage.OfflineSessionImport
import com.wind.taiyi.storage.SessionMaintenanceResult
import com.wind.taiyi.storage.SessionConnectClaim
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.SessionWillSpec
import com.wind.taiyi.storage.SubscriptionRecord
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.messages.MqttPublishMessage
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteCluster
import org.apache.ignite.IgniteLogger
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.cache.query.Query
import org.apache.ignite.cache.query.QueryCursor
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.logger.java.JavaLogger
import org.apache.ignite.lang.IgniteClosure
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertDoesNotThrow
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
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Path
import java.time.Clock
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import java.util.logging.ConsoleHandler
import java.util.logging.Level
import java.util.logging.Logger

class SessionExpiryMaintenanceTest {
    @TempDir
    lateinit var workDir: Path

    @ParameterizedTest(name = "node-left hint={0}")
    @ValueSource(booleans = [true, false])
    fun `bounded maintenance compensates every absent owner even without a node-left hint`(withHint: Boolean) = withIgnite { ignite ->
        val clock = MaintenanceClock()
        val store = storage(ignite, clock)
        val nodeId = ignite.cluster().localNode().consistentId().toString()
        val failedBootId = UUID.randomUUID()
        val sessions = (1..3).map { index ->
            store.activate(store.beginConnect(request(ignite, "failed-$index", 60).copy(
                nodeId = nodeId, nodeBootId = failedBootId,
                will = SessionWillSpec(JsonPublishMessage(0, 1, false, false, "status/failed-$index", byteArrayOf(1)))
            )))
        }
        val live = store.activate(store.beginConnect(request(ignite, "live", 60).copy(nodeId = nodeId)))

        store.openMaintenance().use { maintenance ->
            if (withHint) maintenance.observeNodeFailure(nodeId, failedBootId, clock.millis())
            var compensated = 0
            repeat(10) {
                val result = maintenance.step(1, 1, 1)
                assertTrue(result.examinedHeaders <= 1)
                assertEquals(0, result.failedRecords)
                compensated += result.compensatedOwners
            }
            assertEquals(3, compensated, "Every session on the absent incarnation must be compensated once")
        }
        sessions.forEach { session ->
            assertTrue(store.hasCompletedDisconnection(session.owner))
            val will = requireNotNull(store.getWill(session.owner, requireNotNull(session.snapshot.willId)))
            assertEquals(clock.millis(), will.publishAtMillis)
        }
        assertTrue(store.snapshot(live.owner).online, "The current live incarnation must remain active")
    }

    @Test
    fun `publication scan counts ineligible rows against its budget and resumes the owned cursor`() = withIgnite { ignite ->
        val clock = MaintenanceClock()
        val realStore = storage(ignite, clock)
        repeat(5) { index ->
            realStore.activate(realStore.beginConnect(request(ignite, "not-due-$index", 60).copy(
                will = SessionWillSpec(JsonPublishMessage(0, 1, false, false, "status/$index", byteArrayOf(1)))
            )))
        }
        MaintenanceQueryProbe().use { probe ->
            var visits = 0
            var totalVisits = 0
            probe.afterNext = { name ->
                if (name == IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME) { visits++; totalVisits++ }
            }
            storage(observedIgnite(ignite, queryProbe = probe), clock).openMaintenance().use { maintenance ->
                repeat(6) { round ->
                    visits = 0
                    val batch = maintenance.claimDuePublications(clock.millis(), 2, 1, 1_000)
                    assertTrue(batch.items.isEmpty())
                    assertTrue(visits <= 2, "Ineligible records must consume the scan allowance: $visits")
                    assertEquals(visits, batch.scanned, "Every physical row, including quota controls, must count")
                    assertEquals(round < 5, batch.scanIncomplete, "Both cursors must finish before the pass is terminal")
                }
                assertEquals(11, totalVisits, "The pass includes five Wills, five quota buckets and one configuration row")
            }
            assertEquals(0, probe.liveCursorCount, "Stopping maintenance must close its publication cursor")
        }
    }

    @Test
    fun `completed publisher head continues before a new scan failure without losing its committed claim`() = withIgnite { ignite ->
        val clock = MaintenanceClock()
        MaintenanceQueryProbe().use { probe ->
            val store = storage(observedIgnite(ignite, queryProbe = probe), clock)
            val owner = store.activate(store.beginConnect(request(ignite, "continuation-source", 60))).owner
            fun publication(packetId: Int, value: String) =
                JsonPublishMessage(packetId, 2, false, false, "continuation/topic", value.toByteArray())

            val first = store.receiveInboundQos2(owner, 61, publication(61, "a"), PublicationExtensions.EMPTY)
            val second = store.receiveInboundQos2(owner, 62, publication(62, "b"), PublicationExtensions.EMPTY)
            val releasedFirst = requireNotNull(store.releaseInboundQos2(owner, 61, first.exchangeId))
            val releasedSecond = requireNotNull(store.releaseInboundQos2(owner, 62, second.exchangeId))

            store.openMaintenance().use { maintenance ->
                // The entire fixture fits, so the first pass reaches both EOFs regardless of hash order.
                val initial = maintenance.claimDuePublications(clock.millis(), 1_000, 8, 1_000)
                assertEquals(listOf(releasedFirst.publicationId), initial.items.map { it.publicationId })
                assertFalse(initial.scanIncomplete)
                assertEquals(0, probe.liveCursorCount)
                assertEquals(emptyList<Any>(), store.preparePublicationDeliveries(initial.items.single(), emptyList()))
                assertTrue(store.completePublication(initial.items.single(), clock.millis()))

                val scanFailure = IllegalStateException("Native publication scan reopening failed")
                var failedQueries = 0
                probe.beforeQuery = { name ->
                    if (name == IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME) {
                        failedQueries++
                        throw scanFailure
                    }
                }

                // A completion hint must claim the authoritative successor before reopening the scan.
                val continued = maintenance.claimDuePublications(clock.millis(), 4, 8, 1_000)

                assertEquals(1, failedQueries, "Continuation must leave scan budget and reach the native query fault")
                assertEquals(listOf(releasedSecond.publicationId), continued.items.map { it.publicationId },
                    "A later scan failure must preserve an already committed successor claim")
                assertTrue(continued.scanIncomplete, "The failed scan must remain retryable")
                assertTrue(continued.scanned in 1..4, "Continuation and scan must share the bounded allowance")
            }
        }
    }

    @Test
    fun `completed Wills are reclaimed after one day without breaking current session references`() = withIgnite { ignite ->
        val clock = MaintenanceClock()
        val store = storage(ignite, clock)
        val first = store.activate(store.beginConnect(request(ignite, "completed-will", 0xFFFFFFFFL).copy(
            will = SessionWillSpec(JsonPublishMessage(0, 1, false, false, "status/old", byteArrayOf(1)))
        )))
        val oldWillId = requireNotNull(first.snapshot.willId)
        val completedAt = clock.millis()
        store.disconnect(first.owner)
        store.completeDisconnection(first.owner, completedAt)
        store.openMaintenance().use { maintenance ->
            val publication = maintenance.claimDuePublications(clock.millis(), 64, 1, 1_000).items.single()
            assertEquals(emptyList<Any>(), store.preparePublicationDeliveries(publication, emptyList()))
            assertTrue(store.completePublication(publication, completedAt))
        }
        val metadata = store.getClient(first.owner.clientId)

        store.openMaintenance().use { maintenance ->
            clock.setMillis(completedAt + 86_400_000L - 1)
            assertTrue(maintenance.claimDuePublications(clock.millis(), 64, 1, 1_000).items.isEmpty())
            assertNotNull(store.getWill(first.owner, oldWillId))
            clock.setMillis(completedAt + 86_400_000L)
            assertTrue(maintenance.claimDuePublications(clock.millis(), 64, 1, 1_000).items.isEmpty())
            assertNull(store.getWill(first.owner, oldWillId), "Completed payloads must not accumulate indefinitely")
        }
        assertEquals(metadata, store.getClient(first.owner.clientId))
        val restored = store.activate(store.beginConnect(request(ignite, first.owner.clientId, 0xFFFFFFFFL)))
        assertTrue(restored.sessionPresent, "Deleting the completed Will must detach its current header reference")
        assertEquals(first.owner.sessionId, restored.owner.sessionId)
    }

    @Test
    fun `expiry without reconnect retires and cleans one child per round while preserving the will and client metadata`() = withIgnite { ignite ->
        val clock = MaintenanceClock()
        val store = storage(ignite, clock)
        val session = store.activate(store.beginConnect(request(ignite, "offline", 2).copy(
            will = SessionWillSpec(JsonPublishMessage(0, 1, false, true, "status/offline", byteArrayOf(0, -1)), 30)
        )))
        store.updateClient(session.owner, ClientRecord(session.owner.clientId, true, deviceType = "sensor"))
        store.subscribe(session.owner, listOf(subscription(session.owner.clientId)))
        store.saveSessionMessage(session.owner, InflightDirection.INBOUND, inflight(InflightDirection.INBOUND))
        store.saveSessionMessage(session.owner, InflightDirection.OUTBOUND, inflight(InflightDirection.OUTBOUND))
        val closedAt = clock.millis()
        store.disconnect(session.owner)
        store.completeDisconnection(session.owner, closedAt)
        val metadata = store.getClient(session.owner.clientId)
        val willId = requireNotNull(session.snapshot.willId)
        val will = requireNotNull(store.getWill(session.owner, willId))

        store.openMaintenance().use { maintenance ->
            clock.setMillis(closedAt + 1999)
            val before = maintenance.step(1, 1, 1)
            assertEquals(0, before.retiredSessions)
            assertEquals(0, before.processedRecords)

            clock.setMillis(closedAt + 2000)
            val first = maintenance.step(1, 1, 1)
            assertEquals(1, first.retiredSessions, "Expiry must be retired without a subsequent CONNECT")
            assertEquals(1, first.processedRecords)
            assertEquals(1, first.removedRecords)
            assertEquals(0, first.failedRecords)
            repeat(2) {
                val next = maintenance.step(1, 1, 1)
                assertEquals(0, next.retiredSessions)
                assertEquals(1, next.processedRecords)
                assertEquals(1, next.removedRecords)
                assertEquals(0, next.failedRecords)
            }
            val complete = maintenance.step(1, 1, 1)
            assertEquals(0, complete.processedRecords)
            assertEquals(0, complete.removedRecords)
            assertEquals(metadata, store.getClient(session.owner.clientId))
            assertEquals(will, store.getWill(session.owner, willId))
            assertTrue(store.cleanupRetiredSession(session.owner.clientId, session.owner.sessionId, 1).complete)
        }
    }

    @Test
    fun `expired pending connect claim is reclaimed without letting a late claimant affect a new claim`() = withIgnite { ignite ->
        val clock = MaintenanceClock()
        val store = storage(ignite, clock)
        val request = request(ignite, "expired-claim", 60)
        val expired = store.beginConnect(request)

        clock.setMillis(clock.millis() + 30_000L)
        store.openMaintenance().use { maintenance ->
            val result = maintenance.step(1, 1, 1)
            assertEquals(1, result.expiredClaims)
            assertEquals(0, result.retiredSessions)
            assertEquals(0, result.failedRecords)
        }
        assertNull(store.getClient(request.clientId), "An empty expired claim must remove its header")

        val replacementClaim = store.beginConnect(request.copy(connectionId = UUID.randomUUID().toString()))
        assertNotEquals(expired.claimId, replacementClaim.claimId)
        store.abandon(expired)
        assertThrows(IllegalStateException::class.java) { store.activate(expired) }

        val connected = store.activate(replacementClaim)
        assertFalse(connected.sessionPresent)
        assertEquals(replacementClaim.request.connectionId, connected.owner.connectionId)
    }

    @Test
    fun `pending claim candidate is rechecked after a replacement claim commits`() = withIgnite { ignite ->
        val clock = MaintenanceClock()
        val store = storage(ignite, clock)
        val request = request(ignite, "claim-race", 60)
        val expired = store.beginConnect(request)
        var replacementClaim: SessionConnectClaim? = null
        var replaced = false
        val observed = observedIgnite(ignite, afterNext = { cacheName ->
            if (!replaced && cacheName == IgniteOwnedSessionStorage.HEADER_CACHE_NAME) {
                replaced = true
                clock.setMillis(clock.millis() + 30_000L)
                replacementClaim = store.beginConnect(request.copy(connectionId = UUID.randomUUID().toString()))
            }
        })

        storage(observed, clock).openMaintenance().use { maintenance ->
            val result = maintenance.step(1, 1, 1)
            assertEquals(0, result.expiredClaims)
            assertEquals(0, result.retiredSessions)
            assertEquals(0, result.failedRecords)
        }
        val replacement = requireNotNull(replacementClaim)
        store.abandon(expired)
        assertThrows(IllegalStateException::class.java) { store.activate(expired) }
        val connected = store.activate(replacement)
        assertFalse(connected.sessionPresent)
        assertEquals(replacement.request.connectionId, connected.owner.connectionId)
    }

    @Test
    fun `expired handoff claim is reclaimed without changing an active owner or its children`() = withIgnite { ignite ->
        val clock = MaintenanceClock()
        val store = storage(ignite, clock)
        val active = store.activate(store.beginConnect(request(ignite, "active-claim", 60).copy(
            will = SessionWillSpec(JsonPublishMessage(0, 1, false, false, "status/active", byteArrayOf(3)), 10)
        )))
        val willId = requireNotNull(active.snapshot.willId)
        store.updateClient(active.owner, ClientRecord(active.owner.clientId, true, deviceType = "router"))
        store.subscribe(active.owner, listOf(subscription(active.owner.clientId)))
        val handoff = store.beginConnect(request(ignite, active.owner.clientId, 60))

        clock.setMillis(clock.millis() + 30_000L)
        store.openMaintenance().use { maintenance ->
            val result = maintenance.step(1, 1, 1)
            assertEquals(1, result.expiredClaims)
            assertEquals(0, result.retiredSessions)
            assertEquals(0, result.failedRecords)
        }

        val before = store.snapshot(active.owner)
        assertTrue(before.online)
        assertEquals(active.owner, before.owner)
        assertEquals(1, before.subscriptions.size)
        assertEquals(active.owner, requireNotNull(store.getClient(active.owner.clientId)).sessionOwner)
        assertEquals(active.owner, requireNotNull(store.getWill(active.owner, willId)).sourceOwner)

        store.subscribe(active.owner, listOf(subscription(active.owner.clientId).copy(topicFilter = "active/extra")))
        assertEquals(2, store.snapshot(active.owner).subscriptions.size)

        val replacementClaim = store.beginConnect(request(ignite, active.owner.clientId, 60))
        assertNotEquals(handoff.claimId, replacementClaim.claimId)
        store.abandon(replacementClaim)
        assertEquals(2, store.snapshot(active.owner).subscriptions.size)
        assertEquals(active.owner, requireNotNull(store.getWill(active.owner, willId)).sourceOwner)
    }

    @Test
    fun `pending claim deadline is monotonic across a clock rollback until a later maintenance pass`() = withIgnite { ignite ->
        val clock = MaintenanceClock()
        val store = storage(ignite, clock)
        val request = request(ignite, "claim-clock", 60)
        val claim = store.beginConnect(request)
        val deadline = clock.millis() + 30_000L

        store.openMaintenance().use { maintenance ->
            clock.setMillis(deadline - 1)
            val beforeDeadline = maintenance.step(1, 1, 1)
            assertEquals(0, beforeDeadline.expiredClaims)
            assertEquals(claim.claimId, store.beginConnect(request).claimId)

            clock.setMillis(deadline - 2)
            val afterRollback = maintenance.step(1, 1, 1)
            assertEquals(0, afterRollback.expiredClaims)
            assertEquals(claim.claimId, store.beginConnect(request).claimId)

            clock.setMillis(deadline)
            val atDeadline = maintenance.step(1, 1, 1)
            assertEquals(1, atDeadline.expiredClaims)
            val replacement = store.beginConnect(request.copy(connectionId = UUID.randomUUID().toString()))
            assertNotEquals(claim.claimId, replacement.claimId)
            store.abandon(replacement)
        }
    }

    @Test
    fun `expired claim preserves metadata-only import and allows a fresh session`() = withIgnite { ignite ->
        val clock = MaintenanceClock()
        val store = storage(ignite, clock)
        val clientId = "metadata-claim"
        val input = OfflineSessionImport(
            importId = "metadata-claim-import",
            sourceDigest = "ab".repeat(32),
            client = ClientRecord(clientId, false, deviceType = "meter",
                lastLoginAt = clock.millis() - 1_000L, createdAt = clock.millis() - 2_000L),
            sessionId = null,
            protocolVersion = 5,
            expiryIntervalSeconds = 0,
            closedAtMillis = clock.millis(),
            willSettled = true
        )
        val receipt = store.importOfflineSession(input)
        val claim = store.beginConnect(request(ignite, clientId, 60))

        clock.setMillis(clock.millis() + 30_000L)
        store.openMaintenance().use { maintenance ->
            val result = maintenance.step(1, 1, 1)
            assertEquals(1, result.expiredClaims)
            assertEquals(0, result.retiredSessions)
            assertEquals(0, result.failedRecords)
        }

        val metadata = requireNotNull(store.getClient(clientId))
        assertFalse(metadata.isConnected)
        assertNull(metadata.sessionOwner)
        assertEquals("meter", metadata.deviceType)
        assertEquals(receipt, store.importOfflineSession(input), "Claim expiry must not alter import provenance")

        val replacement = store.beginConnect(request(ignite, clientId, 60))
        assertNotEquals(claim.claimId, replacement.claimId)
        val connected = store.activate(replacement)
        assertFalse(connected.sessionPresent)
        assertEquals(replacement.request.connectionId, connected.owner.connectionId)
        assertThrows(IllegalStateException::class.java) { store.importOfflineSession(input) }
    }

    @Test
    fun `pending connect survives retirement but clock rollback cannot restore the retired session or suppress its will`() = withIgnite { ignite ->
        val clock = MaintenanceClock()
        val store = storage(ignite, clock)
        val first = store.activate(store.beginConnect(request(ignite, "rollback", 2).copy(
            will = SessionWillSpec(JsonPublishMessage(0, 0, false, false, "status/rollback", byteArrayOf(7)), 30)
        )))
        store.subscribe(first.owner, listOf(subscription(first.owner.clientId)))
        val closedAt = clock.millis()
        store.disconnect(first.owner)
        store.completeDisconnection(first.owner, closedAt)
        val willId = requireNotNull(first.snapshot.willId)
        clock.setMillis(closedAt + 1999)
        val pending = store.beginConnect(request(ignite, first.owner.clientId, 60))

        store.openMaintenance().use { maintenance ->
            clock.setMillis(closedAt + 2000)
            val retired = maintenance.step(1, 1, 1)
            assertEquals(1, retired.retiredSessions)
            assertEquals(1, retired.removedRecords)
            assertEquals(0, retired.failedRecords)
        }
        clock.setMillis(closedAt + 1999)

        val replacement = store.activate(pending)

        assertFalse(replacement.sessionPresent, "A retired session must stay ended when the clock moves backwards")
        assertNotEquals(first.owner.sessionId, replacement.owner.sessionId)
        assertEquals(2L, replacement.owner.epoch)
        assertTrue(replacement.snapshot.subscriptions.isEmpty())
        val will = store.getWill(first.owner, willId)
        assertNotNull(will, "The successful new session must not suppress the already-due old Will")
        assertEquals(first.owner, requireNotNull(will).sourceOwner)
        assertTrue(store.snapshot(replacement.owner).online)
    }

    @ParameterizedTest(name = "newSession={0}")
    @ValueSource(booleans = [false, true])
    fun `a discovered candidate cannot retire a replacement owner while two maintainers clean the old state`(newSession: Boolean) = withIgnite { ignite ->
        val clock = MaintenanceClock()
        val firstStore = storage(ignite, clock)
        val nextStore = storage(ignite, clock)
        val first = firstStore.activate(firstStore.beginConnect(request(ignite, "candidate-race", 2)))
        firstStore.subscribe(first.owner, listOf(subscription(first.owner.clientId)))
        firstStore.saveSessionMessage(first.owner, InflightDirection.INBOUND, inflight(InflightDirection.INBOUND))
        firstStore.saveSessionMessage(first.owner, InflightDirection.OUTBOUND, inflight(InflightDirection.OUTBOUND))
        val closedAt = clock.millis()
        firstStore.disconnect(first.owner)
        firstStore.completeDisconnection(first.owner, closedAt)
        clock.setMillis(closedAt + 1999)
        var replacement: ConnectedSession? = null
        val observed = observedIgnite(ignite) { cacheName ->
            if (cacheName == IgniteOwnedSessionStorage.HEADER_CACHE_NAME && replacement == null) {
                val next = nextStore.activate(nextStore.beginConnect(request(ignite, first.owner.clientId,
                    if (newSession) 60 else 0).copy(cleanStart = newSession)))
                replacement = next
                assertEquals(!newSession, next.sessionPresent)
                if (newSession) {
                    nextStore.subscribe(next.owner, listOf(subscription(next.owner.clientId).copy(qos = 2)))
                    nextStore.saveSessionMessage(next.owner, InflightDirection.INBOUND, inflight(InflightDirection.INBOUND, byteArrayOf(9)))
                    nextStore.saveSessionMessage(next.owner, InflightDirection.OUTBOUND, inflight(InflightDirection.OUTBOUND, byteArrayOf(8)))
                }
                clock.setMillis(closedAt + 2000)
                if (!newSession) {
                    // The new zero-expiry close has the same SID, CLOSED state and deadline as
                    // the old candidate. Only the changed full owner identity rejects that hint.
                    nextStore.disconnect(next.owner)
                    nextStore.completeDisconnection(next.owner, clock.millis())
                }
            }
        }

        storage(observed, clock).openMaintenance().use { oldCandidates ->
            nextStore.openMaintenance().use { currentCandidates ->
                val stale = oldCandidates.step(1, 1, 1)
                assertEquals(0, stale.retiredSessions)
                assertEquals(0, stale.failedRecords)
                val next = requireNotNull(replacement)
                if (!newSession) {
                    assertEquals(first.owner.sessionId, next.owner.sessionId)
                    assertThrows(IllegalStateException::class.java) {
                        nextStore.cleanupRetiredSession(next.owner.clientId, next.owner.sessionId, 1)
                    }
                }
                val current = currentCandidates.step(1, 1, 1)
                var retired = stale.retiredSessions + current.retiredSessions
                var removed = stale.removedRecords + current.removedRecords
                repeat(3) {
                    listOf(oldCandidates, currentCandidates).forEach { maintenance ->
                        val result = maintenance.step(1, 1, 1)
                        assertTrue(result.processedRecords <= 1)
                        assertEquals(0, result.failedRecords)
                        retired += result.retiredSessions
                        removed += result.removedRecords
                    }
                }
                assertEquals(if (newSession) 0 else 1, retired)
                assertEquals(3, removed)
                if (newSession) {
                    assertNotEquals(first.owner.sessionId, next.owner.sessionId)
                    val snapshot = nextStore.snapshot(next.owner)
                    assertTrue(snapshot.online)
                    assertEquals(2, snapshot.subscriptions.single().qos)
                    assertEquals(next.owner, snapshot.subscriptions.single().sessionOwner)
                    assertEquals(7, snapshot.receipts.single().packetId)
                    assertEquals(7, snapshot.outbound.single().messageId)
                    assertArrayEquals(byteArrayOf(9), requireNotNull(snapshot.receipts.single().publication).payload)
                    assertArrayEquals(byteArrayOf(8), snapshot.outbound.single().message.payload().bytes)
                }
            }
        }
    }

    @Test
    fun `bounded maintenance rolls back failed deletes and resumes fairly after repository reconstruction`() = withIgnite { ignite ->
        val clock = MaintenanceClock()
        val store = storage(ignite, clock)
        val closedAt = clock.millis()
        fun closed(clientId: String, expiry: Long, withInflight: Boolean = false): ConnectedSession {
            val session = store.activate(store.beginConnect(request(ignite, clientId, expiry)))
            store.subscribe(session.owner, listOf(subscription(clientId)))
            if (withInflight) {
                store.saveSessionMessage(session.owner, InflightDirection.INBOUND, inflight(InflightDirection.INBOUND))
                store.saveSessionMessage(session.owner, InflightDirection.OUTBOUND, inflight(InflightDirection.OUTBOUND))
            }
            store.disconnect(session.owner)
            store.completeDisconnection(session.owner, clock.millis())
            return session
        }
        closed("retired-a", 0, withInflight = true)
        closed("retired-b", 0, withInflight = true)
        var removed = store.openMaintenance().use { maintenance ->
            val result = maintenance.step(2, 1, 1)
            assertEquals(2, result.retiredSessions)
            assertEquals(1, result.removedRecords)
            result.removedRecords
        }
        // Two durable cleanup checkpoints remain, each with at least two children.
        val active = store.activate(store.beginConnect(request(ignite, "active", 0)))
        store.subscribe(active.owner, listOf(subscription(active.owner.clientId)))
        closed("permanent", 0xFFFFFFFFL)
        closed("future", 60)
        var nativeAttempts = 0
        var failDelete = true
        var failPoisonRetirement = false
        var poisonFailures = 0
        val observed = observedIgnite(ignite, beforeRemove = { cacheName ->
            if (cacheName == IgniteOwnedSessionStorage.SUBSCRIPTION_CACHE_NAME || cacheName == IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME || cacheName == IgniteOwnedSessionStorage.RECEIPT_CACHE_NAME) {
                nativeAttempts++
                if (failDelete && nativeAttempts == 2) throw IllegalStateException("Second child delete failed")
            }
        }, beforePut = { cacheName, key ->
            if (failPoisonRetirement && cacheName == IgniteOwnedSessionStorage.HEADER_CACHE_NAME && key == "poison") {
                poisonFailures++
                throw IllegalStateException("One expiry candidate failed")
            }
        })
        storage(observed, clock).openMaintenance().use { maintenance ->
            val failed = maintenance.step(1, 2, 2)
            assertEquals(1, failed.failedRecords)
            assertEquals(2, nativeAttempts, "A rolled-back attempt still consumes the shared child allowance")
            assertEquals(0, failed.processedRecords)
            assertEquals(0, failed.removedRecords)
        }
        failDelete = false
        clock.setMillis(closedAt + 1000)
        val input = OfflineSessionImport("expiry-import", "ab".repeat(32),
            ClientRecord("ownerless", false, deviceType = "meter", lastLoginAt = closedAt, createdAt = closedAt - 1000),
            "imported-session", 5, 1, closedAt, true, subscriptions = listOf(subscription("ownerless")))
        val receipt = store.importOfflineSession(input)
        val metadata = store.getClient(input.client.id)
        val poison = closed("poison", 0)
        failPoisonRetirement = true

        // Rebuild both repository and cursor ownership after the failed physical transaction.
        val rebuilt = storage(observed, clock)
        rebuilt.openMaintenance().use { maintenance ->
            var retired = 0
            repeat(14) {
                nativeAttempts = 0
                val result = maintenance.step(1, 2, 2)
                assertTrue(result.examinedHeaders <= 1)
                assertTrue(result.examinedCleanupEntries <= 2)
                assertTrue(result.processedRecords <= 2)
                assertTrue(nativeAttempts <= 2)
                retired += result.retiredSessions
                removed += result.removedRecords
            }
            assertEquals(1, retired, "The healthy ownerless candidate must be reached despite a failing candidate")
            assertTrue(poisonFailures > 0)
            assertEquals(7, removed, "The first delete in the failed transaction must have rolled back")
            failPoisonRetirement = false
            repeat(7) {
                nativeAttempts = 0
                val result = maintenance.step(1, 2, 2)
                assertEquals(0, result.failedRecords)
                assertTrue(nativeAttempts <= 2)
                retired += result.retiredSessions
                removed += result.removedRecords
            }
            assertEquals(2, retired)
            assertEquals(8, removed)
        }
        assertTrue(rebuilt.cleanupRetiredSession(poison.owner.clientId, poison.owner.sessionId, 1).complete)
        assertEquals(1, rebuilt.snapshot(active.owner).subscriptions.size)
        assertEquals(1, rebuilt.currentSubscriptions(clientId = "permanent", onlineOnly = false).size)
        assertEquals(1, rebuilt.currentSubscriptions(clientId = "future", onlineOnly = false).size)
        assertEquals(metadata, rebuilt.getClient(input.client.id))
        assertEquals(receipt, rebuilt.importOfflineSession(input), "Retirement must preserve the original import receipt")
        clock.setMillis(closedAt + 999)
        val connected = rebuilt.activate(rebuilt.beginConnect(request(ignite, input.client.id, 60)))
        assertFalse(connected.sessionPresent, "An idempotent import retry must not revive an ownerless retired session")
        assertNotEquals(input.sessionId, connected.owner.sessionId)
        assertEquals(1L, connected.owner.epoch)
        assertTrue(connected.snapshot.subscriptions.isEmpty())
    }

    @Test
    fun `query iterator and shared close failures retain cursor ownership until retry and topology reset`() = withIgnite { ignite ->
        val clock = MaintenanceClock()
        val realStore = storage(ignite, clock)
        repeat(3) { realStore.activate(realStore.beginConnect(request(ignite, "active-$it", 60))) }
        MaintenanceQueryProbe().use { probe ->
            val observedStore = storage(observedIgnite(ignite, queryProbe = probe), clock)
            listOf("query", "iterator", "close").forEach { phase ->
                val failure = IllegalStateException("Native $phase failure")
                when (phase) {
                    "query" -> probe.beforeQuery = { name ->
                        if (name == IgniteOwnedSessionStorage.CLEANUP_CACHE_NAME) throw failure
                    }
                    "iterator" -> probe.afterNext = { name ->
                        if (name == IgniteOwnedSessionStorage.HEADER_CACHE_NAME) throw failure
                    }
                    "close" -> probe.beforeClose = { name ->
                        if (name == IgniteOwnedSessionStorage.HEADER_CACHE_NAME) throw failure
                    }
                }
                val maintenance = observedStore.openMaintenance()
                try {
                    val result = assertDoesNotThrow<SessionMaintenanceResult> {
                        maintenance.step(if (phase == "close") 10 else 1, 1, 1)
                    }
                    assertEquals(1, result.failedRecords, phase)
                    assertEquals(if (phase == "close") 1 else 0, probe.liveCursorCount, phase)
                    probe.resetFaults()
                    assertEquals(0, maintenance.step(1, 1, 1).failedRecords, "$phase must be retryable")
                } finally {
                    probe.resetFaults()
                    maintenance.close()
                }
                assertEquals(0, probe.liveCursorCount, phase)
            }

            observedStore.openMaintenance().use { maintenance ->
                assertEquals(0, maintenance.step(1, 1, 1).failedRecords)
                assertEquals(1, probe.liveCursorCount)
                val opened = probe.openedCursorCount
                val closed = probe.closedCursorCount
                probe.topologyOffset++
                assertEquals(0, maintenance.step(1, 1, 1).failedRecords)
                assertEquals(2, probe.openedCursorCount - opened, "Both scans reopen after topology changes")
                assertEquals(2, probe.closedCursorCount - closed, "The old header cursor closes before reopening")
                assertEquals(1, probe.liveCursorCount)
            }
            assertEquals(0, probe.liveCursorCount)

            // Keep both cursors open: several active headers and two retired child queues.
            repeat(2) { index ->
                val old = realStore.activate(realStore.beginConnect(request(ignite, "queued-$index", 0)))
                realStore.subscribe(old.owner, listOf(subscription(old.owner.clientId)))
                realStore.disconnect(old.owner)
                realStore.completeDisconnection(old.owner, clock.millis())
                realStore.activate(realStore.beginConnect(request(ignite, old.owner.clientId, 60).copy(cleanStart = true)))
            }
            val maintenance = observedStore.openMaintenance()
            val sharedFailure = IllegalStateException("Both cursors reported the same native close failure")
            val closeAttempts = mutableListOf<String>()
            try {
                assertEquals(0, maintenance.step(1, 1, 1).failedRecords)
                assertEquals(2, probe.liveCursorCount)
                probe.beforeClose = { name -> closeAttempts += name; throw sharedFailure }

                val reported = assertThrows(IllegalStateException::class.java) { maintenance.close() }

                assertSame(sharedFailure, reported)
                assertEquals(2, closeAttempts.size)
                assertEquals(setOf(IgniteOwnedSessionStorage.HEADER_CACHE_NAME, IgniteOwnedSessionStorage.CLEANUP_CACHE_NAME),
                    closeAttempts.toSet())
                assertEquals(2, probe.liveCursorCount, "Failed closes must retain both handles for retry")
            } finally {
                probe.resetFaults()
                maintenance.close()
            }
            assertEquals(0, probe.liveCursorCount)
            val closed = probe.closedCursorCount
            maintenance.close()
            assertEquals(closed, probe.closedCursorCount)
            assertThrows(IllegalStateException::class.java) { maintenance.step(1, 1, 1) }
        }
    }

    private fun request(ignite: Ignite, clientId: String, expiry: Long) = SessionConnectRequest(
        clientId, ignite.cluster().localNode().consistentId().toString(), ignite.cluster().localNode().id(),
        UUID.randomUUID().toString(), 5, false, expiry
    )

    private fun subscription(clientId: String) = SubscriptionRecord(
        id = "$clientId:readings/+", clientId = clientId, topicFilter = "readings/+", qos = 1,
        nodeId = "expiry-test", shardKey = "readings"
    )

    private fun inflight(direction: InflightDirection, payload: ByteArray = byteArrayOf(1, 2)) = InflightMessage(
        messageId = 7,
        message = MqttPublishMessage.create(7, MqttQoS.EXACTLY_ONCE, false, false,
            "readings/value", Buffer.buffer(payload), MqttProperties()),
        effectiveQos = MqttQoS.EXACTLY_ONCE,
        actualTopic = "readings/value",
        status = if (direction == InflightDirection.INBOUND) InflightStatus.WAITING_FOR_PUBREL else InflightStatus.WAITING_FOR_PUBREC
    )

    private fun IgniteOwnedSessionStorage.saveSessionMessage(owner: com.wind.taiyi.storage.SessionOwner,
        direction: InflightDirection, message: InflightMessage) {
        if (direction == InflightDirection.INBOUND) receiveInboundQos2(owner, message.messageId,
            JsonPublishMessage.from(message.message).copy(topicName = message.actualTopic), PublicationExtensions.EMPTY)
        else saveInflight(owner, direction, message)
    }

    private fun storage(ignite: Ignite, clock: Clock) = IgniteOwnedSessionStorage(
        ignite, cacheConfig(IgniteOwnedSessionStorage.HEADER_CACHE_NAME),
        cacheConfig(IgniteOwnedSessionStorage.SUBSCRIPTION_CACHE_NAME),
        cacheConfig(IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME),
        cacheConfig(IgniteOwnedSessionStorage.CLEANUP_CACHE_NAME),
        cacheConfig(IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME), clock
    )

    private fun cacheConfig(name: String) = CacheConfig.fromJson(JsonObject()
        .put("name", name).put("cacheMode", "PARTITIONED").put("backups", 0)
        .put("atomicityMode", "TRANSACTIONAL").put("writeSynchronizationMode", "FULL_SYNC"))

    /** Observe the public native query boundary after projection, before a storage transaction. */
    private fun observedIgnite(
        real: Ignite,
        beforeRemove: (String) -> Unit = {},
        beforePut: (String, Any?) -> Unit = { _, _ -> },
        queryProbe: MaintenanceQueryProbe? = null,
        afterNext: (String) -> Unit = {}
    ): Ignite = object : Ignite by real {
        private val nativeCluster = real.cluster()
        private val reportedCluster = object : IgniteCluster by nativeCluster {
            override fun topologyVersion(): Long = nativeCluster.topologyVersion() + (queryProbe?.topologyOffset ?: 0L)
        }

        override fun cluster(): IgniteCluster = reportedCluster

        override fun <K, V> getOrCreateCache(cacheCfg: CacheConfiguration<K, V>): IgniteCache<K, V> {
            val cache = real.getOrCreateCache(cacheCfg)
            return object : IgniteCache<K, V> by cache {
                override fun put(key: K, value: V) {
                    beforePut(cache.name, key)
                    cache.put(key, value)
                }

                override fun remove(key: K): Boolean {
                    beforeRemove(cache.name)
                    return cache.remove(key)
                }

                override fun <R> query(qry: Query<R>): QueryCursor<R> {
                    queryProbe?.beforeQuery?.invoke(cache.name)
                    return observeCursor(cache.query(qry), notifyAfterNext = false)
                }

                override fun <T, R> query(qry: Query<T>, transformer: IgniteClosure<T, R>): QueryCursor<R> {
                    queryProbe?.beforeQuery?.invoke(cache.name)
                    return observeCursor(cache.query(qry, transformer))
                }

                private fun <R> observeCursor(cursor: QueryCursor<R>, notifyAfterNext: Boolean = true): QueryCursor<R> {
                    queryProbe?.recordOpen(cursor)
                    return object : QueryCursor<R> by cursor {
                        override fun iterator(): MutableIterator<R> {
                            val iterator = cursor.iterator()
                            return object : MutableIterator<R> by iterator {
                                override fun next(): R = iterator.next().also {
                                    queryProbe?.afterNext?.invoke(cache.name)
                                    if (notifyAfterNext) afterNext(cache.name)
                                }
                            }
                        }

                        override fun close() {
                            queryProbe?.beforeClose?.invoke(cache.name)
                            cursor.close()
                            queryProbe?.recordClose(cursor)
                        }
                    }
                }
            }
        }
    }

    /** Tracks native API handles; fallback cleanup also runs if a production ownership assertion fails. */
    private class MaintenanceQueryProbe : AutoCloseable {
        var beforeQuery: (String) -> Unit = {}
        var afterNext: (String) -> Unit = {}
        var beforeClose: (String) -> Unit = {}
        var topologyOffset: Long = 0L
        private val cursors = mutableSetOf<QueryCursor<*>>()
        val liveCursorCount: Int get() = cursors.size
        var openedCursorCount: Int = 0
            private set
        var closedCursorCount: Int = 0
            private set

        fun recordOpen(cursor: QueryCursor<*>) {
            check(cursors.add(cursor))
            openedCursorCount++
        }

        fun recordClose(cursor: QueryCursor<*>) {
            if (cursors.remove(cursor)) closedCursorCount++
        }

        fun resetFaults() {
            beforeQuery = {}
            afterNext = {}
            beforeClose = {}
        }

        override fun close() {
            var failure: Throwable? = null
            cursors.toList().forEach { cursor ->
                runCatching { cursor.close(); recordClose(cursor) }.onFailure { next ->
                    val previous = failure
                    if (previous == null) failure = next
                    else if (previous !== next) previous.addSuppressed(next)
                }
            }
            failure?.let { throw it }
        }
    }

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
            val configuration = IgniteConfiguration().apply {
                setUserAttributes(mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION))
                setIgniteInstanceName("session-expiry-${UUID.randomUUID()}")
                setConsistentId("session-expiry-test")
                setGridLogger(igniteLogger)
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
                })
            }
            Ignition.start(configuration).use(block)
        } finally {
            logger.removeHandler(handler)
            handler.close()
        }
    }
}

private class MaintenanceClock(
    private val currentMillis: AtomicLong = AtomicLong(Instant.parse("2026-11-11T00:00:00Z").toEpochMilli()),
    private val zone: ZoneId = ZoneOffset.UTC
) : Clock() {
    override fun getZone(): ZoneId = zone
    override fun withZone(zone: ZoneId): Clock = MaintenanceClock(currentMillis, zone)
    override fun instant(): Instant = Instant.ofEpochMilli(currentMillis.get())
    override fun millis(): Long = currentMillis.get()
    fun setMillis(value: Long) { currentMillis.set(value) }
}
