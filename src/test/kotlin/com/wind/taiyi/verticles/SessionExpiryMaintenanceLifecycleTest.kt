package com.wind.taiyi.verticles

import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.Application
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.storage.ClientRecord
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.SessionMaintenance
import com.wind.taiyi.storage.SessionMaintenanceResult
import com.wind.taiyi.storage.PublicationClaimBatch
import com.wind.taiyi.storage.DurablePublication
import com.wind.taiyi.storage.PublicationSource
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.SessionTerminationCause
import com.wind.taiyi.storage.SessionWillSpec
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.storage.WillPublicationState
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.support.OwnedSessionTestStore
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import com.wind.taiyi.verticles.ruleengine.RuleFactory
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import com.wind.taiyi.verticles.ruleengine.rule.RuleConditionType
import com.wind.taiyi.verticles.sharding.ClusterEventListener
import com.wind.taiyi.verticles.sharding.ClusterNodeIdentity
import io.mockk.every
import io.mockk.mockk
import io.vertx.core.Context
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.json.JsonObject
import io.vertx.core.json.JsonArray
import io.vertx.core.eventbus.Message
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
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
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.whenever
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class SessionExpiryMaintenanceLifecycleTest {
    @TempDir
    lateinit var workDirectory: Path

    @Test
    fun `completing a head before the end of a scan immediately rechecks the next pass`() = runBlocking {
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(1).setWorkerPoolSize(2))
        val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
        val storage = mockk<StorageManager>(relaxed = true)
        val owned = mockk<OwnedSessionStorage>(relaxed = true)
        val completed = CompletableDeferred<Unit>()
        val terminalScan = CompletableDeferred<Unit>()
        val nextPass = CompletableDeferred<Unit>()
        val claims = AtomicInteger()
        val now = System.currentTimeMillis()
        val exchange = UUID.randomUUID()
        val work = DurablePublication("qos2:$exchange",
            SessionOwner("scan-publisher", "session", 1, "node", UUID.randomUUID(), "connection"),
            JsonPublishMessage(0, 2, false, false, "scan/expired", byteArrayOf(1),
                JsonArray().add(JsonObject().put("id", 2).put("val", 0))),
            now, 1, "claim", now + 30_000, now, now, PublicationSource.Qos2(exchange))
        val maintenance = object : SessionMaintenance {
            override fun step(maxHeaders: Int, maxCleanupEntries: Int, maxChildRecords: Int) =
                SessionMaintenanceResult(0, 0, 0, 0, 0, 0)

            override fun claimDuePublications(nowMillis: Long, maxScanned: Int, maxItems: Int,
                leaseMillis: Long): PublicationClaimBatch = when (claims.incrementAndGet()) {
                1 -> PublicationClaimBatch(listOf(work), maxScanned, true)
                2 -> PublicationClaimBatch(emptyList(), 1, false).also { terminalScan.complete(Unit) }
                else -> PublicationClaimBatch(emptyList(), 0, false).also { nextPass.complete(Unit) }
            }

            override fun close() = Unit
        }
        every { storage.ownedSessionStorage } returns owned
        every { owned.openMaintenance() } returns maintenance
        every { owned.completePublication(work, any()) } answers { completed.complete(Unit); true }
        try {
            val deployment = vertx.deployVerticle(SessionMaintainVerticle(manager, storage, "scan-progress")).coAwait()
            withTimeout(10_000) { completed.await(); terminalScan.await() }

            assertTrue(withTimeoutOrNull(750) { nextPass.await(); true } == true,
                "Completing an earlier batch can unblock a head already examined by this pass")
            vertx.undeploy(deployment).coAwait()
        } finally {
            vertx.close().coAwait()
        }
        Unit
    }

    @Test
    fun `publication maintenance continues an unfinished empty scan and idles after both cursors finish`() = runBlocking {
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(1).setWorkerPoolSize(2))
        val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
        val storage = mockk<StorageManager>(relaxed = true)
        val owned = mockk<OwnedSessionStorage>(relaxed = true)
        val firstClaim = CompletableDeferred<Unit>()
        val terminalClaim = CompletableDeferred<Unit>()
        val nextPass = CompletableDeferred<Unit>()
        val claims = AtomicInteger()
        val maintenance = object : SessionMaintenance {
            override fun step(maxHeaders: Int, maxCleanupEntries: Int, maxChildRecords: Int) =
                SessionMaintenanceResult(0, 0, 0, 0, 0, 0)

            override fun claimDuePublications(nowMillis: Long, maxScanned: Int, maxItems: Int,
                leaseMillis: Long): PublicationClaimBatch {
                check(Context.isOnWorkerThread())
                return when (claims.incrementAndGet()) {
                    1 -> PublicationClaimBatch(emptyList(), maxScanned, true).also { firstClaim.complete(Unit) }
                    2 -> PublicationClaimBatch(emptyList(), maxScanned, true)
                    3 -> PublicationClaimBatch(emptyList(), 1, false).also { terminalClaim.complete(Unit) }
                    else -> PublicationClaimBatch(emptyList(), 0, false).also { nextPass.complete(Unit) }
                }
            }

            override fun close() = Unit
        }
        every { storage.ownedSessionStorage } returns owned
        every { owned.openMaintenance() } returns maintenance
        try {
            val deployment = vertx.deployVerticle(SessionMaintainVerticle(manager, storage, "scan-progress")).coAwait()
            withTimeout(10_000) { firstClaim.await() }

            assertTrue(withTimeoutOrNull(750) { terminalClaim.await(); true } == true,
                "An unfinished empty scan must yield and continue without waiting another 1.5 seconds")
            assertNull(withTimeoutOrNull(300) { nextPass.await(); true },
                "A terminal empty scan must idle rather than repeatedly reopen its cursors")
            assertEquals(3, claims.get())
            vertx.undeploy(deployment).coAwait()
        } finally {
            vertx.close().coAwait()
        }
        Unit
    }

    @Test
    fun `a failed retained Will retries after session expiry and waits for rule acceptance`() = runBlocking {
        val previousCluster = Application.isCluster
        Application.isCluster = false
        val ruleId = "will-rule-${UUID.randomUUID()}"
        try {
            withContext(Dispatchers.IO) { OwnedSessionTestStore("will-rule", workDirectory) }.use { store ->
                val attempts = AtomicInteger()
                doAnswer { invocation ->
                    if (attempts.incrementAndGet() == 1) throw IllegalStateException("Retained storage unavailable")
                    invocation.callRealMethod()
                }.whenever(store.owned).applyRetainedPublication(org.mockito.kotlin.any())
                val connected = withContext(Dispatchers.IO) {
                    store.owned.activate(store.owned.beginConnect(SessionConnectRequest(
                        "will-rule-publisher", "will-rule", store.nodeBootId, UUID.randomUUID().toString(),
                        5, false, 0, SessionWillSpec(JsonPublishMessage(0, 0, false, true,
                            "will/rule", byteArrayOf(9)))))).also {
                        store.owned.disconnect(it.owner, cause = SessionTerminationCause.CONNECTION_LOST)
                        store.owned.completeDisconnection(it.owner, System.currentTimeMillis())
                    }
                }
                val willId = requireNotNull(connected.snapshot.willId)
                RuleFactory.create(RuleConfig(ruleId, "Will event", "true", emptyList(),
                    conditionType = RuleConditionType.SCRIPT)).getOrThrow()
                val vertx = Vertx.vertx()
                val event = CompletableDeferred<Message<JsonObject>>()
                try {
                    vertx.eventBus().localConsumer<JsonObject>(EventBusAddress.RULE_ENGINE_EVENT) { event.complete(it) }
                        .completion().coAwait()
                    val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
                    val deployment = vertx.deployVerticle(SessionMaintainVerticle(manager, store.storage,
                        "will-rule", null, SubscriptionTreeManager(store.storage))).coAwait()
                    try {
                        val request = withTimeout(10_000) { event.await() }
                        assertEquals(2, attempts.get(), "A failed retained mutation must be retried despite zero Session expiry")
                        assertEquals("will:$willId", request.body().getString("publicationId"))
                        assertEquals("message.publish", request.body().getString("eventType"))
                        assertEquals("will/rule", request.body().getString("topic"))
                        assertEquals(WillPublicationState.IN_FLIGHT, withContext(Dispatchers.IO) {
                            store.owned.getWill(connected.owner, willId)?.publicationState
                        }, "Will completion must wait for rule acceptance")
                        request.reply("processed")
                        withTimeout(5_000) {
                            while (withContext(Dispatchers.IO) {
                                    store.owned.getWill(connected.owner, willId)?.publicationState
                                } != WillPublicationState.COMPLETED) kotlinx.coroutines.delay(25)
                        }
                    } finally {
                        vertx.undeploy(deployment).coAwait()
                    }
                } finally {
                    vertx.close().coAwait()
                }
            }
        } finally {
            RuleFactory.remove(ruleId)
            Application.isCluster = previousCluster
        }
    }

    @Test
    fun `undeploy waits for physical maintenance step before closing its owned worker resource`() = runBlocking {
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(1).setWorkerPoolSize(2))
        val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
        val storage = mockk<StorageManager>(relaxed = true)
        val owned = mockk<OwnedSessionStorage>(relaxed = true)
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val finished = AtomicBoolean(false)
        val opened = AtomicInteger()
        val steps = AtomicInteger()
        val closed = AtomicInteger()
        val maintenance = object : SessionMaintenance {
            override fun step(maxHeaders: Int, maxCleanupEntries: Int, maxChildRecords: Int): SessionMaintenanceResult {
                check(Context.isOnWorkerThread()) { "Maintenance step must run on a storage worker" }
                check(maxHeaders > 0 && maxCleanupEntries > 0 && maxChildRecords > 0)
                check(steps.incrementAndGet() == 1) { "A blocked step must not overlap another step" }
                entered.complete(Unit)
                check(release.await(10, TimeUnit.SECONDS)) { "Test did not release the physical maintenance step" }
                finished.set(true)
                return SessionMaintenanceResult(0, 0, 0, 0, 0, 0)
            }

            override fun close() {
                check(Context.isOnWorkerThread()) { "Maintenance close must run on a storage worker" }
                check(finished.get()) { "The physical step must finish before closing its cursor" }
                closed.incrementAndGet()
            }
        }
        every { storage.ownedSessionStorage } returns owned
        every { owned.openMaintenance() } answers {
            check(Context.isOnWorkerThread()) { "Maintenance factory must run on a storage worker" }
            opened.incrementAndGet()
            maintenance
        }
        try {
            val deployment = vertx.deployVerticle(SessionMaintainVerticle(manager, storage, "node")).coAwait()
            assertTrue(withTimeoutOrNull(5_000) { entered.await(); true } == true,
                "Periodic maintenance must enter the owned storage worker")
            val responsive = CompletableDeferred<Unit>()
            vertx.runOnContext { responsive.complete(Unit) }
            withTimeout(1_000) { responsive.await() }

            val undeploying = vertx.undeploy(deployment)

            assertNull(withTimeoutOrNull(150) { undeploying.coAwait(); true },
                "Undeploy must wait for its accepted physical maintenance step")
            assertFalse(finished.get())
            assertEquals(0, closed.get())
            assertEquals(1, steps.get())
            release.countDown()
            withTimeout(5_000) { undeploying.coAwait() }
            assertTrue(finished.get())
            assertEquals(1, opened.get())
        } finally {
            release.countDown()
            vertx.close().coAwait()
        }
        assertEquals(1, closed.get(), "The opened maintenance handle must be closed exactly once")
    }

    @Test
    fun `periodic maintenance retires and removes an expired Ignite subscription without reconnect`() = runBlocking {
        val nodeId = "expiry-lifecycle"
        val clientId = "expired-offline-client"
        withContext(Dispatchers.IO) { OwnedSessionTestStore(nodeId, workDirectory) }.use { store ->
            val metadata = withContext(Dispatchers.IO) {
                val connected = store.owned.activate(store.owned.beginConnect(SessionConnectRequest(
                    clientId, nodeId, store.nodeBootId, UUID.randomUUID().toString(),
                    protocolVersion = 5, cleanStart = false, expiryIntervalSeconds = 0)))
                store.owned.updateClient(connected.owner, ClientRecord(clientId, true,
                    deviceType = "sensor", deviceModel = "expiry-lifecycle"))
                store.owned.subscribe(connected.owner, listOf(SubscriptionRecord(
                    "$clientId:expiry/+", clientId, "expiry/+", 1, nodeId, "expiry")))
                assertEquals(1, store.owned.snapshot(connected.owner).subscriptions.size)
                store.owned.disconnect(connected.owner, cause = SessionTerminationCause.NORMAL_DISCONNECT)
                store.owned.completeDisconnection(connected.owner, System.currentTimeMillis())
                requireNotNull(store.owned.getClient(clientId))
            }
            val cleaned = CompletableDeferred<Unit>()
            val retired = AtomicInteger()
            val removed = AtomicInteger()
            val failures = AtomicInteger()
            val observed = object : OwnedSessionStorage by store.owned {
                override fun openMaintenance(): SessionMaintenance {
                    check(Context.isOnWorkerThread())
                    val actual = store.owned.openMaintenance()
                    return object : SessionMaintenance {
                        override fun step(maxHeaders: Int, maxCleanupEntries: Int, maxChildRecords: Int): SessionMaintenanceResult {
                            check(Context.isOnWorkerThread())
                            return actual.step(maxHeaders, maxCleanupEntries, maxChildRecords).also { result ->
                                retired.addAndGet(result.retiredSessions)
                                removed.addAndGet(result.removedRecords)
                                failures.addAndGet(result.failedRecords)
                                if (removed.get() > 0) cleaned.complete(Unit)
                            }
                        }

                        override fun close() {
                            check(Context.isOnWorkerThread())
                            actual.close()
                        }
                    }
                }
            }
            val storage = object : StorageManager by store.storage {
                override val ownedSessionStorage: OwnedSessionStorage = observed
            }
            val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(1).setWorkerPoolSize(2))
            try {
                val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
                vertx.deployVerticle(SessionMaintainVerticle(manager, storage, nodeId)).coAwait()

                assertTrue(withTimeoutOrNull(10_000) { cleaned.await(); true } == true,
                    "Periodic maintenance must physically delete the expired child without another CONNECT")

                assertEquals(1, retired.get())
                assertEquals(1, removed.get())
                assertEquals(0, failures.get())
                assertEquals(metadata, withContext(Dispatchers.IO) { store.owned.getClient(clientId) })
            } finally {
                vertx.close().coAwait()
            }
        }
    }

    @Test
    fun `periodic maintenance dispatches a durable Will and acknowledges it after local fanout`() = runBlocking {
        val nodeId = "will-dispatch-lifecycle"
        withContext(Dispatchers.IO) { OwnedSessionTestStore(nodeId, workDirectory) }.use { store ->
            val connected = withContext(Dispatchers.IO) {
                store.owned.activate(store.owned.beginConnect(SessionConnectRequest(
                    "durable-will-lifecycle", nodeId, store.nodeBootId, UUID.randomUUID().toString(),
                    protocolVersion = 5, cleanStart = false, expiryIntervalSeconds = 60,
                    will = SessionWillSpec(JsonPublishMessage(0, 0, false, false,
                        "status/durable", byteArrayOf(4)), 0)
                )))
            }
            val willId = requireNotNull(connected.snapshot.willId)
            withContext(Dispatchers.IO) {
                store.owned.disconnect(connected.owner, cause = SessionTerminationCause.CONNECTION_LOST)
                store.owned.completeDisconnection(connected.owner, System.currentTimeMillis())
            }
            val clientManager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
            val tree = SubscriptionTreeManager(store.storage)
            val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(1).setWorkerPoolSize(2))
            try {
                val deployment = vertx.deployVerticle(
                    SessionMaintainVerticle(clientManager, store.storage, nodeId, null, tree)
                ).coAwait()
                try {
                    withTimeout(10_000) {
                        while (withContext(Dispatchers.IO) {
                                store.owned.getWill(connected.owner, willId)?.publicationState
                            } != WillPublicationState.COMPLETED) {
                            kotlinx.coroutines.delay(100)
                        }
                    }
                } finally {
                    vertx.undeploy(deployment).coAwait()
                }
            } finally {
                vertx.close().coAwait()
            }
            assertEquals(WillPublicationState.COMPLETED,
                withContext(Dispatchers.IO) { requireNotNull(store.owned.getWill(connected.owner, willId)).publicationState })
        }
    }

    @Test
    fun `a failed maintenance step does not stop subsequent worker rounds`() = runBlocking {
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(1).setWorkerPoolSize(2))
        val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
        val storage = mockk<StorageManager>(relaxed = true)
        val owned = mockk<OwnedSessionStorage>(relaxed = true)
        val firstFailure = IllegalStateException("First session expiry maintenance step failed")
        val succeeded = CompletableDeferred<Unit>()
        val attempts = AtomicInteger()
        val opened = AtomicInteger()
        val closed = AtomicInteger()
        val maintenance = object : SessionMaintenance {
            override fun step(maxHeaders: Int, maxCleanupEntries: Int, maxChildRecords: Int): SessionMaintenanceResult {
                check(Context.isOnWorkerThread()) { "Maintenance step must stay on a storage worker" }
                if (attempts.incrementAndGet() == 1) throw firstFailure
                succeeded.complete(Unit)
                return SessionMaintenanceResult(0, 0, 0, 0, 0, 0)
            }

            override fun close() {
                check(Context.isOnWorkerThread()) { "Maintenance close must stay on a storage worker" }
                closed.incrementAndGet()
            }
        }
        every { storage.ownedSessionStorage } returns owned
        every { owned.openMaintenance() } answers {
            check(Context.isOnWorkerThread())
            opened.incrementAndGet()
            maintenance
        }
        try {
            val deployment = vertx.deployVerticle(SessionMaintainVerticle(manager, storage, "node")).coAwait()

            assertTrue(withTimeoutOrNull(10_000) { succeeded.await(); true } == true,
                "A failed maintenance step must allow a later periodic worker round to succeed")

            assertTrue(attempts.get() >= 2)
            assertEquals(1, opened.get(), "Later rounds must reuse the owned maintenance handle")
            withTimeout(5_000) { vertx.undeploy(deployment).coAwait() }
        } finally {
            vertx.close().coAwait()
        }
        assertEquals(1, closed.get(), "A recovered maintenance task must still close its handle exactly once")
    }

    @Test
    fun `maintenance close failure propagates from undeploy without closing the handle twice`() = runBlocking {
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(1).setWorkerPoolSize(2))
        val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
        val storage = mockk<StorageManager>(relaxed = true)
        val owned = mockk<OwnedSessionStorage>(relaxed = true)
        val closeFailure = IllegalStateException("Native session maintenance cursor close failed")
        val opened = AtomicInteger()
        val closed = AtomicInteger()
        val maintenance = object : SessionMaintenance {
            override fun step(maxHeaders: Int, maxCleanupEntries: Int, maxChildRecords: Int): SessionMaintenanceResult {
                check(Context.isOnWorkerThread())
                return SessionMaintenanceResult(0, 0, 0, 0, 0, 0)
            }

            override fun close() {
                check(Context.isOnWorkerThread()) { "A failing maintenance close must still run on a storage worker" }
                closed.incrementAndGet()
                throw closeFailure
            }
        }
        every { storage.ownedSessionStorage } returns owned
        every { owned.openMaintenance() } answers {
            check(Context.isOnWorkerThread())
            opened.incrementAndGet()
            maintenance
        }
        try {
            val deployment = vertx.deployVerticle(SessionMaintainVerticle(manager, storage, "node")).coAwait()

            val failure = runCatching { withTimeout(5_000) { vertx.undeploy(deployment).coAwait() } }.exceptionOrNull()

            assertTrue(failure != null, "Undeploy must report a failed native maintenance close")
            assertTrue(generateSequence(failure) { it.cause }.any { it === closeFailure },
                "Undeploy must preserve the original maintenance close failure as a cause")
            assertEquals(1, opened.get())
        } finally {
            vertx.close().coAwait()
        }
        assertEquals(1, closed.get(), "Final Vert.x close must not close the failed maintenance handle a second time")
    }

    @Test
    fun `cluster node failure is handed to bounded maintenance instead of bypassing the storage worker`() = runBlocking {
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(1).setWorkerPoolSize(2))
        val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
        val storage = mockk<StorageManager>(relaxed = true)
        val owned = mockk<OwnedSessionStorage>(relaxed = true)
        val observed = CompletableDeferred<ClusterNodeIdentity>()
        val closed = AtomicBoolean(false)
        val maintenance = object : SessionMaintenance {
            override fun observeNodeFailure(nodeId: String, nodeBootId: UUID, observedAtMillis: Long) {
                check(Context.isOnWorkerThread()) { "Failure evidence must cross the storage worker boundary" }
                check(observedAtMillis >= 0)
                observed.complete(ClusterNodeIdentity(nodeId, nodeBootId))
            }

            override fun step(maxHeaders: Int, maxCleanupEntries: Int, maxChildRecords: Int): SessionMaintenanceResult =
                SessionMaintenanceResult(0, 0, 0, 0, 0, 0)

            override fun close() {
                closed.set(true)
            }
        }
        val listener = RecordingClusterEventListener()
        every { storage.ownedSessionStorage } returns owned
        every { owned.openMaintenance() } returns maintenance
        val identity = ClusterNodeIdentity("failed-node", UUID.randomUUID())
        try {
            val deployment = vertx.deployVerticle(SessionMaintainVerticle(manager, storage, "node", listener)).coAwait()
            withContext(vertx.dispatcher()) { listener.emitLeft(identity) }
            assertEquals(identity, withTimeout(5_000) { observed.await() })
            withTimeout(5_000) { vertx.undeploy(deployment).coAwait() }
            assertTrue(listener.stopped)
        } finally {
            vertx.close().coAwait()
        }
        assertTrue(closed.get())
    }

    @Test
    fun `undeploy drains an entered node failure worker before closing maintenance`() = runBlocking {
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(1).setWorkerPoolSize(2))
        val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
        val storage = mockk<StorageManager>(relaxed = true)
        val owned = mockk<OwnedSessionStorage>(relaxed = true)
        val entered = CompletableDeferred<Unit>()
        val listenerStopping = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val finished = AtomicBoolean(false)
        val closedBeforeFinished = AtomicBoolean(false)
        val closed = AtomicInteger()
        val maintenance = object : SessionMaintenance {
            override fun observeNodeFailure(nodeId: String, nodeBootId: UUID, observedAtMillis: Long) {
                check(Context.isOnWorkerThread())
                entered.complete(Unit)
                check(release.await(10, TimeUnit.SECONDS)) { "Test did not release the node failure worker" }
                finished.set(true)
            }

            override fun step(maxHeaders: Int, maxCleanupEntries: Int, maxChildRecords: Int): SessionMaintenanceResult =
                SessionMaintenanceResult(0, 0, 0, 0, 0, 0)

            override fun close() {
                check(Context.isOnWorkerThread())
                closedBeforeFinished.set(!finished.get())
                closed.incrementAndGet()
            }
        }
        var callbackJob: Job? = null
        lateinit var emitLeft: (ClusterNodeIdentity) -> Job
        val listener = object : ClusterEventListener {
            override fun start(coroutineScope: CoroutineScope,
                onNodeJoined: suspend (ClusterNodeIdentity) -> Unit,
                onNodeLeft: suspend (ClusterNodeIdentity) -> Unit) {
                val job = SupervisorJob(coroutineScope.coroutineContext[Job])
                callbackJob = job
                val scope = CoroutineScope(coroutineScope.coroutineContext + job)
                emitLeft = { identity -> scope.launch { onNodeLeft(identity) } }
            }

            override suspend fun stop() {
                listenerStopping.complete(Unit)
                callbackJob?.cancelAndJoin()
            }

            override fun getCurrentNodeId(): String = "node"
            override fun getClusterNodes(): Set<String> = setOf("node")
        }
        every { storage.ownedSessionStorage } returns owned
        every { owned.openMaintenance() } returns maintenance
        try {
            val deployment = vertx.deployVerticle(SessionMaintainVerticle(manager, storage, "node", listener)).coAwait()
            withContext(vertx.dispatcher()) { emitLeft(ClusterNodeIdentity("failed-node", UUID.randomUUID())) }
            withTimeout(5_000) { entered.await() }

            val undeploying = vertx.undeploy(deployment)
            withTimeout(5_000) { listenerStopping.await() }
            assertNull(withTimeoutOrNull(150) { undeploying.coAwait(); true },
                "Undeploy must wait for the entered node failure worker, even after cancelling its listener")
            assertEquals(0, closed.get(), "The maintenance cursor must outlive its node failure worker")
            release.countDown()
            withTimeout(5_000) { undeploying.coAwait() }
            assertTrue(finished.get())
            assertEquals(1, closed.get())
            assertFalse(closedBeforeFinished.get())
        } finally {
            release.countDown()
            vertx.close().coAwait()
        }
    }

    private class RecordingClusterEventListener : ClusterEventListener {
        private var onNodeLeft: (suspend (ClusterNodeIdentity) -> Unit)? = null
        var stopped = false

        override fun start(
            coroutineScope: kotlinx.coroutines.CoroutineScope,
            onNodeJoined: suspend (ClusterNodeIdentity) -> Unit,
            onNodeLeft: suspend (ClusterNodeIdentity) -> Unit
        ) {
            this.onNodeLeft = onNodeLeft
        }

        suspend fun emitLeft(identity: ClusterNodeIdentity) {
            requireNotNull(onNodeLeft).invoke(identity)
        }

        override suspend fun stop() {
            stopped = true
            onNodeLeft = null
        }

        override fun getCurrentNodeId(): String = "node"

        override fun getClusterNodes(): Set<String> = setOf("node")
    }
}
