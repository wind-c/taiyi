package com.wind.taiyi.verticles

import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.RetainedMaintenance
import com.wind.taiyi.storage.RetainedMaintenanceResult
import com.wind.taiyi.storage.RetainedMessageStorage
import com.wind.taiyi.storage.SessionMaintenance
import com.wind.taiyi.storage.SessionMaintenanceResult
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.support.OwnedSessionTestStore
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Context
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.messages.MqttPublishMessage
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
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
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class RetainedMaintenanceLifecycleTest {
    @TempDir
    lateinit var workDirectory: Path

    @Test
    fun `periodic retained maintenance physically removes unread expired data and closes its worker handle`(): Unit = runBlocking {
        val nodeId = "retained-expiry-lifecycle"
        withContext(Dispatchers.IO) { OwnedSessionTestStore(nodeId, workDirectory) }.use { store ->
            val actual = store.storage.retainedMessageStorage
            val expiredTopic = "retained/periodic/unread"
            val permanentTopic = "retained/periodic/permanent"
            withContext(Dispatchers.IO) {
                actual.saveRetainedMessage(expiredTopic, message(expiredTopic, "expired", 0))
                actual.saveRetainedMessage(permanentTopic, message(permanentTopic, "sentinel"))
            }
            val cleaned = CompletableDeferred<Unit>()
            val opened = AtomicInteger()
            val removed = AtomicInteger()
            val closed = AtomicInteger()
            val observed = object : RetainedMessageStorage by actual {
                override fun openMaintenance(): RetainedMaintenance {
                    check(Context.isOnWorkerThread()) { "Retained maintenance must open on a storage worker" }
                    val maintenance = actual.openMaintenance()
                    opened.incrementAndGet()
                    return object : RetainedMaintenance {
                        override fun step(maxScanned: Int): RetainedMaintenanceResult {
                            check(Context.isOnWorkerThread()) { "Retained maintenance must step on a storage worker" }
                            return maintenance.step(maxScanned).also { result ->
                                assertEquals(0, result.failedRecords)
                                if (removed.addAndGet(result.removed) > 0) cleaned.complete(Unit)
                            }
                        }

                        override fun close() {
                            check(Context.isOnWorkerThread()) { "Retained maintenance must close on a storage worker" }
                            maintenance.close()
                            closed.incrementAndGet()
                        }
                    }
                }
            }
            val storage = object : StorageManager by store.storage {
                override val retainedMessageStorage: RetainedMessageStorage = observed
            }
            val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(1).setWorkerPoolSize(2))
            try {
                val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
                val deployment = vertx.deployVerticle(SessionMaintainVerticle(manager, storage, nodeId)).coAwait()
                try {
                    withTimeout(5_000) { cleaned.await() }

                    withContext(Dispatchers.IO) {
                        assertFalse(actual.removeRetainedMessage(expiredTopic),
                            "Periodic maintenance must already have physically removed the unread expired record")
                        assertEquals("sentinel", actual.getRetainedMessage(permanentTopic)?.message?.payload()?.toString())
                    }
                    assertEquals(1, opened.get())
                    assertEquals(1, removed.get())
                } finally {
                    vertx.undeploy(deployment).coAwait()
                }
                assertEquals(1, closed.get(), "Undeploy must close the opened retained maintenance handle exactly once")
            } finally {
                vertx.close().coAwait()
            }
        }
    }

    @Test
    fun `undeploy waits for the entered retained worker before closing its scan and keeps the event loop responsive`(): Unit = runBlocking {
        val release = CountDownLatch(1)
        try {
            withStore("retained-worker-drain") { store, vertx ->
                val actual = store.storage.retainedMessageStorage
                val topic = "retained/drain/unread"
                withContext(Dispatchers.IO) { actual.saveRetainedMessage(topic, message(topic, "expired", 0)) }
                val entered = CompletableDeferred<Unit>()
                val finished = AtomicBoolean(false)
                val active = AtomicInteger()
                val steps = AtomicInteger()
                val closed = AtomicInteger()
                val observed = object : RetainedMessageStorage by actual {
                    override fun openMaintenance(): RetainedMaintenance {
                        check(Context.isOnWorkerThread())
                        val maintenance = actual.openMaintenance()
                        return object : RetainedMaintenance {
                            override fun step(maxScanned: Int): RetainedMaintenanceResult {
                                check(Context.isOnWorkerThread())
                                val concurrentSteps = active.incrementAndGet()
                                try {
                                    check(concurrentSteps == 1) { "Retained steps must not overlap" }
                                    steps.incrementAndGet()
                                    val result = maintenance.step(maxScanned)
                                    entered.complete(Unit)
                                    check(release.await(10, TimeUnit.SECONDS)) { "Test did not release the retained worker" }
                                    finished.set(true)
                                    return result
                                } finally {
                                    active.decrementAndGet()
                                }
                            }

                            override fun close() {
                                check(Context.isOnWorkerThread())
                                try {
                                    check(active.get() == 0 && (steps.get() == 0 || finished.get())) {
                                        "Close must follow the physical worker"
                                    }
                                } finally {
                                    maintenance.close()
                                    closed.incrementAndGet()
                                }
                            }
                        }
                    }
                }
                val storage = object : StorageManager by store.storage {
                    override val retainedMessageStorage: RetainedMessageStorage = observed
                }
                val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
                val deployment = vertx.deployVerticle(SessionMaintainVerticle(manager, storage, "retained-worker-drain")).coAwait()
                try {
                    withTimeout(5_000) { entered.await() }
                    val responsive = CompletableDeferred<Unit>()
                    vertx.runOnContext { responsive.complete(Unit) }
                    withTimeout(1_000) { responsive.await() }

                    val undeploying = vertx.undeploy(deployment)

                    assertNull(withTimeoutOrNull(150) { undeploying.coAwait(); true },
                        "Undeploy must wait for the entered retained storage worker")
                    assertFalse(finished.get())
                    assertEquals(0, closed.get())
                    assertEquals(1, active.get())
                    release.countDown()
                    withTimeout(5_000) { undeploying.coAwait() }
                    assertTrue(finished.get())
                    assertEquals(1, steps.get())
                    assertEquals(1, closed.get())
                    withContext(Dispatchers.IO) { assertFalse(actual.removeRetainedMessage(topic)) }
                } finally {
                    release.countDown()
                }
            }
        } finally {
            release.countDown()
        }
    }

    @Test
    fun `retained maintenance factory failure closes the already opened session handle and fails deployment`(): Unit = runBlocking {
        withStore("retained-factory-failure") { store, vertx ->
            val opened = AtomicInteger()
            val closed = AtomicInteger()
            val openFailure = IllegalStateException("Retained scan factory unavailable")
            val observedSessions = object : OwnedSessionStorage by store.owned {
                override fun openMaintenance(): SessionMaintenance {
                    check(Context.isOnWorkerThread())
                    val actual = store.owned.openMaintenance()
                    opened.incrementAndGet()
                    return object : SessionMaintenance by actual {
                        override fun close() {
                            check(Context.isOnWorkerThread())
                            actual.close()
                            closed.incrementAndGet()
                        }
                    }
                }
            }
            val observedRetained = object : RetainedMessageStorage by store.storage.retainedMessageStorage {
                override fun openMaintenance(): RetainedMaintenance {
                    check(Context.isOnWorkerThread())
                    assertEquals(1, opened.get(), "Session maintenance must already be owned before the second factory fails")
                    throw openFailure
                }
            }
            val storage = object : StorageManager by store.storage {
                override val ownedSessionStorage: OwnedSessionStorage = observedSessions
                override val retainedMessageStorage: RetainedMessageStorage = observedRetained
            }
            val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))

            val failure = runCatching {
                withTimeout(5_000) {
                    vertx.deployVerticle(SessionMaintainVerticle(manager, storage, "retained-factory-failure")).coAwait()
                }
            }.exceptionOrNull()

            assertTrue(failure != null, "A failed retained maintenance factory must fail deployment")
            assertTrue(generateSequence(failure) { it.cause }.any { it === openFailure },
                "Deployment must preserve the original retained factory failure")
            assertEquals(1, opened.get())
            assertEquals(1, closed.get(), "Startup rollback must close the native session handle exactly once")
        }
    }

    @Test
    fun `retained close failure is reported without skipping the session maintenance handle`(): Unit = runBlocking {
        withStore("retained-close-retry") { store, vertx ->
            val actual = store.storage.retainedMessageStorage
            val failClose = AtomicBoolean(true)
            val retainedAttempts = AtomicInteger()
            val retainedClosed = AtomicInteger()
            val sessionClosed = AtomicInteger()
            val closeFailure = IllegalStateException("Retained native cursor close failed")
            var nativeMaintenance: RetainedMaintenance? = null
            val observedRetained = object : RetainedMessageStorage by actual {
                override fun openMaintenance(): RetainedMaintenance {
                    check(Context.isOnWorkerThread())
                    val maintenance = actual.openMaintenance().also { nativeMaintenance = it }
                    return object : RetainedMaintenance by maintenance {
                        override fun close() {
                            check(Context.isOnWorkerThread())
                            retainedAttempts.incrementAndGet()
                            if (failClose.getAndSet(false)) throw closeFailure
                            maintenance.close()
                            retainedClosed.incrementAndGet()
                        }
                    }
                }
            }
            val observedSessions = object : OwnedSessionStorage by store.owned {
                override fun openMaintenance(): SessionMaintenance {
                    check(Context.isOnWorkerThread())
                    val maintenance = store.owned.openMaintenance()
                    return object : SessionMaintenance by maintenance {
                        override fun close() {
                            check(Context.isOnWorkerThread())
                            maintenance.close()
                            sessionClosed.incrementAndGet()
                        }
                    }
                }
            }
            val storage = object : StorageManager by store.storage {
                override val ownedSessionStorage: OwnedSessionStorage = observedSessions
                override val retainedMessageStorage: RetainedMessageStorage = observedRetained
            }
            val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
            val verticle = SessionMaintainVerticle(manager, storage, "retained-close-retry")
            try {
                val deployment = vertx.deployVerticle(verticle).coAwait()
                val failure = runCatching { withTimeout(5_000) { vertx.undeploy(deployment).coAwait() } }.exceptionOrNull()

                assertTrue(failure != null, "Undeploy must report the failed retained close")
                assertTrue(generateSequence(failure) { it.cause }.any { it === closeFailure },
                    "Shutdown must retain the original close failure")
                assertEquals(1, retainedAttempts.get())
                assertEquals(0, retainedClosed.get())
                assertEquals(1, sessionClosed.get(), "A failed retained close must not skip session cleanup")
            } finally {
                failClose.set(false)
                // Test cleanup owns the captured native handle after the injected close failure.
                // This is not evidence of a public Verticle stop/retry operation.
                nativeMaintenance?.let { maintenance -> withContext(Dispatchers.IO) { maintenance.close() } }
            }
        }
    }

    @Test
    fun `retained cleanup continues past sixty four rows promptly and idles after the terminal batch`(): Unit = runBlocking {
        withStore("retained-batch-progress") { store, vertx ->
            val actual = store.storage.retainedMessageStorage
            val topics = (0 until 65).map { "retained/batch/$it" }
            withContext(Dispatchers.IO) {
                actual.saveRetainedMessageBatch(topics.associateWith { message(it, "expired", 0) })
            }
            val firstBatch = CompletableDeferred<RetainedMaintenanceResult>()
            val terminalBatch = CompletableDeferred<RetainedMaintenanceResult>()
            val nextPass = CompletableDeferred<Unit>()
            val steps = AtomicInteger()
            val observed = object : RetainedMessageStorage by actual {
                override fun openMaintenance(): RetainedMaintenance {
                    check(Context.isOnWorkerThread())
                    val maintenance = actual.openMaintenance()
                    return object : RetainedMaintenance by maintenance {
                        override fun step(maxScanned: Int): RetainedMaintenanceResult {
                            check(Context.isOnWorkerThread())
                            assertEquals(64, maxScanned, "The periodic worker must keep its fixed finite scan budget")
                            return maintenance.step(maxScanned).also { result ->
                                when (steps.incrementAndGet()) {
                                    1 -> firstBatch.complete(result)
                                    2 -> terminalBatch.complete(result)
                                    else -> nextPass.complete(Unit)
                                }
                            }
                        }

                        override fun close() {
                            check(Context.isOnWorkerThread())
                            maintenance.close()
                        }
                    }
                }
            }
            val storage = object : StorageManager by store.storage {
                override val retainedMessageStorage: RetainedMessageStorage = observed
            }
            val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
            val deployment = vertx.deployVerticle(SessionMaintainVerticle(manager, storage, "retained-batch-progress")).coAwait()
            try {
                val first = withTimeout(5_000) { firstBatch.await() }
                assertEquals(RetainedMaintenanceResult(64, 64, 0, true), first)
                val terminal = withTimeout(750) { terminalBatch.await() }
                assertEquals(RetainedMaintenanceResult(1, 1, 0, false), terminal)
                assertNull(withTimeoutOrNull(300) { nextPass.await(); true },
                    "A finished retained scan must idle before reopening a new pass")
                assertEquals(2, steps.get())
            } finally {
                vertx.undeploy(deployment).coAwait()
            }
            withContext(Dispatchers.IO) {
                topics.forEach { topic ->
                    assertFalse(actual.removeRetainedMessage(topic), "Periodic cleanup must physically remove $topic")
                }
            }
        }
    }

    @Test
    fun `retained cleanup proceeds while the independent session maintenance worker is blocked`(): Unit = runBlocking {
        val release = CountDownLatch(1)
        try {
            withStore("retained-independent-worker") { store, vertx ->
                val actual = store.storage.retainedMessageStorage
                val topic = "retained/independent/unread"
                withContext(Dispatchers.IO) { actual.saveRetainedMessage(topic, message(topic, "expired", 0)) }
                val entered = CompletableDeferred<Unit>()
                val sessionEntered = CountDownLatch(1)
                val blocked = AtomicBoolean(false)
                val finished = AtomicBoolean(false)
                val cleaned = CompletableDeferred<Unit>()
                val observedSessions = object : OwnedSessionStorage by store.owned {
                    override fun openMaintenance(): SessionMaintenance {
                        check(Context.isOnWorkerThread())
                        val maintenance = store.owned.openMaintenance()
                        return object : SessionMaintenance by maintenance {
                            override fun step(maxHeaders: Int, maxCleanupEntries: Int,
                                maxChildRecords: Int): SessionMaintenanceResult {
                                check(Context.isOnWorkerThread())
                                val result = maintenance.step(maxHeaders, maxCleanupEntries, maxChildRecords)
                                blocked.set(true)
                                sessionEntered.countDown()
                                entered.complete(Unit)
                                try {
                                    check(release.await(10, TimeUnit.SECONDS)) { "Test did not release the session worker" }
                                } finally {
                                    blocked.set(false)
                                    finished.set(true)
                                }
                                return result
                            }

                            override fun close() {
                                check(Context.isOnWorkerThread())
                                try {
                                    check(sessionEntered.count == 1L || finished.get()) {
                                        "The physical session worker must finish before close"
                                    }
                                } finally {
                                    maintenance.close()
                                }
                            }
                        }
                    }
                }
                val observedRetained = object : RetainedMessageStorage by actual {
                    override fun openMaintenance(): RetainedMaintenance {
                        check(Context.isOnWorkerThread())
                        val maintenance = actual.openMaintenance()
                        return object : RetainedMaintenance by maintenance {
                            override fun step(maxScanned: Int): RetainedMaintenanceResult {
                                check(Context.isOnWorkerThread())
                                check(sessionEntered.await(5, TimeUnit.SECONDS)) { "The session worker did not enter" }
                                return maintenance.step(maxScanned).also { result ->
                                    if (result.removed > 0) {
                                        check(blocked.get()) { "Retained cleanup must complete while the session worker is held" }
                                        cleaned.complete(Unit)
                                    }
                                }
                            }

                            override fun close() {
                                check(Context.isOnWorkerThread())
                                maintenance.close()
                            }
                        }
                    }
                }
                val storage = object : StorageManager by store.storage {
                    override val ownedSessionStorage: OwnedSessionStorage = observedSessions
                    override val retainedMessageStorage: RetainedMessageStorage = observedRetained
                }
                val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
                val deployment = vertx.deployVerticle(SessionMaintainVerticle(manager, storage, "retained-independent-worker")).coAwait()
                try {
                    withTimeout(5_000) { entered.await(); cleaned.await() }
                    assertTrue(blocked.get())
                    assertFalse(finished.get())
                    withContext(Dispatchers.IO) { assertFalse(actual.removeRetainedMessage(topic)) }
                } finally {
                    release.countDown()
                    vertx.undeploy(deployment).coAwait()
                }
                assertTrue(finished.get())
            }
        } finally {
            release.countDown()
        }
    }

    private suspend fun withStore(nodeId: String, block: suspend (OwnedSessionTestStore, Vertx) -> Unit) {
        withContext(Dispatchers.IO) { OwnedSessionTestStore(nodeId, workDirectory) }.use { store ->
            val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(1).setWorkerPoolSize(2))
            try {
                block(store, vertx)
            } finally {
                vertx.close().coAwait()
            }
        }
    }

    private fun message(topic: String, payload: String, expirySeconds: Int? = null): MqttPublishMessage =
        MqttPublishMessage.create(-1, MqttQoS.AT_LEAST_ONCE, false, true, topic, Buffer.buffer(payload),
            MqttProperties().apply { expirySeconds?.let { add(MqttProperties.IntegerProperty(0x02, it)) } })
}
