package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.support.prepareEmptyOwnedSessionHeaderScan
import com.wind.taiyi.support.prepareEmptyOwnedSessionSchema
import com.wind.taiyi.Application
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import com.wind.taiyi.verticles.ruleengine.action.ActionType
import com.wind.taiyi.verticles.ruleengine.action.ExecutionMode
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import io.mockk.every
import io.mockk.mockk
import io.vertx.core.DeploymentOptions
import io.vertx.core.Context
import io.vertx.core.ThreadingModel
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteLock
import org.apache.ignite.cache.query.ContinuousQuery
import org.apache.ignite.cache.query.FieldsQueryCursor
import org.apache.ignite.cache.query.QueryCursor
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.EnumSource
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import javax.cache.Cache

class RuleEngineStorageAdmissionTest {
    @ParameterizedTest
    @EnumSource(value = ThreadingModel::class, names = ["EVENT_LOOP", "WORKER"])
    fun `action cache miss respects shared capacity and forwards after recovery`(model: ThreadingModel) = withRuntime {
        coroutineScope {
            deploy(model)
            val reads = AtomicInteger()
            val onEventLoop = AtomicBoolean()
            native.onGet.set { name, _ ->
                if (name == "ACTION_CONFIGS") {
                    reads.incrementAndGet()
                    onEventLoop.set(Context.isOnEventLoopThread())
                }
            }
            native.actionAvailable.set(true)
            val entered = CompletableDeferred<Unit>()
            val holding = async {
                vertx.orCreateContext.awaitBlockingUnordered {
                    entered.complete(Unit)
                    check(release.await(15, TimeUnit.SECONDS))
                }
            }
            try {
                withTimeout(5_000) { entered.await() }
                publish("while-saturated")
                assertEquals(0, reads.get(), "Saturated admission must prevent the native point read")

                release.countDown()
                withTimeout(5_000) { holding.await() }
                publish("after-recovery")
                assertEquals(1, reads.get(), "Capacity recovery must allow the previously uncached action to load")
                assertFalse(onEventLoop.get(), "The native point read must run off the event loop")
                val forwarded = withTimeout(5_000) { received.receive() }
                assertEquals("after-recovery", JsonObject(JsonObject(forwarded).getString("payload")).getString("marker"))
            } finally {
                release.countDown()
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = ThreadingModel::class, names = ["EVENT_LOOP", "WORKER"])
    fun `connector test cache miss respects shared capacity and reads after recovery`(model: ThreadingModel) = withRuntime {
        coroutineScope {
            deploy(model)
            val reads = AtomicInteger()
            val onEventLoop = AtomicBoolean()
            native.onGet.set { name, _ ->
                if (name == "CONNECTOR_CONFIGS") {
                    reads.incrementAndGet()
                    onEventLoop.set(Context.isOnEventLoopThread())
                }
            }
            val entered = CompletableDeferred<Unit>()
            val holding = async {
                vertx.orCreateContext.awaitBlockingUnordered {
                    entered.complete(Unit)
                    check(release.await(15, TimeUnit.SECONDS))
                }
            }
            try {
                withTimeout(5_000) { entered.await() }
                assertEquals(500, connectorFailure().failureCode(), "Retain the existing overload response")
                assertEquals(0, reads.get(), "Saturated admission must prevent the native connector read")

                release.countDown()
                withTimeout(5_000) { holding.await() }
                assertEquals(404, connectorFailure().failureCode())
                assertEquals(1, reads.get(), "A missing connector must be checked once capacity returns")
                assertFalse(onEventLoop.get(), "The native connector read must run off the event loop")

                native.connectorAvailable.set(true)
                assertTrue(testConnector("late-connector").getBoolean("success"))
                assertEquals(2, reads.get())
                assertEquals("http-test-request", withTimeout(5_000) { received.receive() })
            } finally {
                release.countDown()
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Lookup::class)
    fun `cancelled point read reaches framework cancellation handling`(lookup: Lookup) = withRuntime {
        deploy()
        val reads = AtomicInteger()
        native.onGet.set { name, _ ->
            if (name == lookup.cacheName) {
                reads.incrementAndGet()
                throw CancellationException("cancelled native point read")
            }
        }

        val result = withTimeout(5_000) { runCatching { call(lookup) } }

        val failure = assertInstanceOf(ReplyException::class.java, result.exceptionOrNull())
        assertEquals(ReplyFailure.RECIPIENT_FAILURE, failure.failureType())
        assertEquals(ReplyFailure.RECIPIENT_FAILURE.toInt(), failure.failureCode(),
            "Cancellation must reach coConsumer rather than become processed or a local 500")
        assertEquals(1, reads.get())
    }

    @ParameterizedTest
    @CsvSource("ACTION, EVENT_LOOP", "ACTION, WORKER", "CONNECTOR, EVENT_LOOP", "CONNECTOR, WORKER")
    fun `cached runtime remains usable while storage capacity is saturated`(lookup: Lookup, model: ThreadingModel) = withRuntime {
        coroutineScope {
            deploy(model)
            if (lookup == Lookup.ACTION) {
                native.actionAvailable.set(true)
                publish("warmup")
                withTimeout(5_000) { received.receive() }
            }
            val reads = AtomicInteger()
            native.onGet.set { name, _ -> if (name == lookup.cacheName) reads.incrementAndGet() }
            val entered = CompletableDeferred<Unit>()
            val holding = async {
                vertx.orCreateContext.awaitBlockingUnordered {
                    entered.complete(Unit)
                    check(release.await(15, TimeUnit.SECONDS))
                }
            }
            try {
                withTimeout(5_000) { entered.await() }
                if (lookup == Lookup.ACTION) {
                    publish("cached-action")
                    val forwarded = withTimeout(5_000) { received.receive() }
                    assertEquals("cached-action", JsonObject(JsonObject(forwarded).getString("payload")).getString("marker"))
                } else {
                    assertTrue(testConnector("live-connector").getBoolean("success"))
                    assertEquals("http-test-request", withTimeout(5_000) { received.receive() })
                }
                assertEquals(0, reads.get(), "A cache hit must remain independent of storage admission")
            } finally {
                release.countDown()
                withTimeout(5_000) { holding.await() }
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Lookup::class)
    fun `ordinary point read failure retains existing response and releases capacity`(lookup: Lookup) = withRuntime {
        deploy()
        native.onGet.set { name, _ ->
            if (name == lookup.cacheName) throw IllegalStateException("native point read unavailable")
        }

        if (lookup == Lookup.ACTION) publish("failed-read")
        else assertEquals(500, connectorFailure().failureCode())

        native.onGet.set { _, _ -> }
        if (lookup == Lookup.ACTION) {
            native.actionAvailable.set(true)
            publish("after-read-failure")
            val forwarded = withTimeout(5_000) { received.receive() }
            assertEquals("after-read-failure", JsonObject(JsonObject(forwarded).getString("payload")).getString("marker"))
        } else assertEquals(404, connectorFailure().failureCode())
    }

    @ParameterizedTest
    @CsvSource("ACTION, EVENT_LOOP", "ACTION, WORKER", "CONNECTOR, EVENT_LOOP", "CONNECTOR, WORKER")
    fun `undeploy closes callbacks then waits for physical point read before runtime cleanup`(
        lookup: Lookup, model: ThreadingModel
    ) = withRuntime(maxConcurrent = 2) {
        coroutineScope {
            val deployment = deploy(model)
            val liveConnector = requireNotNull(ConnectorFactory.get("live-connector"))
            val camel = liveConnector.camelContext
            val entered = CompletableDeferred<Unit>()
            val physicalFinished = AtomicBoolean()
            native.actionAvailable.set(true)
            native.connectorAvailable.set(true)
            native.onGet.set { name, _ ->
                if (name == lookup.cacheName) {
                    entered.complete(Unit)
                    check(release.await(15, TimeUnit.SECONDS))
                    physicalFinished.set(true)
                }
            }
            val pendingRequest = async { runCatching { call(lookup) } }
            try {
                withTimeout(5_000) { entered.await() }
                val stopping = async { vertx.undeploy(deployment).coAwait() }
                // A second permit lets real CQ cleanup finish while the point read is still blocked.
                withTimeout(5_000) { native.callbacksClosed.await() }
                assertEquals(3, native.closedCursors.get())
                assertNull(withTimeoutOrNull(200) { stopping.await(); true },
                    "Undeploy must wait after CQ cleanup, rather than merely waiting for its permit")
                assertFalse(physicalFinished.get())
                assertSame(liveConnector, ConnectorFactory.get("live-connector"))
                assertTrue(camel.isStarted, "Runtime cleanup must not overtake the physical read")

                release.countDown()
                withTimeout(5_000) { stopping.await(); pendingRequest.await() }
                assertTrue(physicalFinished.get())
                assertTrue(camel.isStopped)
                assertNull(ConnectorFactory.get("live-connector"))
                assertNull(ConnectorFactory.get("late-connector"))
                assertNull(ActionFactory.get("late-action"))
                assertTrue(received.tryReceive().isFailure, "A stopped request must not execute a late action or connection test")
            } finally {
                release.countDown()
            }
        }
    }

    enum class Lookup(val cacheName: String) {
        ACTION("ACTION_CONFIGS"), CONNECTOR("CONNECTOR_CONFIGS")
    }

    private fun withRuntime(maxConcurrent: Int = 1, test: suspend Runtime.() -> Unit) = runBlocking {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(4))
        val release = CountDownLatch(1)
        val received = Channel<String>(8)
        var storage: IgniteStorageManager? = null
        try {
            val sink = vertx.createHttpServer().requestHandler { request ->
                request.bodyHandler { body ->
                    check(received.trySend(body.toString()).isSuccess)
                    request.response().end("ok")
                }
            }.listen(0, "127.0.0.1").coAwait()
            val native = NativeStorage("http://127.0.0.1:${sink.actualPort()}/ingest")
            storage = native.storage
            Application.storageManager = native.storage
            Application.config = TaiyiConfig.fromJson(JsonObject())
            Application.nodeId = "storage-admission-test"
            vertx.configureBlockingTasks(maxConcurrent, maxQueued = 0)
            Runtime(vertx, native, received, release).test()
        } finally {
            release.countDown()
            try {
                withTimeout(20_000) { vertx.close().coAwait() }
            } finally {
                try {
                    storage?.shutdown()
                } finally {
                    received.cancel()
                    previousStorage?.let { Application.storageManager = it }
                    previousConfig?.let { Application.config = it }
                    previousNode?.let { Application.nodeId = it }
                }
            }
        }
    }

    private class Runtime(
        val vertx: Vertx,
        val native: NativeStorage,
        val received: Channel<String>,
        val release: CountDownLatch
    ) {
        suspend fun deploy(model: ThreadingModel = ThreadingModel.WORKER): String = withTimeout(20_000) {
            vertx.deployVerticle(RuleEngineVerticle(),
                DeploymentOptions().setThreadingModel(model)).coAwait()
        }

        suspend fun publish(marker: String) {
            val payload = JsonObject().put("marker", marker).encode()
            val event = JsonObject().put("eventType", "message.publish").put("clientid", "admission-client")
                .put("topic", "admission/forward").put("payload", payload.toByteArray())
            val reply = withTimeout(5_000) { vertx.eventBus().request<String>("rule.engine.event", event).coAwait() }
            assertEquals("processed", reply.body())
        }

        suspend fun connectorFailure(): ReplyException {
            val result = withTimeout(5_000) {
                runCatching {
                    testConnector("late-connector")
                }
            }
            return assertInstanceOf(ReplyException::class.java, result.exceptionOrNull())
        }

        suspend fun call(lookup: Lookup) {
            when (lookup) {
                Lookup.ACTION -> publish("point-read")
                Lookup.CONNECTOR -> testConnector("late-connector")
            }
        }

        suspend fun testConnector(id: String): JsonObject = withTimeout(5_000) {
            vertx.eventBus().request<JsonObject>("rule.engine.connector.test",
                JsonObject().put("connectorId", id)).coAwait().body()
        }
    }

    private class NativeStorage(url: String) {
        val actionAvailable = AtomicBoolean(false)
        val connectorAvailable = AtomicBoolean(false)
        val closedCursors = AtomicInteger()
        val callbacksClosed = CompletableDeferred<Unit>()
        val onGet = AtomicReference<(String, String) -> Unit>({ _, _ -> })
        private val connector = ConnectorConfig("live-connector", "HTTP", ConnectorType.HTTP,
            mapOf("url" to url, "method" to "POST"))
        private val lateConnector = ConnectorConfig("late-connector", "Late HTTP", ConnectorType.HTTP,
            mapOf("url" to url, "method" to "POST"))
        private val action = ActionConfig("late-action", "Late action", ActionType.MESSAGE_FORWARD,
            connector.id, emptyMap(), executionMode = ExecutionMode.SEQUENTIAL)
        private val rule = RuleConfig("admission-rule", "Admission rule", "SELECT * FROM \"admission/forward\"",
            listOf(action.id), topicFilter = "admission/forward")
        private val ignite = mockk<Ignite>()
        private val caches = mutableMapOf<String, IgniteCache<Any, Any>>()
        val storage: IgniteStorageManager

        init {
            every { ignite.getOrCreateCache(any<CacheConfiguration<Any, Any>>()) } answers {
                val configuration = firstArg<CacheConfiguration<Any, Any>>()
                val name = configuration.name
                caches.getOrPut(name) {
                    mockk<IgniteCache<Any, Any>>(relaxed = true).also { cache ->
                every { cache.get(any()) } returns null
                        every { cache.name } returns name
                        every { cache.getConfiguration(any<Class<CacheConfiguration<Any, Any>>>()) } returns configuration
                        every { cache.get(any<Any>()) } answers {
                            when (name) {
                                "ACTION_CONFIGS" -> {
                                    onGet.get().invoke(name, firstArg<String>())
                                    if (actionAvailable.get()) action else null
                                }
                                "CONNECTOR_CONFIGS" -> {
                                    onGet.get().invoke(name, firstArg<String>())
                                    if (connectorAvailable.get()) lateConnector else null
                                }
                                else -> null
                            }
                        }
                        every { cache.query(any<SqlFieldsQuery>()) } answers {
                            mockk<FieldsQueryCursor<List<*>>>().also { cursor ->
                                every { cursor.all } returns rows(name)
                            }
                        }
                        every { cache.query(any<ContinuousQuery<Any, Any>>()) } answers {
                            mockk<QueryCursor<Cache.Entry<Any, Any>>>().also { cursor ->
                                every { cursor.close() } answers {
                                    if (closedCursors.incrementAndGet() == 3) callbacksClosed.complete(Unit)
                                    Unit
                                }
                            }
                        }
                        cache.prepareEmptyOwnedSessionHeaderScan(configuration.name)
                    }
                }
            }
            every { ignite.cache<Any, Any>(any()) } answers { requireNotNull(caches[firstArg<String>()]) }
            val creationLock = mockk<IgniteLock>()
            every { ignite.reentrantLock(any(), any(), any(), any()) } returns creationLock
            every { creationLock.tryLock(any(), TimeUnit.MILLISECONDS) } returns true
            every { creationLock.unlock() } returns Unit
            every { ignite.close() } answers { }
            ignite.prepareEmptyOwnedSessionSchema()
            storage = IgniteStorageManager(ignite, CacheConfigurations.fromJson(JsonObject()))
        }

        private fun rows(name: String): List<List<Any?>> = when (name) {
            "CONNECTOR_CONFIGS" -> listOf(listOf(connector.id, connector.name, connector.type, connector.configParams))
            "RULES" -> listOf(listOf(rule.ruleId, rule.name, rule.script, rule.actionIds, rule.topicFilter,
                rule.eventType, rule.conditionType, true, rule.priority, rule.description))
            else -> emptyList()
        }
    }
}
