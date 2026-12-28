package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.support.prepareEmptyOwnedSessionHeaderScan
import com.wind.taiyi.support.prepareEmptyOwnedSessionSchema
import com.wind.taiyi.Application
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.utils.BlockingTaskRejectedException
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import io.mockk.every
import io.mockk.mockk
import io.vertx.core.Context
import io.vertx.core.DeploymentOptions
import io.vertx.core.ThreadingModel
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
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
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import java.util.stream.Stream
import javax.cache.Cache
import javax.cache.event.CacheEntryEvent
import javax.cache.event.EventType

class RuleListenerStartupAdmissionTest {
    companion object {
        @JvmStatic
        fun ordinalsAndModels(): Stream<Arguments> = (1..3).flatMap { ordinal ->
            listOf(ThreadingModel.EVENT_LOOP, ThreadingModel.WORKER).map { Arguments.of(ordinal, it) }
        }.stream()

        @JvmStatic
        fun calibrationReadsAndModels(): Stream<Arguments> =
            listOf("CONNECTOR_CONFIGS", "ACTION_CONFIGS", "RULES").flatMap { cacheName ->
                listOf("query", "materialization").flatMap { stage ->
                    listOf(ThreadingModel.EVENT_LOOP, ThreadingModel.WORKER).map { model ->
                        Arguments.of(cacheName, stage, model)
                    }
                }
            }.stream()
    }

    @ParameterizedTest
    @EnumSource(value = ThreadingModel::class, names = ["EVENT_LOOP", "WORKER"])
    fun `in flight CQ registration occupies shared capacity off the event loop`(model: ThreadingModel) = withRuntime {
        coroutineScope {
            val entered = CompletableDeferred<Unit>()
            native.onRegister.set { _, index ->
                if (index == 1) {
                    entered.complete(Unit)
                    check(release.await(15, TimeUnit.SECONDS))
                }
            }
            val deploying = async { deploy(model) }
            try {
                withTimeout(5_000) { entered.await() }
                val competing = withTimeout(5_000) {
                    runCatching { vertx.orCreateContext.awaitBlockingUnordered { "competing work" } }
                }
                assertInstanceOf(BlockingTaskRejectedException::class.java, competing.exceptionOrNull(),
                    "Native CQ creation must occupy the same bounded capacity as other storage operations")
                assertFalse(native.onEventLoop.get(), "Native CQ creation must run off the event loop")
                assertFalse(deploying.isCompleted, "Deployment must await native CQ creation")

                release.countDown()
                val deployment = withTimeout(10_000) { deploying.await() }
                assertEquals(listOf("RULES", "ACTION_CONFIGS", "CONNECTOR_CONFIGS"), native.attempts.map { it.name })
                assertFalse(native.onEventLoop.get(), "All three native registrations must run off the event loop")
                assertEquals("recovered", vertx.orCreateContext.awaitBlockingUnordered { "recovered" })
                assertTrue(vertx.deploymentIDs().contains(deployment))
                withTimeout(10_000) { vertx.undeploy(deployment).coAwait() }
                assertTrue(native.attempts.all { it.closed.get() == 1 })
            } finally {
                release.countDown()
            }
        }
    }

    @ParameterizedTest
    @MethodSource("ordinalsAndModels")
    fun `failed CQ registration rolls back returned cursors runtime and consumers before redeployment`(ordinal: Int, model: ThreadingModel) = withRuntime {
        val failure = IllegalStateException("native CQ $ordinal registration failed")
        val camel = AtomicReference<org.apache.camel.CamelContext>()
        native.onRegister.set { _, index ->
            camel.set(requireNotNull(ConnectorFactory.get("startup-connector")).camelContext)
            if (index == ordinal) throw failure
        }
        val verticle = RuleEngineVerticle()
        val result = runCatching { deploy(model, verticle) }
        assertTrue(failures(requireNotNull(result.exceptionOrNull())).any { it === failure })
        assertEquals(ordinal, native.attempts.size)
        assertEquals(ordinal - 1, native.attempts.count { it.returned.get() })
        native.attempts.forEach { assertEquals(if (it.returned.get()) 1 else 0, it.closed.get()) }
        assertTrue(requireNotNull(camel.get()).isStopped)
        assertNull(ConnectorFactory.get("startup-connector"))
        assertEquals(0, native.fireLateEvents(), "Rolled back registrations must reject late native callbacks")
        withTimeout(5_000) { verticle.coroutineContext.job.join() }
        assertTrue(verticle.coroutineContext.job.isCompleted)
        assertTrue(vertx.deploymentIDs().isEmpty())
        assertNoConsumers()

        native.onRegister.set { _, _ -> }
        assertUsableRedeployment(model)
    }

    @ParameterizedTest
    @EnumSource(value = ThreadingModel::class, names = ["EVENT_LOOP", "WORKER"])
    fun `failed CQ startup preserves registration and cursor close failures while releasing other resources`(model: ThreadingModel) = withRuntime {
        val registrationFailure = IllegalStateException("third native CQ failed")
        val closeFailure = IllegalStateException("first native cursor close failed")
        val camel = AtomicReference<org.apache.camel.CamelContext>()
        native.onRegister.set { _, index ->
            camel.set(requireNotNull(ConnectorFactory.get("startup-connector")).camelContext)
            if (index == 3) throw registrationFailure
        }
        native.onClose.set { name -> if (name == "RULES") throw closeFailure }
        val verticle = RuleEngineVerticle()
        val failed = requireNotNull(runCatching { deploy(model, verticle) }.exceptionOrNull())
        assertTrue(failures(failed).any { it === registrationFailure }, "Startup cause must survive cleanup aggregation")
        assertTrue(failures(failed).any { node -> node.suppressed.any { cleanup -> failures(cleanup).any { it === closeFailure } } },
            "A later cursor close failure must remain suppressed alongside the startup cause")
        assertEquals(listOf(1, 1, 0), native.attempts.map { it.closed.get() })
        assertTrue(requireNotNull(camel.get()).isStopped)
        assertNull(ConnectorFactory.get("startup-connector"))
        assertEquals(0, native.fireLateEvents())
        withTimeout(5_000) { verticle.coroutineContext.job.join() }
        assertTrue(vertx.deploymentIDs().isEmpty())
        assertNoConsumers()

        native.onRegister.set { _, _ -> }
        native.onClose.set { }
        assertUsableRedeployment(model)
    }

    @ParameterizedTest
    @MethodSource("ordinalsAndModels")
    fun `cancelled startup drains native CQ creation and closes late cursors before failing deployment`(ordinal: Int, model: ThreadingModel) = withRuntime {
        val entered = CompletableDeferred<Unit>()
        val resumed = AtomicBoolean()
        native.onRegister.set { _, index ->
            if (index == ordinal) {
                entered.complete(Unit)
                check(release.await(15, TimeUnit.SECONDS))
                resumed.set(true)
            }
        }
        val verticle = RuleEngineVerticle()
        val deployment = vertx.deployVerticle(verticle, DeploymentOptions().setThreadingModel(model))
        try {
            withTimeout(5_000) { entered.await() }
            val connector = requireNotNull(ConnectorFactory.get("startup-connector"))
            val camel = connector.camelContext
            val owners = verticle.coroutineContext.job.children.toList()
            assertTrue(owners.isNotEmpty())
            val cancellation = CancellationException("cancelled CQ startup $ordinal")
            owners.forEach { it.cancel(cancellation) }
            assertTrue(owners.all { it.isCancelled })
            assertTrue(verticle.coroutineContext.job.isActive, "The root must remain available for startup failure cleanup")
            assertFalse(deployment.isComplete, "Cancellation must not detach native registration from deployment ownership")
            assertFalse(resumed.get())
            assertTrue(native.attempts.all { it.closed.get() == 0 })
            assertSame(connector, ConnectorFactory.get("startup-connector"))
            assertTrue(camel.isStarted)
            val competing = runCatching { vertx.orCreateContext.awaitBlockingUnordered { "competing work" } }
            assertInstanceOf(BlockingTaskRejectedException::class.java, competing.exceptionOrNull(),
                "Cancelling startup must retain physical registration capacity")

            release.countDown()
            val result = withTimeout(10_000) { runCatching { deployment.coAwait() } }
            assertTrue(failures(requireNotNull(result.exceptionOrNull())).any { it === cancellation },
                "The real startup cancellation must reach the deployment failure")
            assertTrue(resumed.get())
            assertEquals(3, native.attempts.size, "The physical registration batch completes before caller cancellation is rethrown")
            assertTrue(native.attempts.all { it.returned.get() && it.closed.get() == 1 })
            assertTrue(camel.isStopped)
            assertNull(ConnectorFactory.get("startup-connector"))
            assertEquals(0, native.fireLateEvents())
            withTimeout(5_000) { verticle.coroutineContext.job.join() }
            assertTrue(verticle.coroutineContext.job.isCompleted)
            assertTrue(vertx.deploymentIDs().isEmpty())
            assertNoConsumers()

            native.onRegister.set { _, _ -> }
            assertUsableRedeployment(model)
        } finally {
            release.countDown()
        }
    }

    @ParameterizedTest
    @MethodSource("calibrationReadsAndModels")
    fun `failed post registration calibration read rolls back before redeployment`(
        cacheName: String, stage: String, model: ThreadingModel
    ) = withRuntime {
        val failure = IgniteException("native calibration $cacheName $stage failed")
        val camel = AtomicReference<org.apache.camel.CamelContext>()
        val failRead: (String) -> Unit = { name ->
            if (name == cacheName && native.attempts.size == 3 && native.attempts.all { it.returned.get() }) {
                camel.set(requireNotNull(ConnectorFactory.get("startup-connector")).camelContext)
                throw failure
            }
        }
        if (stage == "query") native.onRead.set(failRead) else native.onRows.set(failRead)
        val verticle = RuleEngineVerticle()

        val result = runCatching { deploy(model, verticle) }

        assertTrue(result.isFailure, "Deployment must await calibration after all CQ registrations")
        assertTrue(failures(requireNotNull(result.exceptionOrNull())).any { it === failure },
            "The original native calibration failure must reach the deployment failure")
        assertEquals(3, native.attempts.size)
        assertTrue(native.attempts.all { it.returned.get() })
        assertFalse(native.onEventLoop.get(), "Native calibration reads must run off the event loop")
        assertFailedStartupRolledBack(verticle, requireNotNull(camel.get()))

        native.onRead.set { }
        native.onRows.set { }
        assertUsableRedeployment(model)
    }

    @ParameterizedTest
    @EnumSource(value = ThreadingModel::class, names = ["EVENT_LOOP", "WORKER"])
    fun `cancelled calibration drains physical read and retains shared capacity before rollback`(model: ThreadingModel) = withRuntime {
        val entered = CompletableDeferred<Unit>()
        val physicalFinished = AtomicBoolean()
        native.onRead.set { name ->
            if (name == "CONNECTOR_CONFIGS" && native.attempts.size == 3 && native.attempts.all { it.returned.get() }) {
                entered.complete(Unit)
                check(release.await(15, TimeUnit.SECONDS))
                physicalFinished.set(true)
            }
        }
        val verticle = RuleEngineVerticle()
        val deployment = vertx.deployVerticle(verticle, DeploymentOptions().setThreadingModel(model))
        try {
            withTimeout(5_000) { entered.await() }
            assertFalse(native.onEventLoop.get(), "Native calibration reads must run off the event loop")
            val connector = requireNotNull(ConnectorFactory.get("startup-connector"))
            val camel = connector.camelContext
            val owners = verticle.coroutineContext.job.children.toList()
            assertTrue(owners.isNotEmpty())
            val cancellation = CancellationException("cancelled native calibration")

            owners.forEach { it.cancel(cancellation) }

            assertTrue(owners.all { it.isCancelled })
            assertTrue(verticle.coroutineContext.job.isActive, "The root must remain available for startup failure cleanup")
            val competing = withTimeout(5_000) {
                runCatching { vertx.orCreateContext.awaitBlockingUnordered { "competing work" } }
            }
            assertInstanceOf(BlockingTaskRejectedException::class.java, competing.exceptionOrNull(),
                "Cancelling calibration must retain its physical read capacity")
            assertNull(withTimeoutOrNull(150) { deployment.coAwait() },
                "Cancelled startup must still await the physical calibration read")
            assertFalse(physicalFinished.get())
            assertEquals(3, native.attempts.size)
            assertTrue(native.attempts.all { it.returned.get() && it.closed.get() == 0 })
            assertSame(connector, ConnectorFactory.get("startup-connector"))
            assertTrue(camel.isStarted)

            release.countDown()
            val result = withTimeout(10_000) { runCatching { deployment.coAwait() } }
            assertTrue(failures(requireNotNull(result.exceptionOrNull())).any { it === cancellation },
                "The real startup cancellation must survive physical calibration completion")
            assertTrue(physicalFinished.get())
            assertFailedStartupRolledBack(verticle, camel)

            native.onRead.set { }
            assertUsableRedeployment(model)
        } finally {
            release.countDown()
        }
    }

    private fun failures(error: Throwable): Sequence<Throwable> = sequence {
        yield(error)
        error.cause?.let { yieldAll(failures(it)) }
        error.suppressed.forEach { yieldAll(failures(it)) }
    }

    private fun withRuntime(test: suspend Runtime.() -> Unit) = runBlocking {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(4))
        val release = CountDownLatch(1)
        var storage: IgniteStorageManager? = null
        try {
            val native = NativeStorage()
            storage = native.storage
            Application.storageManager = native.storage
            Application.config = TaiyiConfig.fromJson(JsonObject())
            Application.nodeId = "cq-startup-admission-test"
            vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
            Runtime(vertx, native, release).test()
        } finally {
            release.countDown()
            try {
                withTimeout(20_000) { vertx.close().coAwait() }
            } finally {
                try {
                    storage?.shutdown()
                } finally {
                    previousStorage?.let { Application.storageManager = it }
                    previousConfig?.let { Application.config = it }
                    previousNode?.let { Application.nodeId = it }
                }
            }
        }
    }

    private class Runtime(val vertx: Vertx, val native: NativeStorage, val release: CountDownLatch) {
        suspend fun deploy(model: ThreadingModel, verticle: RuleEngineVerticle = RuleEngineVerticle()): String = withTimeout(20_000) {
            vertx.deployVerticle(verticle, DeploymentOptions().setThreadingModel(model)).coAwait()
        }

        suspend fun assertFailedStartupRolledBack(verticle: RuleEngineVerticle, camel: org.apache.camel.CamelContext) {
            assertTrue(native.attempts.all { it.returned.get() && it.closed.get() == 1 })
            assertTrue(camel.isStopped)
            assertNull(ConnectorFactory.get("startup-connector"))
            assertEquals(0, native.fireLateEvents(), "Rolled back registrations must reject late native callbacks")
            withTimeout(5_000) { verticle.coroutineContext.job.join() }
            assertTrue(verticle.coroutineContext.job.isCompleted)
            assertTrue(vertx.deploymentIDs().isEmpty())
            assertNoConsumers()
        }

        suspend fun assertNoConsumers() {
            for (address in listOf("rule.engine.event", "rule.engine.rule.list", "rule.engine.action.list", "rule.engine.connector.list")) {
                val missing = runCatching {
                    withTimeout(3_000) {
                        vertx.eventBus().request<JsonObject>(address, JsonObject(), DeliveryOptions().setSendTimeout(2_000)).coAwait()
                    }
                }
                assertEquals(ReplyFailure.NO_HANDLERS,
                    assertInstanceOf(ReplyException::class.java, missing.exceptionOrNull()).failureType(),
                    "Failed startup must unregister $address, not leave a handler that times out or returns 503")
            }
        }

        suspend fun assertUsableRedeployment(model: ThreadingModel) {
            val deployment = deploy(model)
            val connector = requireNotNull(ConnectorFactory.get("startup-connector"))
            val configs = withTimeout(5_000) {
                vertx.eventBus().request<JsonObject>("rule.engine.connector.list", JsonObject()).coAwait().body().getJsonArray("connectors")
            }
            assertEquals("startup-connector", configs.getJsonObject(0).getString("id"))
            withTimeout(10_000) { vertx.undeploy(deployment).coAwait() }
            assertTrue(connector.camelContext.isStopped)
            assertNull(ConnectorFactory.get("startup-connector"))
            native.attempts.forEach { assertEquals(if (it.returned.get()) 1 else 0, it.closed.get()) }
        }
    }

    private class Attempt(val name: String, val query: ContinuousQuery<Any, Any>) {
        val closed = AtomicInteger()
        val returned = AtomicBoolean()
    }

    private class NativeStorage {
        val onRegister = AtomicReference<(String, Int) -> Unit>({ _, _ -> })
        val onClose = AtomicReference<(String) -> Unit>({ })
        val onRead = AtomicReference<(String) -> Unit>({ })
        val onRows = AtomicReference<(String) -> Unit>({ })
        val onEventLoop = AtomicBoolean()
        val attempts = CopyOnWriteArrayList<Attempt>()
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
                        every { cache.query(any<SqlFieldsQuery>()) } answers {
                            if (Context.isOnEventLoopThread()) onEventLoop.set(true)
                            onRead.get().invoke(name)
                            mockk<FieldsQueryCursor<List<*>>>().also { cursor ->
                                every { cursor.all } answers {
                                    if (Context.isOnEventLoopThread()) onEventLoop.set(true)
                                    onRows.get().invoke(name)
                                    if (name == "CONNECTOR_CONFIGS") {
                                        listOf(listOf("startup-connector", "Startup connector", ConnectorType.HTTP,
                                            mapOf("url" to "http://127.0.0.1:1/unused")))
                                    } else emptyList()
                                }
                            }
                        }
                        every { cache.query(any<ContinuousQuery<Any, Any>>()) } answers {
                            if (Context.isOnEventLoopThread()) onEventLoop.set(true)
                            val attempt = Attempt(name, firstArg())
                            attempts.add(attempt)
                            onRegister.get().invoke(name, attempts.size)
                            mockk<QueryCursor<Cache.Entry<Any, Any>>>().also { cursor ->
                                every { cursor.close() } answers {
                                    attempt.closed.incrementAndGet()
                                    onClose.get().invoke(name)
                                }
                                attempt.returned.set(true)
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

        fun fireLateEvents(): Int {
            val sourceReads = AtomicInteger()
            attempts.forEach { attempt ->
                val event = mockk<CacheEntryEvent<Any, Any>>()
                every { event.source } answers {
                    sourceReads.incrementAndGet()
                    requireNotNull(caches[attempt.name])
                }
                every { event.eventType } returns EventType.CREATED
                attempt.query.localListener.onUpdated(listOf(event))
            }
            return sourceReads.get()
        }
    }
}
