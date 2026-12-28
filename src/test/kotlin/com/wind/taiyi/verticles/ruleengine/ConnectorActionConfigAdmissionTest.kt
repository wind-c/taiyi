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
import io.vertx.core.Context
import io.vertx.core.DeploymentOptions
import io.vertx.core.ThreadingModel
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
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
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.MethodSource
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import java.util.stream.Stream
import javax.cache.Cache

class ConnectorActionConfigAdmissionTest {
    companion object {
        private const val RELOAD_BARRIER = "testReloadBarrier"

        @JvmStatic
        fun operationsAndModels(): Stream<Arguments> = Operation.entries.flatMap { operation ->
            listOf(ThreadingModel.EVENT_LOOP, ThreadingModel.WORKER).map { Arguments.of(operation, it) }
        }.stream()
    }

    @ParameterizedTest
    @EnumSource(value = ThreadingModel::class, names = ["EVENT_LOOP", "WORKER"])
    fun `action creation rejects unsupported retry before writing`(model: ThreadingModel) = withRuntime {
        deploy(model)
        val candidate = "action-with-retry"
        val explicit = JsonObject().put("retry", JsonObject().put("maxAttempts", 4))
        val rejected = runCatching { request(Operation.ACTION_CREATE, candidate, explicit) }
        assertEquals(400, assertInstanceOf(ReplyException::class.java, rejected.exceptionOrNull()).failureCode())

        val visible = list("action").map { it as JsonObject }
        assertTrue(visible.none { it.getString("id") == candidate })
        assertEquals(false, visible.single().getBoolean("retrySupported"))

        val created = request(Operation.ACTION_CREATE, candidate, JsonObject().putNull("retry"))
        assertTrue(created.getBoolean("success"))
    }

    @ParameterizedTest
    @MethodSource("operationsAndModels")
    fun `saturated management operation does not reach native storage and recovers`(operation: Operation, model: ThreadingModel) = withRuntime {
        coroutineScope {
            deploy(model)
            val calls = AtomicInteger()
            val onEventLoop = AtomicBoolean()
            native.onOperation.set { _, _ ->
                calls.incrementAndGet()
                if (Context.isOnEventLoopThread()) onEventLoop.set(true)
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
                val rejected = withTimeout(5_000) { runCatching { request(operation) } }
                assertEquals(0, calls.get(), "Saturation must reject before any native configuration operation")
                assertEquals(500, assertInstanceOf(ReplyException::class.java, rejected.exceptionOrNull()).failureCode())
                assertEquals(0, published.get())

                release.countDown()
                withTimeout(5_000) { holding.await() }
                val response = request(operation)
                if (operation.verb == "list") {
                    val existing = response.getJsonArray(operation.resource + "s").getJsonObject(0)
                    assertEquals("managed-${operation.resource}", existing.getString("id"))
                    assertEquals("Managed ${operation.resource}", existing.getString("name"))
                } else assertTrue(response.getBoolean("success"))
                assertTrue(calls.get() > 0, "Recovery must admit a real storage operation")
                assertFalse(onEventLoop.get(), "Native configuration operations must run off the event loop")
            } finally {
                release.countDown()
            }
        }
    }

    @ParameterizedTest
    @MethodSource("operationsAndModels")
    fun `undeploy cancels management request while draining physical work without late notification`(operation: Operation, model: ThreadingModel) =
        withRuntime(maxConcurrent = 2) {
            coroutineScope {
                val deployment = deploy(model)
                val connector = requireNotNull(ConnectorFactory.get("managed-connector"))
                val action = requireNotNull(ActionFactory.get("managed-action"))
                val camel = connector.camelContext
                val entered = CompletableDeferred<Unit>()
                val resumed = AtomicBoolean()
                native.onOperation.set { name, step ->
                    if (name == operation.resource.uppercase() + "_CONFIGS" && step == operation.nativeStep) {
                        entered.complete(Unit)
                        check(release.await(15, TimeUnit.SECONDS))
                        resumed.set(true)
                    }
                }
                val pendingRequest = async { runCatching { request(operation) } }
                try {
                    withTimeout(5_000) { entered.await() }
                    // stop 自己的协程不包含在此快照中；第二个准入位允许真实 CQ 清理完成。
                    val owners = verticle.coroutineContext.job.children.toList()
                    assertTrue(owners.isNotEmpty())
                    val stopping = async { vertx.undeploy(deployment).coAwait() }
                    withTimeout(5_000) { native.callbacksClosed.await() }
                    withTimeout(5_000) {
                        while (owners.any { !it.isCancelled && !it.isCompleted }) delay(10)
                    }
                    assertTrue(owners.any { it.isCancelled }, "The suspended request owner must actually be cancelled")
                    assertEquals(3, native.closedCursors.get())
                    assertFalse(stopping.isCompleted, "Stop must drain physical work after CQ cleanup and caller cancellation")
                    assertFalse(resumed.get())
                    assertSame(connector, ConnectorFactory.get("managed-connector"))
                    assertSame(action, ActionFactory.get("managed-action"))
                    assertTrue(camel.isStarted)
                    assertEquals(0, published.get())

                    release.countDown()
                    val result = withTimeout(5_000) { stopping.await(); pendingRequest.await() }
                    val failure = assertInstanceOf(ReplyException::class.java, result.exceptionOrNull())
                    assertEquals(ReplyFailure.RECIPIENT_FAILURE, failure.failureType())
                    assertEquals(ReplyFailure.RECIPIENT_FAILURE.toInt(), failure.failureCode(),
                        "Caller cancellation must reach the framework instead of a local 500 or success=false")
                    assertTrue(resumed.get())
                    assertEquals(0, published.get(), "Cancelled writes must not send a late reload")
                    assertTrue(camel.isStopped)
                    assertNull(ConnectorFactory.get("managed-connector"))
                    assertNull(ActionFactory.get("managed-action"))
                } finally {
                    release.countDown()
                }
            }
        }

    @ParameterizedTest
    @EnumSource(value = Operation::class, names = ["CONNECTOR_CREATE", "CONNECTOR_DELETE", "ACTION_CREATE", "ACTION_DELETE"])
    fun `management change notifies only after physical commit`(operation: Operation) = withRuntime(maxConcurrent = 4) {
        coroutineScope {
            deploy()
            val entered = CompletableDeferred<Unit>()
            native.onOperation.set { name, step ->
                if (name == operation.resource.uppercase() + "_CONFIGS" && step == operation.nativeStep) {
                    entered.complete(Unit)
                    check(release.await(15, TimeUnit.SECONDS))
                }
            }
            val pending = async { request(operation) }
            try {
                withTimeout(5_000) { entered.await() }
                assertFalse(pending.isCompleted)
                assertFalse(native.writeCompleted.get())
                assertEquals(0, published.get())

                release.countDown()
                assertTrue(withTimeout(5_000) { pending.await() }.getBoolean("success"))
                withTimeout(5_000) { notifications.receive() }
                assertTrue(native.writeCompleted.get())
                assertEquals(1, published.get())
                assertFalse(publicationBeforeCommit.get())
            } finally {
                release.countDown()
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Operation::class)
    fun `Ignite failure preserves false or list error without notification and capacity recovers`(operation: Operation) = withRuntime {
        deploy()
        native.onOperation.set { name, step ->
            if (name == operation.resource.uppercase() + "_CONFIGS" && step == operation.nativeStep) {
                throw IgniteException("native management operation failed")
            }
        }
        val result = runCatching { request(operation) }
        if (operation.verb == "list") assertEquals(500, assertInstanceOf(ReplyException::class.java, result.exceptionOrNull()).failureCode())
        else assertFalse(result.getOrThrow().getBoolean("success"))
        assertEquals(0, published.get())

        native.onOperation.set { _, _ -> }
        assertEquals(1, list(operation.resource).size(), "Storage failure must release capacity and preserve the existing entry")
    }

    @ParameterizedTest
    @EnumSource(Operation::class)
    fun `unexpected native failure returns error without notification and capacity recovers`(operation: Operation) = withRuntime {
        deploy()
        native.onOperation.set { name, step ->
            if (name == operation.resource.uppercase() + "_CONFIGS" && step == operation.nativeStep) {
                throw IllegalStateException("unexpected native management failure")
            }
        }
        val result = runCatching { request(operation) }
        assertEquals(500, assertInstanceOf(ReplyException::class.java, result.exceptionOrNull()).failureCode())
        assertEquals(0, published.get())

        native.onOperation.set { _, _ -> }
        assertEquals(1, list(operation.resource).size())
    }

    @ParameterizedTest
    @CsvSource("CONNECTOR_LIST,query", "CONNECTOR_LIST,all", "CONNECTOR_LIST,mapping",
        "ACTION_LIST,query", "ACTION_LIST,all", "ACTION_LIST,mapping")
    fun `list distinguishes failed query materialization or mapping from an empty result`(operation: Operation, stage: String) = withRuntime {
        deploy()
        val cacheName = operation.resource.uppercase() + "_CONFIGS"
        if (stage == "mapping") native.invalidRows.set(cacheName)
        else native.onOperation.set { name, step ->
            if (name == cacheName && step == stage) throw IgniteException("native list $stage failed")
        }
        val failed = runCatching { request(operation) }
        assertEquals(500, assertInstanceOf(ReplyException::class.java, failed.exceptionOrNull()).failureCode())
        assertEquals(0, published.get())

        native.invalidRows.set(null)
        native.onOperation.set { _, _ -> }
        native.emptyRows.set(cacheName)
        assertTrue(list(operation.resource).isEmpty)
        native.emptyRows.set(null)
        val config = list(operation.resource).getJsonObject(0)
        assertEquals("managed-${operation.resource}", config.getString("id"))
        assertEquals("Managed ${operation.resource}", config.getString("name"))
        if (operation.resource == "connector") {
            assertEquals("HTTP", config.getString("type"))
            assertEquals(native.url, config.getJsonObject("configParams").getString("url"))
        } else {
            assertEquals("MESSAGE_FORWARD", config.getString("type"))
            assertEquals("managed-connector", config.getString("connectorId"))
            assertTrue(config.getJsonObject("actionParams").isEmpty)
            assertEquals("SEQUENTIAL", config.getString("executionMode"))
            assertTrue(config.getBoolean("enabled"))
        }
    }

    @ParameterizedTest
    @EnumSource(value = Operation::class, names = ["CONNECTOR_DELETE", "ACTION_DELETE"])
    fun `missing management target retains successful delete and reload contract`(operation: Operation) = withRuntime(maxConcurrent = 4) {
        deploy()
        assertTrue(request(operation, "absent-config").getBoolean("success"))
        withTimeout(5_000) { notifications.receive() }
        assertEquals(1, published.get())
        assertFalse(publicationBeforeCommit.get())
    }

    @ParameterizedTest
    @EnumSource(value = ThreadingModel::class, names = ["EVENT_LOOP", "WORKER"])
    fun `management creates usable connector and action then reloads deleted runtime`(model: ThreadingModel) =
        withRuntime(maxConcurrent = 4, forwarding = true) {
            deploy(model)
            assertTrue(request(Operation.CONNECTOR_CREATE, "lifecycle-connector").getBoolean("success"))
            assertTrue(request(Operation.ACTION_CREATE, "lifecycle-action",
                JsonObject().put("connectorId", "lifecycle-connector")).getBoolean("success"))
            val connectors = list("connector")
            val actions = list("action")
            assertTrue((0 until connectors.size()).any {
                connectors.getJsonObject(it).getString("id") == "lifecycle-connector"
            })
            assertTrue((0 until actions.size()).any {
                actions.getJsonObject(it).getString("id") == "lifecycle-action"
            })
            withAppliedReload {
                assertTrue(ConnectorFactory.get("lifecycle-connector") != null)
                assertTrue(ActionFactory.get("lifecycle-action") != null)
                val payload = JsonObject().put("marker", "managed-$model").encode()
                publish(payload)
                assertEquals(payload, JsonObject(withTimeout(5_000) { received.receive() }).getString("payload"))
            }

            assertTrue(request(Operation.ACTION_DELETE, "lifecycle-action").getBoolean("success"))
            val remainingActions = list("action")
            assertFalse((0 until remainingActions.size()).any {
                remainingActions.getJsonObject(it).getString("id") == "lifecycle-action"
            })
            withAppliedReload {
                assertNull(ActionFactory.get("lifecycle-action"))
                publish("after-action-delete")
                assertTrue(received.tryReceive().isFailure, "Deleted action must no longer forward to HTTP")
            }

            assertTrue(request(Operation.CONNECTOR_DELETE, "lifecycle-connector").getBoolean("success"))
            withAppliedReload {
                assertNull(ConnectorFactory.get("lifecycle-connector"))
                val missing = runCatching {
                    vertx.eventBus().request<JsonObject>("rule.engine.connector.test",
                        JsonObject().put("connectorId", "lifecycle-connector")).coAwait()
                }
                assertEquals(404, assertInstanceOf(ReplyException::class.java, missing.exceptionOrNull()).failureCode())
            }
            assertEquals(4, published.get(), "Only the four successful mutations publish reload")
            repeat(4) { withTimeout(5_000) { notifications.receive() } }
            assertFalse(publicationBeforeCommit.get())
        }

    enum class Operation(val resource: String, val verb: String, val nativeStep: String) {
        CONNECTOR_CREATE("connector", "create", "put"),
        CONNECTOR_DELETE("connector", "delete", "remove"),
        CONNECTOR_LIST("connector", "list", "all"),
        ACTION_CREATE("action", "create", "put"),
        ACTION_DELETE("action", "delete", "remove"),
        ACTION_LIST("action", "list", "all")
    }

    private fun withRuntime(maxConcurrent: Int = 1, forwarding: Boolean = false, test: suspend Runtime.() -> Unit) = runBlocking {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(4))
        val release = CountDownLatch(1)
        val notifications = Channel<Unit>(32)
        val received = Channel<String>(16)
        val published = AtomicInteger()
        val publicationBeforeCommit = AtomicBoolean()
        var storage: IgniteStorageManager? = null
        try {
            val url = if (forwarding) {
                val sink = vertx.createHttpServer().requestHandler { request ->
                    request.bodyHandler { body ->
                        check(received.trySend(body.toString()).isSuccess)
                        request.response().end("ok")
                    }
                }.listen(0, "127.0.0.1").coAwait()
                "http://127.0.0.1:${sink.actualPort()}/ingest"
            } else "http://127.0.0.1:1/unused"
            val native = NativeStorage(url, forwarding)
            storage = native.storage
            Application.storageManager = native.storage
            Application.config = TaiyiConfig.fromJson(JsonObject())
            Application.nodeId = "connector-action-admission-test"
            vertx.configureBlockingTasks(maxConcurrent, maxQueued = 0)
            vertx.eventBus().addOutboundInterceptor<Any> { delivery ->
                if (delivery.message().address() == "rule.engine.config.reload" &&
                    (delivery.message().body() as? JsonObject)?.getBoolean(RELOAD_BARRIER, false) != true) {
                    if (!native.writeCompleted.get()) publicationBeforeCommit.set(true)
                    published.incrementAndGet()
                }
                delivery.next()
            }
            val observer = vertx.eventBus().consumer<JsonObject>("rule.engine.config.reload") {
                if (!it.body().getBoolean(RELOAD_BARRIER, false)) check(notifications.trySend(Unit).isSuccess)
            }
            observer.completion().coAwait()
            Runtime(vertx, native, notifications, received, published, publicationBeforeCommit, release).test()
        } finally {
            release.countDown()
            try {
                withTimeout(20_000) { vertx.close().coAwait() }
            } finally {
                try {
                    storage?.shutdown()
                } finally {
                    notifications.cancel()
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
        val notifications: Channel<Unit>,
        val received: Channel<String>,
        val published: AtomicInteger,
        val publicationBeforeCommit: AtomicBoolean,
        val release: CountDownLatch
    ) {
        lateinit var verticle: RuleEngineVerticle

        suspend fun deploy(model: ThreadingModel = ThreadingModel.WORKER): String = withTimeout(20_000) {
            verticle = RuleEngineVerticle()
            vertx.deployVerticle(verticle, DeploymentOptions().setThreadingModel(model)).coAwait()
        }

        suspend fun request(operation: Operation, id: String = "managed-${operation.resource}", overrides: JsonObject = JsonObject()): JsonObject {
            val body = when (operation.verb) {
                "create" -> if (operation.resource == "connector") {
                    JsonObject().put("id", id).put("name", "Created connector").put("type", "HTTP")
                        .put("config", JsonObject().put("url", native.url).put("method", "POST"))
                } else {
                    JsonObject().put("id", id).put("name", "Created action").put("type", "MESSAGE_FORWARD")
                        .put("connectorId", "managed-connector").put("config", JsonObject())
                }
                "delete" -> JsonObject().put(operation.resource + "Id", id)
                else -> JsonObject()
            }
            return withTimeout(5_000) {
                vertx.eventBus().request<JsonObject>("rule.engine.${operation.resource}.${operation.verb}", body.mergeIn(overrides)).coAwait().body()
            }
        }

        suspend fun list(resource: String) = request(if (resource == "connector") Operation.CONNECTOR_LIST else Operation.ACTION_LIST)
            .getJsonArray(resource + "s")

        suspend fun publish(payload: String) {
            val event = JsonObject().put("eventType", "message.publish").put("clientid", "management-client")
                .put("topic", "management/forward").put("payload", payload.toByteArray())
            withTimeout(5_000) { vertx.eventBus().request<String>("rule.engine.event", event).coAwait() }
        }

        suspend fun withAppliedReload(assertApplied: suspend () -> Unit) {
            val reads = AtomicInteger()
            val firstRead = CompletableDeferred<Unit>()
            val applied = CompletableDeferred<Unit>()
            val releaseFirstReload = CountDownLatch(1)
            val releaseReload = CountDownLatch(1)
            native.onOperation.set { name, step ->
                if (name == "CONNECTOR_CONFIGS" && step == "all") {
                    when (reads.incrementAndGet()) {
                        1 -> {
                            firstRead.complete(Unit)
                            check(releaseFirstReload.await(15, TimeUnit.SECONDS))
                        }
                        2 -> {
                            applied.complete(Unit)
                            check(releaseReload.await(15, TimeUnit.SECONDS))
                        }
                    }
                }
            }
            try {
                vertx.eventBus().publish("rule.engine.config.reload", JsonObject().put(RELOAD_BARRIER, true))
                withTimeout(5_000) { firstRead.await() }
                // 首轮进入后再失效；即使信号合并，第二轮进入仍证明首轮已完成应用。
                vertx.eventBus().publish("rule.engine.config.reload", JsonObject().put(RELOAD_BARRIER, true))
                releaseFirstReload.countDown()
                withTimeout(5_000) { applied.await() }
                assertApplied()
            } finally {
                native.onOperation.set { _, _ -> }
                releaseFirstReload.countDown()
                releaseReload.countDown()
            }
        }
    }

    private class NativeStorage(val url: String, forwarding: Boolean) {
        val onOperation = AtomicReference<(String, String) -> Unit>({ _, _ -> })
        val closedCursors = AtomicInteger()
        val callbacksClosed = CompletableDeferred<Unit>()
        val writeCompleted = AtomicBoolean()
        val invalidRows = AtomicReference<String?>()
        val emptyRows = AtomicReference<String?>()
        private val connectors = ConcurrentHashMap<String, ConnectorConfig>().apply {
            put("managed-connector", ConnectorConfig("managed-connector", "Managed connector", ConnectorType.HTTP,
                mapOf("url" to url)))
        }
        private val actions = ConcurrentHashMap<String, ActionConfig>().apply {
            put("managed-action", ActionConfig("managed-action", "Managed action", ActionType.MESSAGE_FORWARD,
                "managed-connector", emptyMap(), executionMode = ExecutionMode.SEQUENTIAL))
        }
        private val rule = if (forwarding) RuleConfig("forward-rule", "Forward rule", "SELECT * FROM \"management/forward\"",
            listOf("lifecycle-action"), topicFilter = "management/forward") else null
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
                            onOperation.get().invoke(name, "get")
                            when (name) {
                                "CONNECTOR_CONFIGS" -> connectors[firstArg<String>()]
                                "ACTION_CONFIGS" -> actions[firstArg<String>()]
                                else -> null
                            }
                        }
                        every { cache.put(any<Any>(), any<Any>()) } answers {
                            onOperation.get().invoke(name, "put")
                            if (name == "RETAINED_QUOTA_V1" || name == "CONFIG_QUOTA_V1") return@answers Unit
                            when (name) {
                                "CONNECTOR_CONFIGS" -> connectors[firstArg<String>()] = secondArg<ConnectorConfig>()
                                "ACTION_CONFIGS" -> actions[firstArg<String>()] = secondArg<ActionConfig>()
                                "PUBLICATIONS_V1" -> Unit
                                else -> error("Unexpected put: $name")
                            }
                            if (name != "PUBLICATIONS_V1") writeCompleted.set(true)
                        }
                        every { cache.remove(any<Any>()) } answers {
                            onOperation.get().invoke(name, "remove")
                            val removed = when (name) {
                                "CONNECTOR_CONFIGS" -> connectors.remove(firstArg<String>()) != null
                                "ACTION_CONFIGS" -> actions.remove(firstArg<String>()) != null
                                else -> error("Unexpected remove: $name")
                            }
                            writeCompleted.set(true)
                            removed
                        }
                        every { cache.query(any<SqlFieldsQuery>()) } answers {
                            onOperation.get().invoke(name, "query")
                            mockk<FieldsQueryCursor<List<*>>>().also { cursor ->
                                every { cursor.all } answers {
                                    onOperation.get().invoke(name, "all")
                                    if (name == invalidRows.get()) listOf(listOf(23))
                                    else if (name == emptyRows.get()) emptyList()
                                    else when (name) {
                                        "CONNECTOR_CONFIGS" -> connectors.values.map {
                                            listOf(it.id, it.name, it.type, it.configParams)
                                        }
                                        "ACTION_CONFIGS" -> actions.values.map { listOf(it) }
                                        "RULES" -> rule?.let {
                                            listOf(listOf(it.ruleId, it.name, it.script, it.actionIds, it.topicFilter,
                                                it.eventType, it.conditionType, it.enabled, it.priority, it.description))
                                        } ?: emptyList()
                                        else -> emptyList()
                                    }
                                }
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
            every { ignite.close() } answers { }
            val creationLock = mockk<IgniteLock>()
            every { ignite.reentrantLock(any(), any(), any(), any()) } returns creationLock
            every { creationLock.tryLock(any(), TimeUnit.MILLISECONDS) } returns true
            every { creationLock.unlock() } returns Unit
            ignite.prepareEmptyOwnedSessionSchema()
            storage = IgniteStorageManager(ignite, CacheConfigurations.fromJson(JsonObject()))
        }
    }
}
